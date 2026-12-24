//! The workloads, and what is measured while each runs.
//!
//! Every scenario gets a fresh worker process on a fresh task queue. Once the
//! worker is up, the Postgres statistics are reset and the proxy's and
//! worker's counters read, so registration is not counted; the workload then
//! runs to its end (or deadline), and everything is read again. The worker is
//! sampled a few times a second meanwhile, for the claimed-but-not-started
//! work and the peaks of memory and tasks. A scenario with an idle phase
//! first waits for the worker to settle after start-up (`idle.rs`).

use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use orcher_sdk_core::client::{ConnectOptions, Connection, StartWorkflowOpts, WorkflowClient};
use orcher_sdk_core::Error;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio::sync::Mutex;

use crate::idle::{self, IdleWindow, Startup};
use crate::pg::{Percentiles, Pg, PgStats};
use crate::program::{self, Program, TaskSpec};
use crate::proxy::{Proxy, ProxyStats, Upstream};
use crate::worker::{Snapshot, WorkerSetup, LINE_PREFIX};

/// How often the worker is sampled while a workload runs.
const SAMPLE_EVERY: Duration = Duration::from_millis(200);

/// A workload.
#[derive(Debug, Clone)]
pub struct Scenario {
    pub name: &'static str,
    pub about: &'static str,
    /// How long the worker sits idle, measured on its own, before any run,
    /// once it has settled after start-up; measured in
    /// [`idle::IDLE_WINDOWS`] consecutive windows.
    pub idle_secs: u64,
    /// Runs started together, each running `program`.
    pub runs: u64,
    pub program: Program,
    /// Events each run waits for. One is sent to it every `event_every_ms`
    /// until it ends. Sending each exactly once also completes every run
    /// (no stall on 0.5.5 or later); sending until
    /// the end is kept so results stay comparable with earlier ones.
    pub events_per_run: u64,
    pub event_every_ms: u64,
    /// Tasks run on a second, task-only worker, which is the one measured;
    /// the workflow worker beside it is not.
    pub split_tasks: bool,
    /// Worker processes serving the queue, all alike. The first is the one
    /// measured; the others' RPCs are counted apart (`peers_rpc`).
    pub worker_processes: u32,
    pub task_concurrency: u32,
    pub deadline_secs: u64,
    /// Sustained load instead of `runs` started together: this many runs in
    /// flight for this long, each started as another ends.
    pub sustain: Option<Sustain>,
    /// The one-process scenario a sustained load on several is measured
    /// against: runs/s on n processes over n times its runs/s.
    pub scales_from: Option<&'static str>,
    /// Two tenants sharing the queue instead of `runs` started together.
    pub contention: Option<Contention>,
}

/// Two tenants on one queue: a busy one starts `burst` runs at once, and a
/// quiet one then starts `trickle` runs, one every `trickle_every_ms`, while
/// the busy one's backlog drains. Each tenant is its own fairness key. Fair
/// sharing keeps the quiet tenant's runs near their idle time; first-in
/// first-out makes them wait behind the whole burst.
#[derive(Debug, Clone, Copy)]
pub struct Contention {
    pub burst: u64,
    pub trickle: u64,
    pub trickle_every_ms: u64,
}

/// The fairness key of the busy tenant in a [`Contention`] scenario.
pub const BUSY_KEY: &str = "bench-busy";
/// The fairness key of the quiet tenant in a [`Contention`] scenario.
pub const QUIET_KEY: &str = "bench-quiet";

/// Sustained load: `concurrency` runs in flight for `secs` seconds.
#[derive(Debug, Clone, Copy)]
pub struct Sustain {
    pub concurrency: u64,
    pub secs: u64,
}

impl Scenario {
    fn new(name: &'static str, about: &'static str, program: Program) -> Self {
        Self {
            name,
            about,
            idle_secs: 0,
            runs: 1,
            program,
            events_per_run: 0,
            event_every_ms: 0,
            split_tasks: false,
            worker_processes: 1,
            task_concurrency: 100,
            deadline_secs: 1200,
            sustain: None,
            scales_from: None,
            contention: None,
        }
    }

    fn sustain(mut self, concurrency: u64, secs: u64) -> Self {
        self.sustain = Some(Sustain { concurrency, secs });
        self
    }

    fn contention(mut self, burst: u64, trickle: u64, trickle_every_ms: u64) -> Self {
        self.contention = Some(Contention {
            burst,
            trickle,
            trickle_every_ms,
        });
        self
    }

    fn runs(mut self, runs: u64) -> Self {
        self.runs = runs;
        self
    }

    fn worker_processes(mut self, n: u32) -> Self {
        self.worker_processes = n;
        self
    }

    fn deadline(mut self, secs: u64) -> Self {
        self.deadline_secs = secs;
        self
    }

    /// This sustained-load scenario at another load: `in_flight` runs for
    /// `secs` seconds, on `processes` worker processes if given, named
    /// `name@in_flight` so each step of a ramp is a scenario of its own in
    /// the results. `None` for a scenario that is not a sustained load.
    pub fn at_load(
        &self,
        in_flight: u64,
        secs: Option<u64>,
        processes: Option<u32>,
    ) -> Option<Self> {
        let sustain = self.sustain?;
        let name: &'static str = Box::leak(format!("{}@{in_flight}", self.name).into_boxed_str());
        let processes = processes.unwrap_or(self.worker_processes);
        let about: &'static str = Box::leak(
            format!(
                "{}; stepped to {in_flight} runs in flight on {processes} worker process(es)",
                self.about
            )
            .into_boxed_str(),
        );
        Some(Self {
            name,
            about,
            sustain: Some(Sustain {
                concurrency: in_flight,
                secs: secs.unwrap_or(sustain.secs),
            }),
            worker_processes: processes,
            // Against one process at the same load, which a ramp does not
            // run.
            scales_from: None,
            ..self.clone()
        })
    }
}

fn noop() -> TaskSpec {
    TaskSpec::default()
}

/// Every workload, in the order the suite runs them.
pub fn all() -> Vec<Scenario> {
    let sequential = |name, n| {
        Scenario::new(
            name,
            "one run of n no-op tasks, one after another (the journal is read whole on every activation)",
            Program::Sequence { n, task: noop() },
        )
        .deadline(3600)
    };
    let payload = |name, bytes| {
        Scenario::new(
            name,
            "one run of 5 tasks in sequence, each returning a result of this size",
            Program::Sequence {
                n: 5,
                task: TaskSpec {
                    result_bytes: bytes,
                    ..noop()
                },
            },
        )
    };
    let heartbeat = |name, k: u32| Scenario {
        about:
            "k tasks running at once for 15 s each, heartbeat timeout 3 s, on a task-only worker",
        split_tasks: true,
        task_concurrency: k,
        ..Scenario::new(
            name,
            "",
            Program::FanOut {
                n: u64::from(k),
                task: TaskSpec {
                    sleep_ms: 15_000,
                    heartbeat_timeout_ms: 3_000,
                    ..noop()
                },
            },
        )
    };
    vec![
        Scenario {
            idle_secs: 60,
            runs: 0,
            ..Scenario::new(
                "idle",
                "a worker with workflows and tasks registered, and nothing to do: settled after start-up, then 60 s",
                Program::Sequence { n: 0, task: noop() },
            )
        },
        sequential("sequential-10", 10),
        sequential("sequential-100", 100),
        sequential("sequential-300", 300),
        sequential("sequential-1000", 1000),
        payload("payload-1k", 1 << 10),
        payload("payload-10k", 10 << 10),
        payload("payload-100k", 100 << 10),
        payload("payload-1m", 1 << 20),
        // 1 s, not shorter: on engines up to 0.5.5, a timer shorter than the
        // engine's delay in storing it fails the completion.
        Scenario::new(
            "timers",
            "20 runs of 10 timers of 1 s in sequence",
            Program::Timers { n: 10, ms: 1000 },
        )
        .runs(20),
        Scenario {
            events_per_run: 20,
            event_every_ms: 50,
            ..Scenario::new(
                "events",
                "20 runs each waiting for 20 events in sequence; one is sent to each run every 50 ms until it ends",
                Program::Events { n: 20 },
            )
            .runs(20)
        },
        Scenario::new(
            "fanout-1000",
            "one run issuing 1,000 no-op tasks at once and waiting for all",
            Program::FanOut {
                n: 1000,
                task: noop(),
            },
        )
        .deadline(3600),
        Scenario::new(
            "fanout-10000",
            "one run issuing 10,000 no-op tasks at once and waiting for all",
            Program::FanOut {
                n: 10_000,
                task: noop(),
            },
        )
        .deadline(7200),
        Scenario::new(
            "concurrent-100x10",
            "100 runs at once, each of 10 no-op tasks in sequence",
            Program::Sequence {
                n: 10,
                task: noop(),
            },
        )
        .runs(100),
        Scenario::new(
            "processes-1-10x100",
            "10 runs at once, each of 100 no-op tasks in sequence, on one worker process",
            Program::Sequence {
                n: 100,
                task: noop(),
            },
        )
        .runs(10),
        Scenario::new(
            "processes-4-10x100",
            "the same 10 runs of 100 tasks, on 4 worker processes serving the queue: how often a run's next activation reaches the process holding its journal",
            Program::Sequence {
                n: 100,
                task: noop(),
            },
        )
        .runs(10)
        .worker_processes(4),
        Scenario {
            idle_secs: 60,
            split_tasks: true,
            ..Scenario::new(
                "footprint-task-worker",
                "a task-only worker: settled after start-up, 60 s idle, then 1,000 tasks of 20 ms through 100 slots",
                Program::FanOut {
                    n: 1000,
                    task: TaskSpec {
                        sleep_ms: 20,
                        ..noop()
                    },
                },
            )
        },
        heartbeat("heartbeat-100", 100),
        heartbeat("heartbeat-1000", 1000),
        Scenario::new(
            "throughput-1",
            "sustained load: 100 runs in flight for 60 s, each of one no-op task",
            Program::Sequence {
                n: 1,
                task: noop(),
            },
        )
        .sustain(100, 60),
        Scenario::new(
            "throughput-10",
            "sustained load: 50 runs in flight for 60 s, each of 10 no-op tasks in sequence",
            Program::Sequence {
                n: 10,
                task: noop(),
            },
        )
        .sustain(50, 60),
        scaling(1),
        scaling(2),
        scaling(4),
        Scenario::new(
            "fairness-2-tenants",
            "a busy tenant starts 2,000 runs at once; a quiet one then starts 100, one every 50 ms; each run is 3 no-op tasks in sequence",
            Program::Sequence { n: 3, task: noop() },
        )
        .contention(2000, 100, 50)
        .deadline(1800),
    ]
}

/// Sustained load on `processes` worker processes serving one queue, with 50
/// runs in flight for each, so the load grows with the workers: how close
/// runs/s comes to growing with them (`scaling_efficiency`, against
/// `scaling-1`).
fn scaling(processes: u32) -> Scenario {
    let (name, about) = match processes {
        1 => (
            "scaling-1",
            "sustained load on one worker process: 50 runs in flight for 60 s, each of 3 no-op tasks in sequence",
        ),
        2 => (
            "scaling-2",
            "the same load on 2 worker processes serving the queue: 100 runs in flight for 60 s",
        ),
        4 => (
            "scaling-4",
            "the same load on 4 worker processes serving the queue: 200 runs in flight for 60 s",
        ),
        _ => unreachable!("no scaling scenario for {processes} processes"),
    };
    Scenario {
        scales_from: Some("scaling-1"),
        ..Scenario::new(name, about, Program::Sequence { n: 3, task: noop() })
            .sustain(50 * u64::from(processes), 60)
            .worker_processes(processes)
    }
}

/// What a scenario measured.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ScenarioResult {
    pub name: String,
    pub about: String,
    pub upstream: Option<Upstream>,
    /// Set when the scenario could not be run at all.
    pub error: Option<String>,
    pub runs_started: u64,
    pub runs_completed: u64,
    pub runs_failed: u64,
    /// Runs still unfinished at the deadline.
    pub runs_unfinished: u64,
    /// Events sent to the runs.
    #[serde(default)]
    pub events_sent: u64,
    pub success_rate: f64,
    /// Recorded for rates only: it is a laptop's wall clock.
    pub wall_ms: u64,
    /// The idle phase as a whole: every idle window together.
    pub idle: Option<Phase>,
    /// What the worker spent from ready until it settled, before the idle
    /// phase.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub startup: Option<Startup>,
    /// The idle phase window by window.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub idle_windows: Vec<IdleWindow>,
    /// What kept climbing across the idle windows (`idle::climbing_metrics`):
    /// a leak, which makes the scenario not clean.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub idle_climbing: Vec<String>,
    pub busy: Phase,
    /// The RPCs of the unmeasured workflow worker of a split scenario.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub helper_rpc: Option<ProxyStats>,
    /// The RPCs of the unmeasured worker processes of a scenario with more
    /// than one, together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peers_rpc: Option<ProxyStats>,
    pub claimed_waiting: ClaimedWaiting,
    pub pg: PgStats,
    /// Set for a sustained-load scenario.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub throughput: Option<Throughput>,
    /// Set for a scenario of two tenants sharing the queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fairness: Option<Fairness>,
}

/// How two tenants sharing a queue fared, from each run's start request to
/// its result, as the client saw it.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Fairness {
    pub busy: Percentiles,
    pub quiet: Percentiles,
    /// The quiet tenant's median over its median when it ran alone at the
    /// start of the scenario: 1 is no wait at all behind the busy tenant.
    pub quiet_slowdown: f64,
    /// From each tenant's task being scheduled to being started.
    #[serde(default)]
    pub busy_task_wait: Percentiles,
    #[serde(default)]
    pub quiet_task_wait: Percentiles,
    /// From each tenant's run being started to its first activation.
    #[serde(default)]
    pub busy_first_activation: Percentiles,
    #[serde(default)]
    pub quiet_first_activation: Percentiles,
    /// From each tenant's task completing to its run's next task being
    /// scheduled: the activation in between.
    #[serde(default)]
    pub busy_activation_gap: Percentiles,
    #[serde(default)]
    pub quiet_activation_gap: Percentiles,
    /// From each tenant's start request to its run's completion, and from
    /// its last task's completion to the run's, from the engine's rows.
    #[serde(default)]
    pub busy_run: Percentiles,
    #[serde(default)]
    pub quiet_run: Percentiles,
    #[serde(default)]
    pub busy_last_activation: Percentiles,
    #[serde(default)]
    pub quiet_last_activation: Percentiles,
}

/// What a sustained-load scenario achieved.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Throughput {
    /// The window runs were started in.
    pub secs: f64,
    pub concurrency: u64,
    /// Worker processes serving the queue.
    #[serde(default = "one")]
    pub worker_processes: u32,
    /// The one-process scenario this one is measured against, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scales_from: Option<String>,
    pub runs_per_s: f64,
    /// Tasks run per second by every worker process together.
    pub tasks_per_s: f64,
    /// From a run's start request to its result, as the client saw it.
    pub end_to_end: Percentiles,
    /// From a task being scheduled to being started, from the engine's rows.
    pub schedule_to_start: Percentiles,
    /// From a run being submitted to its first activation, from the
    /// engine's rows. Absent from results written before it was measured.
    #[serde(default)]
    pub first_activation: Percentiles,
}

fn one() -> u32 {
    1
}

/// What the measured worker did and cost over one phase.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Phase {
    pub secs: f64,
    pub rpc: ProxyStats,
    pub worker: WorkerCost,
}

/// The measured worker's cost over a phase.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WorkerCost {
    pub activations: u64,
    pub runs_ended: u64,
    pub tasks: u64,
    pub heartbeats_recorded: u64,
    pub completion_errors: u64,
    pub cpu_us: u64,
    pub allocations: u64,
    pub allocated_bytes: u64,
    /// Live heap at the end of the phase.
    pub live_heap_bytes: u64,
    /// The highest live heap sampled during the phase.
    pub peak_live_heap_bytes: u64,
    pub max_rss_bytes: u64,
    /// Tokio tasks alive at the end of the phase, and the most sampled.
    pub tokio_alive_tasks: u64,
    pub peak_tokio_alive_tasks: u64,
}

/// Work the engine handed the worker that the language had not started,
/// sampled while the workload ran.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClaimedWaiting {
    pub samples: u64,
    pub peak_activations: u64,
    pub peak_tasks: u64,
    pub mean_tasks: f64,
}

/// Where the suite runs.
pub struct Bench {
    /// The engine's gRPC address, `host:port`.
    pub engine: String,
    pub pg: Pg,
    pub upstream: Upstream,
    /// The language of the workers the scenarios run on.
    pub language: Language,
    /// How those workers receive their work.
    pub transport: crate::worker::WorkerTransport,
}

/// The language a measured worker is written in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Language {
    /// This checkout's host, with the workloads' code as its language
    /// (`worker.rs`): what core itself costs.
    #[default]
    Rust,
    /// The Python SDK, running the same workloads through its public API
    /// (`bench/workers/python`): what a Python user's worker costs.
    Python,
    /// The TypeScript SDK, likewise (`bench/workers/typescript`).
    Typescript,
}

impl Language {
    /// The name `--worker` takes.
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "rust" => Some(Self::Rust),
            "python" => Some(Self::Python),
            "typescript" => Some(Self::Typescript),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Rust => "rust",
            Self::Python => "python",
            Self::Typescript => "typescript",
        }
    }
}

impl Bench {
    /// Runs one scenario.
    pub async fn run(&self, scenario: &Scenario) -> ScenarioResult {
        let mut result = ScenarioResult {
            name: scenario.name.to_string(),
            about: scenario.about.to_string(),
            upstream: Some(self.upstream),
            ..Default::default()
        };
        // A split scenario sends its tasks to a queue of their own, which a
        // workflow written against the Python or TypeScript SDK's API cannot
        // choose: measuring it there would measure another workload under
        // the same name.
        if scenario.split_tasks && self.language != Language::Rust {
            result.error = Some(format!(
                "not run on the {} worker: its tasks go to a queue of their own, \
                 which the SDK's workflow API does not choose",
                self.language.name()
            ));
            return result;
        }
        if let Err(error) = self.measure(scenario, &mut result).await {
            result.error = Some(error);
        }
        result
    }

    async fn measure(
        &self,
        scenario: &Scenario,
        result: &mut ScenarioResult,
    ) -> Result<(), String> {
        let proxy = Proxy::start(self.engine.clone(), self.upstream)
            .await
            .map_err(|e| format!("the proxy did not start: {e}"))?;
        let queue = format!("bench-{}-{}", scenario.name, short_id());
        let task_queue = if scenario.split_tasks {
            format!("{queue}-tasks")
        } else {
            String::new()
        };
        let program = with_task_queue(&scenario.program, &task_queue);

        // The measured worker goes through the proxy; a split scenario's
        // workflow worker talks to the engine directly and is not measured.
        let measured = Worker::spawn(
            self.language,
            WorkerSetup {
                server_url: proxy.url(),
                task_queue: if scenario.split_tasks {
                    task_queue.clone()
                } else {
                    queue.clone()
                },
                workflows: !scenario.split_tasks,
                tasks: true,
                workflow_concurrency: 100,
                task_concurrency: scenario.task_concurrency,
                workflow_pollers: 4,
                task_pollers: 4,
                transport: self.transport,
            },
        )
        .await?;
        // Its RPCs are counted on a proxy of its own, apart from the
        // measured worker's, to see what went wrong when a run does not end.
        let helper_proxy = Proxy::start(self.engine.clone(), self.upstream)
            .await
            .map_err(|e| format!("the proxy did not start: {e}"))?;
        let helper = if scenario.split_tasks {
            Some(
                Worker::spawn(
                    self.language,
                    WorkerSetup {
                        server_url: helper_proxy.url(),
                        task_queue: queue.clone(),
                        workflows: true,
                        tasks: false,
                        workflow_concurrency: 100,
                        task_concurrency: 1,
                        workflow_pollers: 4,
                        task_pollers: 1,
                        transport: self.transport,
                    },
                )
                .await?,
            )
        } else {
            None
        };

        // The other processes of a scenario with several, alike and
        // unmeasured, through a proxy of their own.
        let peers_proxy = Proxy::start(self.engine.clone(), self.upstream)
            .await
            .map_err(|e| format!("the proxy did not start: {e}"))?;
        let mut peers = Vec::new();
        for _ in 1..scenario.worker_processes {
            peers.push(
                Worker::spawn(
                    self.language,
                    WorkerSetup {
                        server_url: peers_proxy.url(),
                        task_queue: queue.clone(),
                        workflows: true,
                        tasks: true,
                        workflow_concurrency: 100,
                        task_concurrency: scenario.task_concurrency,
                        workflow_pollers: 4,
                        task_pollers: 4,
                        transport: self.transport,
                    },
                )
                .await?,
            );
        }

        let helper_before = helper_proxy.stats();
        let peers_before = peers_proxy.stats();
        let outcome = self
            .workload(scenario, &program, &queue, &proxy, &measured, result)
            .await;
        if helper.is_some() {
            result.helper_rpc = Some(helper_proxy.stats().since(&helper_before));
        }
        if !peers.is_empty() {
            let peers_rpc = peers_proxy.stats().since(&peers_before);
            // The other processes ran tasks too; a rate is for them all.
            if let Some(throughput) = result.throughput.as_mut() {
                throughput.tasks_per_s += peers_rpc.tasks_claimed() as f64 / throughput.secs;
            }
            result.peers_rpc = Some(peers_rpc);
        }
        measured.stop().await;
        for peer in peers {
            peer.stop().await;
        }
        if let Some(helper) = helper {
            helper.stop().await;
        }
        outcome
    }

    async fn workload(
        &self,
        scenario: &Scenario,
        program: &Program,
        queue: &str,
        proxy: &Proxy,
        worker: &Worker,
        result: &mut ScenarioResult,
    ) -> Result<(), String> {
        let client = Connection::connect(
            ConnectOptions::new(format!("http://{}", self.engine)).with_max_message_bytes(64 << 20),
        )
        .await
        .map_err(|e| format!("the client did not connect: {e}"))?
        .workflow_client();

        // Let registration and the first polls settle, then start counting.
        tokio::time::sleep(Duration::from_secs(1)).await;
        // An idle phase measures a worker that has settled after start-up.
        if scenario.idle_secs > 0 {
            result.startup = Some(worker.settle().await?);
        }
        self.pg.reset().await?;

        if scenario.idle_secs > 0 {
            proxy.reset_peaks();
            let rpc = proxy.stats();
            let before = worker.snapshot().await?;
            let started = Instant::now();
            let window = Duration::from_secs(scenario.idle_secs) / idle::IDLE_WINDOWS as u32;
            let mut ends = Vec::new();
            let mut last = (before, Instant::now());
            for _ in 0..idle::IDLE_WINDOWS {
                tokio::time::sleep(window).await;
                let end = worker.snapshot().await?;
                let at = Instant::now();
                result.idle_windows.push(IdleWindow {
                    secs: (at - last.1).as_secs_f64(),
                    cpu_us: end.process.cpu_us() - last.0.process.cpu_us(),
                    rss_bytes: worker.rss_bytes().await,
                    live_heap_bytes: end.process.live_heap_bytes,
                    tokio_alive_tasks: end.process.tokio_alive_tasks,
                });
                ends.push(end);
                last = (end, at);
            }
            let after = last.0;
            result.idle = Some(Phase {
                secs: started.elapsed().as_secs_f64(),
                rpc: proxy.stats().since(&rpc),
                worker: cost(&before, &after, &ends),
            });
            result.idle_climbing = idle::climbing_metrics(&result.idle_windows);
        }

        proxy.reset_peaks();
        let rpc = proxy.stats();
        let before = worker.snapshot().await?;
        let started = Instant::now();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(scenario.deadline_secs);

        let input = serde_json::to_vec(program).map_err(|e| e.to_string())?;
        let mut runs = Vec::new();
        let events_sent = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let latencies = Arc::new(std::sync::Mutex::new(Vec::<f64>::new()));
        let started_count = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let quiet_alone = Arc::new(std::sync::Mutex::new(Vec::<f64>::new()));
        let busy_latencies = Arc::new(std::sync::Mutex::new(Vec::<f64>::new()));
        let quiet_latencies = Arc::new(std::sync::Mutex::new(Vec::<f64>::new()));
        match (scenario.sustain, scenario.contention) {
            // The quiet tenant alone first, for its idle time; then the
            // busy tenant's burst, and the quiet tenant's runs one by one
            // while it drains.
            (_, Some(contention)) => {
                // Each tenant on its own connection, as two tenants' clients
                // are: one connection carries a limited number of calls at
                // once, so the busy tenant's 2,000 waiting calls would
                // otherwise hold the quiet tenant's back in the client.
                let quiet_client = Connection::connect(
                    ConnectOptions::new(format!("http://{}", self.engine))
                        .with_max_message_bytes(64 << 20),
                )
                .await
                .map_err(|e| format!("the quiet tenant's client did not connect: {e}"))?
                .workflow_client();
                for i in 0..10u64 {
                    let began = Instant::now();
                    let end = run_one(
                        quiet_client.clone(),
                        format!("{queue}-alone-{i}"),
                        queue.to_string(),
                        input.clone(),
                        None,
                        Some(QUIET_KEY),
                        deadline,
                    )
                    .await;
                    if matches!(end, RunEnd::Completed) {
                        quiet_alone
                            .lock()
                            .expect("latencies")
                            .push(began.elapsed().as_secs_f64() * 1000.0);
                    }
                }
                let timed = |key: &'static str, i: u64, sink: Arc<std::sync::Mutex<Vec<f64>>>| {
                    let client = if key == QUIET_KEY {
                        quiet_client.clone()
                    } else {
                        client.clone()
                    };
                    let input = input.clone();
                    let queue = queue.to_string();
                    async move {
                        let began = Instant::now();
                        let end = run_one(
                            client,
                            format!("{queue}-{key}-{i}"),
                            queue,
                            input,
                            None,
                            Some(key),
                            deadline,
                        )
                        .await;
                        if matches!(end, RunEnd::Completed) {
                            sink.lock()
                                .expect("latencies")
                                .push(began.elapsed().as_secs_f64() * 1000.0);
                        }
                        vec![end]
                    }
                };
                for i in 0..contention.burst {
                    runs.push(tokio::spawn(timed(BUSY_KEY, i, busy_latencies.clone())));
                }
                for i in 0..contention.trickle {
                    tokio::time::sleep(Duration::from_millis(contention.trickle_every_ms)).await;
                    runs.push(tokio::spawn(timed(QUIET_KEY, i, quiet_latencies.clone())));
                }
                started_count.store(
                    contention.burst + contention.trickle,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
            (None, None) => {
                for i in 0..scenario.runs {
                    let client = client.clone();
                    let input = input.clone();
                    let workflow_id = format!("{queue}-{i}");
                    let queue = queue.to_string();
                    let events = (scenario.events_per_run > 0)
                        .then(|| (scenario.event_every_ms, events_sent.clone()));
                    runs.push(tokio::spawn(async move {
                        vec![
                            run_one(client, workflow_id, queue, input, events, None, deadline)
                                .await,
                        ]
                    }));
                }
                started_count.store(scenario.runs, std::sync::atomic::Ordering::Relaxed);
            }
            // A closed loop per slot: each starts a run, waits for its end,
            // and starts the next, until the window closes.
            (Some(sustain), None) => {
                let window_ends = Instant::now() + Duration::from_secs(sustain.secs);
                for slot in 0..sustain.concurrency {
                    let client = client.clone();
                    let input = input.clone();
                    let queue = queue.to_string();
                    let latencies = latencies.clone();
                    let started_count = started_count.clone();
                    runs.push(tokio::spawn(async move {
                        let mut ends = Vec::new();
                        let mut n = 0u64;
                        while Instant::now() < window_ends {
                            let workflow_id = format!("{queue}-{slot}-{n}");
                            n += 1;
                            started_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            let began = Instant::now();
                            let end = run_one(
                                client.clone(),
                                workflow_id,
                                queue.clone(),
                                input.clone(),
                                None,
                                None,
                                deadline,
                            )
                            .await;
                            if matches!(end, RunEnd::Completed) {
                                latencies
                                    .lock()
                                    .expect("latencies")
                                    .push(began.elapsed().as_secs_f64() * 1000.0);
                            }
                            ends.push(end);
                        }
                        ends
                    }));
                }
            }
        }

        let sampling = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let sampler = {
            let sampling = sampling.clone();
            let worker = worker.clone();
            let proxy = proxy.clone();
            let rpc = rpc.clone();
            tokio::spawn(async move {
                let mut samples = Vec::new();
                let mut waiting = ClaimedWaiting::default();
                let mut total_tasks = 0u64;
                while sampling.load(std::sync::atomic::Ordering::Relaxed) {
                    tokio::time::sleep(SAMPLE_EVERY).await;
                    let stats = proxy.stats().since(&rpc);
                    let Ok(snapshot) = worker.snapshot().await else {
                        break;
                    };
                    let activations = stats
                        .activations_claimed()
                        .saturating_sub(snapshot.activations - before.activations);
                    let tasks = stats
                        .tasks_claimed()
                        .saturating_sub(snapshot.tasks_started - before.tasks_started);
                    waiting.samples += 1;
                    waiting.peak_activations = waiting.peak_activations.max(activations);
                    waiting.peak_tasks = waiting.peak_tasks.max(tasks);
                    total_tasks += tasks;
                    samples.push(snapshot);
                }
                if waiting.samples > 0 {
                    waiting.mean_tasks = total_tasks as f64 / waiting.samples as f64;
                }
                (samples, waiting)
            })
        };

        for run in runs {
            match run.await {
                Ok(ends) => {
                    for end in ends {
                        match end {
                            RunEnd::Completed => result.runs_completed += 1,
                            RunEnd::Failed => result.runs_failed += 1,
                            RunEnd::Unfinished => result.runs_unfinished += 1,
                        }
                    }
                }
                Err(_) => result.runs_unfinished += 1,
            }
        }
        result.runs_started = started_count.load(std::sync::atomic::Ordering::Relaxed);
        result.wall_ms = started.elapsed().as_millis() as u64;
        result.events_sent = events_sent.load(std::sync::atomic::Ordering::Relaxed);
        sampling.store(false, std::sync::atomic::Ordering::Relaxed);
        let (samples, waiting) = sampler.await.unwrap_or_default();
        let after = worker.snapshot().await?;
        result.busy = Phase {
            secs: started.elapsed().as_secs_f64(),
            rpc: proxy.stats().since(&rpc),
            worker: cost(&before, &after, &samples),
        };
        result.claimed_waiting = waiting;
        if self.language != Language::Rust {
            // An SDK does not say how many activations it ran; the proxy
            // counted every one it handed the worker. What the worker had
            // claimed and not started is measured against its own count, so
            // it is not known here.
            result.busy.worker.activations = result.busy.rpc.activations_claimed();
            result.claimed_waiting = ClaimedWaiting::default();
        }
        result.success_rate = if result.runs_started == 0 {
            1.0
        } else {
            result.runs_completed as f64 / result.runs_started as f64
        };
        result.pg = self.pg.read().await?;
        if let Some(sustain) = scenario.sustain {
            let window = result.busy.secs.max(f64::EPSILON);
            let end_to_end =
                Percentiles::of(std::mem::take(&mut *latencies.lock().expect("latencies")));
            result.throughput = Some(Throughput {
                secs: window,
                concurrency: sustain.concurrency,
                worker_processes: scenario.worker_processes,
                scales_from: scenario.scales_from.map(str::to_string),
                runs_per_s: result.runs_completed as f64 / window,
                tasks_per_s: result.busy.worker.tasks as f64 / window,
                end_to_end,
                schedule_to_start: self.pg.schedule_to_start(queue).await?,
                first_activation: self.pg.first_activations(queue).await?,
            });
        }
        if scenario.contention.is_some() {
            let alone =
                Percentiles::of(std::mem::take(&mut *quiet_alone.lock().expect("latencies")));
            let busy = Percentiles::of(std::mem::take(
                &mut *busy_latencies.lock().expect("latencies"),
            ));
            let quiet = Percentiles::of(std::mem::take(
                &mut *quiet_latencies.lock().expect("latencies"),
            ));
            let (busy_task_wait, busy_first_activation) =
                self.pg.waits_of_key(queue, BUSY_KEY).await?;
            let (quiet_task_wait, quiet_first_activation) =
                self.pg.waits_of_key(queue, QUIET_KEY).await?;
            let (busy_run, busy_last_activation) = self.pg.run_ends_of_key(queue, BUSY_KEY).await?;
            let (quiet_run, quiet_last_activation) =
                self.pg.run_ends_of_key(queue, QUIET_KEY).await?;
            result.fairness = Some(Fairness {
                busy_run,
                quiet_run,
                busy_last_activation,
                quiet_last_activation,
                quiet_slowdown: if alone.p50_ms > 0.0 {
                    quiet.p50_ms / alone.p50_ms
                } else {
                    0.0
                },
                busy,
                quiet,
                busy_task_wait,
                quiet_task_wait,
                busy_first_activation,
                quiet_first_activation,
                busy_activation_gap: self.pg.activation_gaps_of_key(queue, BUSY_KEY).await?,
                quiet_activation_gap: self.pg.activation_gaps_of_key(queue, QUIET_KEY).await?,
            });
        }
        Ok(())
    }
}

enum RunEnd {
    Completed,
    Failed,
    Unfinished,
}

async fn run_one(
    client: WorkflowClient,
    workflow_id: String,
    queue: String,
    input: Vec<u8>,
    events: Option<(u64, Arc<std::sync::atomic::AtomicU64>)>,
    fairness_key: Option<&'static str>,
    deadline: tokio::time::Instant,
) -> RunEnd {
    let mut opts =
        StartWorkflowOpts::new(workflow_id.clone(), program::WORKFLOW_TYPE, &queue, input);
    if let Some(key) = fairness_key {
        opts = opts.with_fairness(key, 1.0);
    }
    let handle = match client.start_workflow_with_options(opts).await {
        Ok(handle) => handle,
        Err(_) => return RunEnd::Failed,
    };
    let run_id = handle.run_id().to_string();
    let sender = events.map(|(every_ms, sent)| {
        let client = client.clone();
        let workflow_id = workflow_id.clone();
        tokio::spawn(async move {
            for i in 0u64..=u64::MAX {
                tokio::time::sleep(Duration::from_millis(every_ms)).await;
                if client
                    .send_event(&workflow_id, None, program::EVENT_NAME, i)
                    .await
                    .is_ok()
                {
                    sent.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
        })
    });
    let end = client
        .get_workflow_result_until(&workflow_id, &run_id, Some(deadline))
        .await;
    if let Some(sender) = sender {
        sender.abort();
    }
    match end {
        Ok(_) => RunEnd::Completed,
        Err(Error::Timeout { .. }) => RunEnd::Unfinished,
        Err(_) => RunEnd::Failed,
    }
}

fn cost(before: &Snapshot, after: &Snapshot, samples: &[Snapshot]) -> WorkerCost {
    WorkerCost {
        activations: after.activations - before.activations,
        runs_ended: after.runs_ended - before.runs_ended,
        tasks: after.tasks_completed - before.tasks_completed,
        heartbeats_recorded: after.heartbeats_recorded - before.heartbeats_recorded,
        completion_errors: after.completion_errors - before.completion_errors,
        cpu_us: after.process.cpu_us() - before.process.cpu_us(),
        allocations: after.process.allocations - before.process.allocations,
        allocated_bytes: after.process.allocated_bytes - before.process.allocated_bytes,
        live_heap_bytes: after.process.live_heap_bytes,
        peak_live_heap_bytes: samples
            .iter()
            .chain(std::iter::once(after))
            .map(|s| s.process.live_heap_bytes)
            .max()
            .unwrap_or(0),
        max_rss_bytes: after.process.max_rss_bytes,
        tokio_alive_tasks: after.process.tokio_alive_tasks,
        peak_tokio_alive_tasks: samples
            .iter()
            .chain(std::iter::once(after))
            .map(|s| s.process.tokio_alive_tasks)
            .max()
            .unwrap_or(0),
    }
}

fn with_task_queue(program: &Program, queue: &str) -> Program {
    let set = |task: &TaskSpec| TaskSpec {
        task_queue: queue.to_string(),
        ..task.clone()
    };
    match program {
        Program::Sequence { n, task } => Program::Sequence {
            n: *n,
            task: set(task),
        },
        Program::FanOut { n, task } => Program::FanOut {
            n: *n,
            task: set(task),
        },
        other => other.clone(),
    }
}

fn short_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..8].to_string()
}

/// A worker process, driven over its stdin and stdout.
#[derive(Clone)]
struct Worker {
    inner: Arc<Mutex<WorkerIo>>,
    /// What the worker said when it was ready, and when it said it.
    ready: Snapshot,
    ready_at: Instant,
    pid: Option<u32>,
}

struct WorkerIo {
    child: Child,
    stdin: ChildStdin,
    lines: Lines<BufReader<ChildStdout>>,
}

impl Worker {
    async fn spawn(language: Language, setup: WorkerSetup) -> Result<Self, String> {
        let setup = serde_json::to_string(&setup).map_err(|e| e.to_string())?;
        let workers = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("workers");
        let mut command = match language {
            Language::Rust => {
                let mut command = tokio::process::Command::new(
                    std::env::current_exe().map_err(|e| e.to_string())?,
                );
                command.arg("worker");
                command
            }
            // BENCH_PYTHON and BENCH_NODE name the interpreter, which has the
            // SDK installed (bench/README.md).
            Language::Python => {
                let mut command = tokio::process::Command::new(
                    std::env::var("BENCH_PYTHON").unwrap_or_else(|_| "python3".into()),
                );
                command.arg(workers.join("python/worker.py"));
                command
            }
            Language::Typescript => {
                let mut command = tokio::process::Command::new(
                    std::env::var("BENCH_NODE").unwrap_or_else(|_| "node".into()),
                );
                command.arg(workers.join("typescript/worker.mjs"));
                command
            }
        };
        let mut child = command
            .arg(setup)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| format!("the worker did not start: {e}"))?;
        let stdin = child.stdin.take().ok_or("no worker stdin")?;
        let stdout = child.stdout.take().ok_or("no worker stdout")?;
        let pid = child.id();
        let mut io = WorkerIo {
            child,
            stdin,
            lines: BufReader::new(stdout).lines(),
        };
        let ready = tokio::time::timeout(Duration::from_secs(30), io.expect("ready"))
            .await
            .map_err(|_| "the worker did not get ready in 30 s".to_string())??;
        Ok(Self {
            inner: Arc::new(Mutex::new(io)),
            ready,
            ready_at: Instant::now(),
            pid,
        })
    }

    /// Waits until the worker's CPU rate is flat over consecutive windows,
    /// or the cap, and returns what it spent from ready until then.
    async fn settle(&self) -> Result<Startup, String> {
        let begun = Instant::now();
        let mut rates = Vec::new();
        let mut last = (self.snapshot().await?, Instant::now());
        loop {
            tokio::time::sleep(Duration::from_secs(idle::SETTLE_WINDOW_SECS)).await;
            let now = (self.snapshot().await?, Instant::now());
            let secs = (now.1 - last.1).as_secs_f64().max(f64::EPSILON);
            rates.push((now.0.process.cpu_us() - last.0.process.cpu_us()) as f64 / secs);
            last = now;
            let settled = idle::settled(&rates);
            if settled || begun.elapsed() >= Duration::from_secs(idle::SETTLE_MAX_SECS) {
                return Ok(Startup {
                    secs: (last.1 - self.ready_at).as_secs_f64(),
                    cpu_us: last.0.process.cpu_us() - self.ready.process.cpu_us(),
                    before_ready_cpu_us: self.ready.process.cpu_us(),
                    settled,
                    warmup_cpu_us_per_s: rates,
                });
            }
        }
    }

    /// The worker's resident set now, from `ps` (in kilobytes on Linux and
    /// macOS alike), or 0 when it cannot be read. Read from outside, so it
    /// is the same for every language and costs the worker nothing.
    async fn rss_bytes(&self) -> u64 {
        let Some(pid) = self.pid else {
            return 0;
        };
        let Ok(output) = tokio::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid.to_string()])
            .output()
            .await
        else {
            return 0;
        };
        String::from_utf8_lossy(&output.stdout)
            .trim()
            .parse::<u64>()
            .map_or(0, |kib| kib * 1024)
    }

    async fn snapshot(&self) -> Result<Snapshot, String> {
        let mut io = self.inner.lock().await;
        io.send("snapshot").await?;
        io.expect("snapshot").await
    }

    async fn stop(&self) {
        let mut io = self.inner.lock().await;
        if io.send("stop").await.is_ok() {
            let _ = tokio::time::timeout(Duration::from_secs(30), io.expect("stopped")).await;
        }
        if tokio::time::timeout(Duration::from_secs(10), io.child.wait())
            .await
            .is_err()
        {
            let _ = io.child.kill().await;
        }
    }
}

impl WorkerIo {
    async fn send(&mut self, line: &str) -> Result<(), String> {
        self.stdin
            .write_all(format!("{line}\n").as_bytes())
            .await
            .map_err(|e| format!("the worker went away: {e}"))?;
        self.stdin.flush().await.map_err(|e| e.to_string())
    }

    async fn expect(&mut self, kind: &str) -> Result<Snapshot, String> {
        let prefix = format!("{LINE_PREFIX}{kind} ");
        loop {
            let line = self
                .lines
                .next_line()
                .await
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("the worker exited before saying {kind}"))?;
            if let Some(json) = line.strip_prefix(&prefix) {
                return serde_json::from_str(json).map_err(|e| e.to_string());
            }
        }
    }
}
