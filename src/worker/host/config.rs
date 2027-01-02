//! One worker's configuration, and every default its drivers are built with.
//!
//! The defaults were retyped in each SDK (the Python and TypeScript native
//! modules and the Rust SDK each hard-coded the same poll timeouts,
//! heartbeat interval and protocol version). They live here, once.

use std::collections::HashMap;
use std::time::Duration;

use crate::client::ConnectOptions;
use crate::transport::TlsConfig;
use crate::types::StepIdScheme;
use crate::worker::drivers::actor::ActorDriverConfig;
use crate::worker::drivers::registration::WorkerRegistrationConfig;
use crate::worker::drivers::task::TaskDriverConfig;
use crate::worker::drivers::workflow::WorkflowDriverConfig;
use crate::worker::{CompletionRetryConfig, BUILT_IN_TASK_TYPES};

/// How long a workflow poll waits for work.
pub const WORKFLOW_POLL_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a task poll waits for work.
pub const TASK_POLL_TIMEOUT: Duration = Duration::from_secs(60);
/// How long an actor poll waits for work.
pub const ACTOR_POLL_TIMEOUT: Duration = Duration::from_secs(30);
/// How often a running task is heartbeated for, when it does not heartbeat
/// itself.
pub const TASK_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
/// How often the worker tells the engine it is alive, unless configured.
pub const WORKER_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(10);
/// How many of each kind of work run at once, unless configured.
pub const DEFAULT_CONCURRENCY: u32 = 100;
/// How many polls each driver keeps open, unless configured.
pub const POLLERS_PER_DRIVER: usize = 4;
/// How long a stopping worker gives the language to finish the work it
/// holds, unless configured. Well inside the 30 seconds a container
/// orchestrator usually allows a process to stop.
pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// How long a run held between activations goes without one before the
/// kernel may give its place to another run, when it decides which runs
/// are held ([`HostConfig::live_run_idle_after`]).
pub const DEFAULT_LIVE_RUN_IDLE_AFTER: Duration = Duration::from_secs(60);
/// The shortest turn a run holds a live-run place for while other runs wait
/// for one ([`HostConfig::live_run_turn`]).
pub const DEFAULT_LIVE_RUN_TURN: Duration = Duration::from_secs(5);
/// How long the drivers keep running past the shutdown grace, to send the
/// last results and hand back the activations the language did not finish.
pub const RELEASE_MARGIN: Duration = Duration::from_secs(5);
/// How many sessions a worker hosts at once, unless configured.
pub const DEFAULT_MAX_SESSIONS: usize = 10;

/// How often a session's worker asks whether the workflow that opened it
/// has ended, unless configured.
pub const DEFAULT_SESSION_CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// How long a worker on the stream transport that fell back to polling
/// first waits before it tries the stream again, unless configured.
pub const DEFAULT_STREAM_RETRY: Duration = Duration::from_secs(30);

/// One budget of work capacity the worker's workflow, task and actor drivers
/// share, so the worker as a whole holds no more than it can run.
///
/// Each workflow activation the worker holds takes `workflow_weight` units,
/// each task `task_weight` and each actor operation `actor_weight`, from the
/// moment the poll that claims it is made until its result is reported. Each
/// driver's own limit ([`HostConfig::with_concurrency`]) stays a ceiling
/// within the budget: the budget only ever lowers what a driver may hold.
///
/// With a budget, a driver whose last poll brought nothing asks for one item
/// at a time, so an idle driver's open poll holds one credit's units and not
/// a batch's; and a poll asking for several takes the extra credits only
/// while that leaves enough units for the other drivers' polls to hold one
/// credit each.
///
/// Every open poll holds one credit's units while it waits, so the budget
/// must cover one credit for each poll the drivers keep open
/// ([`HostConfig::with_pollers`]); otherwise one driver's idle polls could
/// hold all of it and keep the others from polling for up to a whole long
/// poll. A worker whose budget does not cover them starts with fewer polls,
/// the driver holding most cut first and never below one; one whose budget
/// does not cover one poll a driver has its budget raised to that. Either
/// is logged as a warning. Polls on session queues are not counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkBudget {
    /// Units in the budget (at least one).
    pub units: u32,
    /// Units one workflow activation takes (at least one).
    pub workflow_weight: u32,
    /// Units one task takes (at least one).
    pub task_weight: u32,
    /// Units one actor operation takes (at least one).
    pub actor_weight: u32,
}

impl WorkBudget {
    /// A budget of `units`, in which an activation, a task and an actor
    /// operation each take one.
    pub fn new(units: u32) -> Self {
        Self {
            units,
            workflow_weight: 1,
            task_weight: 1,
            actor_weight: 1,
        }
    }

    /// Weighs a workflow activation as `workflow` units and a task as
    /// `task`. A weight above the whole budget counts as the whole budget.
    pub fn with_weights(mut self, workflow: u32, task: u32) -> Self {
        self.workflow_weight = workflow;
        self.task_weight = task;
        self
    }

    /// Weighs an actor operation as `actor` units. A weight above the whole
    /// budget counts as the whole budget.
    pub fn with_actor_weight(mut self, actor: u32) -> Self {
        self.actor_weight = actor;
        self
    }
}

/// One worker's configuration.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct HostConfig {
    /// How every connection the worker opens reaches the engine: its
    /// address, the namespace the worker serves, the credentials and TLS
    /// settings, the connect timeout and the message limit. The same options
    /// a client is connected with ([`crate::Connection`]).
    pub connection: ConnectOptions,
    /// The task queue the worker polls.
    pub task_queue: String,
    /// The worker's identity, the same for every driver and every
    /// registration for the worker's whole life.
    pub identity: String,
    /// The release the worker runs; runs are bound to it on first claim.
    pub version_id: Option<String>,
    /// Workflow activations run at once.
    pub max_concurrent_workflows: u32,
    /// Tasks run at once.
    pub max_concurrent_tasks: u32,
    /// Actor operations run at once.
    pub max_concurrent_actor_operations: u32,
    /// Polls the workflow driver keeps open (at least one).
    pub workflow_pollers: usize,
    /// Polls the task driver keeps open (at least one).
    pub task_pollers: usize,
    /// Polls the actor driver keeps open (at least one).
    pub actor_pollers: usize,
    /// How often the worker, and its actor service registration, tell the
    /// engine they are alive.
    pub heartbeat_interval: Duration,
    /// Sessions hosted at once. A session creation that finds every slot
    /// taken waits for one to come free, up to its creation timeout; it is
    /// not passed on to another worker.
    pub max_sessions: usize,
    /// How often the worker asks the engine whether the workflow that opened
    /// each of its sessions is still running. A session whose workflow has
    /// ended (completed, failed, cancelled, terminated or timed out) is
    /// closed, whether or not the workflow completed it. An engine that
    /// refuses the question leaves each session to its execution timeout.
    pub session_check_interval: Duration,
    /// How long a stopping worker gives the language to finish the work it
    /// holds. Workflow activations still held after it are handed back to
    /// the engine; tasks and actor operations still running are left to
    /// their timeouts, since the engine cannot take them back.
    pub shutdown_grace: Duration,
    /// The SDK running the worker, reported to the engine, for example
    /// `orcher-sdk-ts`.
    pub sdk_name: String,
    /// The SDK's version.
    pub sdk_version: String,
    /// The worker protocol version the worker reports, numbered as in
    /// [`crate::worker_protocol`]. What a version promises covers
    /// the language SDK too, so the SDK raises it once it does what the
    /// version says. Default:
    /// [`CANCEL_REQUEST`](crate::worker_protocol::CANCEL_REQUEST).
    pub protocol_version: u32,
    /// Every step-id scheme the language SDK can replay, reported on each
    /// poll. The engine hands the worker only runs bound to one of them, and
    /// binds a run it activates for the first time: to the kernel's scheme
    /// when it is listed and the run is new, otherwise to the SDK's own.
    /// Empty (the default) reports none, and the worker gets only runs no
    /// scheme is bound to, as before schemes; see
    /// `docs/kernel-protocol-v1.md` §8.3.
    pub supported_step_ids: Vec<StepIdScheme>,
    /// One budget the workflow, task and actor drivers share, if any. `None` (the
    /// default) limits each driver by its own concurrency alone.
    pub work_budget: Option<WorkBudget>,
    /// The limits over which the worker stops claiming new work: the
    /// process's CPU and memory, and the language runtime's own signal
    /// ([`Host::report_pressure`](crate::Host::report_pressure)). None is set
    /// by default, and then load never holds the worker back.
    pub pressure_limits: crate::PressureLimits,
    /// How the worker receives its workflow activations and tasks: polling
    /// (the default), or one stream on which the engine pushes them
    /// ([`Transport::Stream`](crate::Transport::Stream)). Actor operations
    /// are polled either way.
    pub transport: crate::Transport,
    /// On [`Transport::Stream`](crate::Transport::Stream), how long after
    /// falling back to polling the worker first tries to open the stream
    /// again: 30 s unless configured, and at least one second and at most
    /// five minutes whatever is configured. Each try that fails doubles the
    /// wait, up to five minutes, with up to a fifth more at random. An engine that
    /// does not serve the stream is tried every five minutes. Once a stream
    /// opens, the worker takes its work from it again.
    pub stream_retry: Duration,
    /// How many runs the language SDK keeps suspended between activations
    /// ("live runs", `docs/workflow-cache.md`). A run it holds is sent a
    /// continuation, carrying only its new outcomes, when nothing of the run
    /// happened elsewhere since its last activation here. 0 (the default):
    /// the SDK holds none, and every activation is a full one.
    pub max_live_runs: usize,
    /// The language SDK holds a run between activations only when the
    /// kernel tells it to, and drops the runs the kernel releases
    /// (`Capabilities.kernel_holds_live_runs`). The kernel then decides which
    /// runs are held: with more runs active than
    /// [`max_live_runs`](Self::max_live_runs), places go to runs in turns
    /// ([`live_run_turn`](Self::live_run_turn)), and while every place is
    /// taken the worker polls only for the runs it holds, so the others wait
    /// in the engine's queue instead of replaying their journals on every
    /// step. A held run whose turn is over, or that has gone
    /// [`live_run_idle_after`](Self::live_run_idle_after) without an
    /// activation, gives its place to the next run. `false` (the default):
    /// the SDK decides for itself, and the kernel follows what it drops.
    pub kernel_holds_live_runs: bool,
    /// How long a run held between activations goes without one before the
    /// kernel may give its place to another run, when it decides which runs
    /// are held ([`kernel_holds_live_runs`](Self::kernel_holds_live_runs)).
    /// Default: one minute.
    pub live_run_idle_after: Duration,
    /// The shortest turn a run holds a live-run place for while other runs
    /// wait for one, when the kernel decides which runs are held
    /// ([`kernel_holds_live_runs`](Self::kernel_holds_live_runs)). A run's
    /// turn is ten times as long as the replay that gave it its place, and
    /// never shorter than this, so replay stays a small share of the
    /// worker's time however long the runs' histories grow. A run waits for
    /// a place at most about (active runs / places) turns. Default: five
    /// seconds.
    pub live_run_turn: Duration,
    /// The language SDK runs verify activations
    /// (`RunActivation.mode`, `docs/workflow-versioning.md`): it runs
    /// nothing the run's history does not answer. With a
    /// [`version_id`](Self::version_id), the worker then takes part in
    /// release checks of its release: it replays open runs of other
    /// releases and reports whether its code can take them over. `false`
    /// (the default): it is sent no verify activations.
    pub verify_activations: bool,
    /// With a [`version_id`](Self::version_id), the worker takes runs that
    /// move to its release when it is the queue's current one: runs bound
    /// to an older release are offered to it at their next activation, with
    /// their whole history. It keeps a run its code replays and refuses one
    /// it does not, which then stays with its own release for good. The
    /// queue's move policy decides which runs are offered; nothing in the
    /// language SDK changes. `true` (the default); `false` takes no run
    /// another release started. See `docs/workflow-versioning.md`.
    pub candidate_activations: bool,
}

impl HostConfig {
    /// A worker on `task_queue`, connected as `connection` says (an
    /// address alone is the engine there, in the `default` namespace), with
    /// every other setting at its default. Its identity is generated here,
    /// once.
    pub fn new(connection: impl Into<ConnectOptions>, task_queue: impl Into<String>) -> Self {
        Self {
            connection: connection.into(),
            task_queue: task_queue.into(),
            identity: format!("orcher-worker-{}", uuid::Uuid::new_v4()),
            version_id: None,
            max_concurrent_workflows: DEFAULT_CONCURRENCY,
            max_concurrent_tasks: DEFAULT_CONCURRENCY,
            max_concurrent_actor_operations: DEFAULT_CONCURRENCY,
            workflow_pollers: POLLERS_PER_DRIVER,
            task_pollers: POLLERS_PER_DRIVER,
            actor_pollers: POLLERS_PER_DRIVER,
            heartbeat_interval: WORKER_HEARTBEAT_INTERVAL,
            max_sessions: DEFAULT_MAX_SESSIONS,
            session_check_interval: DEFAULT_SESSION_CHECK_INTERVAL,
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            sdk_name: String::new(),
            sdk_version: String::new(),
            protocol_version: crate::worker_protocol::CANCEL_REQUEST,
            supported_step_ids: Vec::new(),
            work_budget: None,
            pressure_limits: crate::PressureLimits::new(),
            transport: crate::Transport::Poll,
            stream_retry: DEFAULT_STREAM_RETRY,
            max_live_runs: 0,
            kernel_holds_live_runs: false,
            live_run_idle_after: DEFAULT_LIVE_RUN_IDLE_AFTER,
            live_run_turn: DEFAULT_LIVE_RUN_TURN,
            verify_activations: false,
            candidate_activations: true,
        }
    }

    /// Serves `namespace`.
    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.connection.namespace = namespace.into();
        self
    }

    /// Uses `identity` instead of the generated one.
    ///
    /// Give workers of different namespaces different identities: the actor
    /// service keeps one registration per identity, so a worker registering
    /// its actors under an identity another namespace's worker uses moves
    /// that registration to its own namespace.
    pub fn with_identity(mut self, identity: impl Into<String>) -> Self {
        let identity = identity.into();
        if !identity.trim().is_empty() {
            self.identity = identity;
        }
        self
    }

    /// Sends `api_key` on every connection.
    pub fn with_api_key(mut self, api_key: impl Into<String>) -> Self {
        self.connection.api_key = Some(api_key.into());
        self
    }

    /// Sends the token `credentials` holds on every connection, renewed as
    /// it says; see [`crate::Credentials`].
    pub fn with_credentials(mut self, credentials: crate::Credentials) -> Self {
        self.connection.credentials = Some(credentials);
        self
    }

    /// Sends the token in the file at `path`, read again when it changes;
    /// see [`crate::Credentials::file`].
    pub fn with_api_key_file(self, path: impl Into<std::path::PathBuf>) -> Self {
        self.with_credentials(crate::Credentials::file(path))
    }

    /// Sends the token `provider` hands over, asked again before it
    /// expires; see [`crate::Credentials::provider`].
    pub fn with_api_key_provider<F, Fut>(self, provider: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = std::result::Result<crate::ApiKeyToken, String>>
            + Send
            + 'static,
    {
        self.with_credentials(crate::Credentials::provider(provider))
    }

    /// Names `organization_id` on every connection.
    pub fn with_organization_id(mut self, organization_id: impl Into<String>) -> Self {
        self.connection.organization_id = Some(organization_id.into());
        self
    }

    /// Uses `tls` for every connection.
    pub fn with_tls(mut self, tls: TlsConfig) -> Self {
        self.connection.tls = Some(tls);
        self
    }

    /// Runs release `version_id`. A blank one means no release.
    pub fn with_version_id(mut self, version_id: impl Into<String>) -> Self {
        let version_id = version_id.into();
        self.version_id = (!version_id.trim().is_empty()).then_some(version_id);
        self
    }

    /// Runs at most these many workflow activations, tasks and actor
    /// operations at once.
    pub fn with_concurrency(mut self, workflows: u32, tasks: u32, actor_operations: u32) -> Self {
        self.max_concurrent_workflows = workflows;
        self.max_concurrent_tasks = tasks;
        self.max_concurrent_actor_operations = actor_operations;
        self
    }

    /// Shares `budget` between the workflow, task and actor drivers, within
    /// each one's own concurrency.
    pub fn with_work_budget(mut self, budget: WorkBudget) -> Self {
        self.work_budget = Some(budget);
        self
    }

    /// Keeps this many polls open per driver; zero counts as one.
    pub fn with_pollers(mut self, workflows: usize, tasks: usize, actors: usize) -> Self {
        self.workflow_pollers = workflows.max(1);
        self.task_pollers = tasks.max(1);
        self.actor_pollers = actors.max(1);
        self
    }

    /// Tells the engine the worker is alive this often.
    pub fn with_heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    /// Hosts at most `max_sessions` sessions at once.
    pub fn with_max_sessions(mut self, max_sessions: usize) -> Self {
        self.max_sessions = max_sessions;
        self
    }

    /// Asks this often whether the workflow that opened each session has
    /// ended; see [`HostConfig::session_check_interval`].
    pub fn with_session_check_interval(mut self, interval: Duration) -> Self {
        self.session_check_interval = interval;
        self
    }

    /// Gives the language `grace` to finish its work when the worker stops.
    pub fn with_shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace;
        self
    }

    /// How the drivers report results: past the shutdown grace, they keep
    /// sending for [`RELEASE_MARGIN`].
    pub fn completion_retry(&self) -> CompletionRetryConfig {
        CompletionRetryConfig::default().with_shutdown_grace(self.shutdown_grace + RELEASE_MARGIN)
    }

    /// Reports the SDK running the worker.
    pub fn with_sdk(mut self, name: impl Into<String>, version: impl Into<String>) -> Self {
        self.sdk_name = name.into();
        self.sdk_version = version.into();
        self
    }

    /// Reports worker protocol version `version`
    /// ([`crate::worker_protocol`]): set by a language SDK that does
    /// what the version promises.
    pub fn with_protocol_version(mut self, version: u32) -> Self {
        self.protocol_version = version;
        self
    }

    /// Reports the step-id schemes `schemes` as the ones the language SDK
    /// can replay: set by an SDK that replays every one of them, since the
    /// engine binds runs to them for good.
    pub fn with_step_ids(mut self, schemes: impl IntoIterator<Item = StepIdScheme>) -> Self {
        self.supported_step_ids = schemes.into_iter().collect();
        self
    }

    /// Says the language SDK keeps up to `max_runs` runs suspended between
    /// activations, so the runs it holds are sent continuations; see
    /// [`max_live_runs`](Self::max_live_runs). Set only by an SDK that
    /// implements continuations, and that drops what it holds for a run on
    /// being sent a full activation of it.
    pub fn with_live_runs(mut self, max_runs: usize) -> Self {
        self.max_live_runs = max_runs;
        self
    }

    /// Says the language SDK holds a run between activations only when told,
    /// and drops the runs it is told to; see
    /// [`kernel_holds_live_runs`](Self::kernel_holds_live_runs). Set only by
    /// an SDK that reads `RunActivation.hold` and `release_runs`, and evicts
    /// no run on its own.
    pub fn with_kernel_held_live_runs(mut self) -> Self {
        self.kernel_holds_live_runs = true;
        self
    }

    /// Stops claiming new work while the worker is over one of `limits`;
    /// see [`pressure_limits`](Self::pressure_limits). Work in hand goes on,
    /// and claiming resumes once every signal is back under 80% of its limit.
    pub fn with_pressure_limits(mut self, limits: crate::PressureLimits) -> Self {
        self.pressure_limits = limits;
        self
    }

    /// Receives workflow activations and tasks by `transport`; see
    /// [`transport`](Self::transport). On [`Transport::Stream`](crate::Transport::Stream)
    /// the worker polls instead when the engine does not serve the stream,
    /// or the stream keeps failing, until a stream opens again.
    pub fn with_transport(mut self, transport: crate::Transport) -> Self {
        self.transport = transport;
        self
    }

    /// First tries the stream again `retry` after falling back to polling,
    /// kept between one second and five minutes; see
    /// [`stream_retry`](Self::stream_retry).
    pub fn with_stream_retry(mut self, retry: Duration) -> Self {
        self.stream_retry = retry;
        self
    }

    /// Says the language SDK runs verify activations; see
    /// [`verify_activations`](Self::verify_activations). Set only by an SDK
    /// that, for an activation in verify mode, runs no closure whose value
    /// the history does not record.
    pub fn with_verify_activations(mut self) -> Self {
        self.verify_activations = true;
        self
    }

    /// The workflow driver's configuration.
    pub(crate) fn workflow_driver(&self) -> WorkflowDriverConfig {
        WorkflowDriverConfig {
            server_url: self.connection.url.clone(),
            namespace: self.connection.namespace.clone(),
            task_queue: self.task_queue.clone(),
            max_concurrent_executions: self.max_concurrent_workflows as usize,
            identity: self.identity.clone(),
            poll_timeout: WORKFLOW_POLL_TIMEOUT,
            strict_determinism: false,
            poller_count: self.workflow_pollers.max(1),
            organization_id: self.connection.organization_id.clone(),
            api_key: self.connection.credentials_to_send(),
            tls_config: self.connection.tls.clone(),
            connect_timeout: self.connection.connect_timeout,
            version_id: self.version_id.clone(),
            protocol_version: self.protocol_version,
            supported_step_ids: self.supported_step_ids.clone(),
            verify_activations: self.verify_activations,
            candidate_activations: self.candidate_activations,
            max_message_bytes: self.connection.max_message_bytes,
            payload_seal: self.connection.payload_seal.clone(),
            ..WorkflowDriverConfig::default()
        }
    }

    /// The task driver's configuration.
    pub(crate) fn task_driver(&self) -> TaskDriverConfig {
        TaskDriverConfig {
            server_url: self.connection.url.clone(),
            namespace: self.connection.namespace.clone(),
            task_queue: self.task_queue.clone(),
            max_concurrent_executions: self.max_concurrent_tasks as usize,
            identity: self.identity.clone(),
            poll_timeout: TASK_POLL_TIMEOUT,
            enable_heartbeat: true,
            heartbeat_interval: TASK_HEARTBEAT_INTERVAL,
            poller_count: self.task_pollers.max(1),
            organization_id: self.connection.organization_id.clone(),
            api_key: self.connection.credentials_to_send(),
            tls_config: self.connection.tls.clone(),
            connect_timeout: self.connection.connect_timeout,
            version_id: self.version_id.clone(),
            auto_heartbeat: true,
            max_message_bytes: self.connection.max_message_bytes,
            payload_seal: self.connection.payload_seal.clone(),
            ..TaskDriverConfig::default()
        }
    }

    /// The actor driver's configuration, for the registration the actor
    /// service gave the worker's handlers.
    pub(crate) fn actor_driver(&self, registration_id: Option<String>) -> ActorDriverConfig {
        ActorDriverConfig {
            server_url: self.connection.url.clone(),
            namespace: self.connection.namespace.clone(),
            service_id: self.identity.clone(),
            max_concurrent_executions: self.max_concurrent_actor_operations as usize,
            identity: self.identity.clone(),
            poll_timeout: ACTOR_POLL_TIMEOUT,
            poller_count: self.actor_pollers.max(1),
            organization_id: self.connection.organization_id.clone(),
            api_key: self.connection.credentials_to_send(),
            enable_heartbeat: true,
            heartbeat_interval: self.heartbeat_interval,
            registration_id,
            tls_config: self.connection.tls.clone(),
            connect_timeout: self.connection.connect_timeout,
            max_message_bytes: self.connection.max_message_bytes,
            payload_seal: self.connection.payload_seal.clone(),
            ..ActorDriverConfig::default()
        }
    }

    /// The worker registration's configuration, advertising what the worker
    /// registered. The built-in session tasks are advertised whenever the
    /// worker runs tasks, since it handles them.
    pub(crate) fn registration(
        &self,
        registrations: &crate::worker::host::Registrations,
    ) -> WorkerRegistrationConfig {
        let runs_tasks = !registrations.task_types.is_empty();
        let task_types = registrations
            .task_types
            .iter()
            .cloned()
            .chain(
                BUILT_IN_TASK_TYPES
                    .iter()
                    .filter(|_| runs_tasks)
                    .map(|built_in| built_in.to_string()),
            )
            .collect();
        let mut metadata = HashMap::new();
        if !self.sdk_name.is_empty() {
            metadata.insert("sdk".to_string(), self.sdk_name.clone());
        }
        if !self.sdk_version.is_empty() {
            metadata.insert("sdk_version".to_string(), self.sdk_version.clone());
        }
        metadata.insert(
            "host_version".to_string(),
            env!("CARGO_PKG_VERSION").to_string(),
        );
        WorkerRegistrationConfig {
            server_url: self.connection.url.clone(),
            service_id: self.identity.clone(),
            identity: self.identity.clone(),
            task_queue: self.task_queue.clone(),
            namespace: self.connection.namespace.clone(),
            workflow_types: registrations.workflow_types.clone(),
            task_types,
            max_concurrent_workflows: self.max_concurrent_workflows,
            max_concurrent_tasks: self.max_concurrent_tasks,
            heartbeat_interval: self.heartbeat_interval,
            metadata,
            version_id: self.version_id.clone(),
            tls_config: self.connection.tls.clone(),
            connect_timeout: self.connection.connect_timeout,
            api_key: self.connection.credentials_to_send(),
            organization_id: self.connection.organization_id.clone(),
            protocol_version: self.protocol_version,
            ..WorkerRegistrationConfig::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::worker::host::Registrations;
    use crate::worker_protocol::{CANCEL_REQUEST, WORKFLOW_FAILURE_RETRYABILITY};

    /// Holding a payload seal must not cost the configuration types their
    /// unwind safety: callers may pass them across `catch_unwind`.
    #[test]
    fn the_configuration_stays_unwind_safe() {
        fn unwind_safe<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
        unwind_safe::<HostConfig>();
        unwind_safe::<crate::client::ConnectOptions>();
        unwind_safe::<crate::payload::PayloadSeal>();
    }

    /// The connection's payload seal reaches every driver that exchanges
    /// payloads with the engine; without one, none seals.
    #[test]
    fn the_payload_seal_reaches_every_driver() {
        let plain = HostConfig::new("http://engine:50051", "orders");
        assert!(plain.workflow_driver().payload_seal.is_none());
        assert!(plain.task_driver().payload_seal.is_none());
        assert!(plain.actor_driver(None).payload_seal.is_none());

        let seal = crate::payload::PayloadSeal::new(crate::payload::codec::CodecChain::new());
        let sealing = HostConfig::new(
            ConnectOptions::new("http://engine:50051").with_payload_seal(seal),
            "orders",
        );
        assert!(sealing.workflow_driver().payload_seal.is_some());
        assert!(sealing.task_driver().payload_seal.is_some());
        assert!(sealing.actor_driver(None).payload_seal.is_some());
    }

    /// The poll counts and the heartbeat interval a worker sets reach the
    /// drivers that use them; zero polls counts as one.
    #[test]
    fn poll_counts_and_heartbeat_interval_reach_the_drivers() {
        let config = HostConfig::new("http://engine:50051", "orders")
            .with_pollers(2, 6, 0)
            .with_heartbeat_interval(std::time::Duration::from_secs(3));
        assert_eq!(config.workflow_driver().poller_count, 2);
        assert_eq!(config.task_driver().poller_count, 6);
        let actor = config.actor_driver(None);
        assert_eq!(actor.poller_count, 1);
        assert_eq!(actor.heartbeat_interval, std::time::Duration::from_secs(3));
        let registration = config.registration(&Registrations::new(
            ["checkout"],
            [] as [&str; 0],
            [] as [&str; 0],
        ));
        assert_eq!(
            registration.heartbeat_interval,
            std::time::Duration::from_secs(3)
        );
    }

    #[test]
    fn every_driver_is_built_from_one_config() {
        let config = HostConfig::new("https://engine:443", "orders")
            .with_namespace("payments")
            .with_api_key("key")
            .with_organization_id("org-1")
            .with_version_id("release-7");
        let config = HostConfig {
            connection: config
                .connection
                .with_connect_timeout(std::time::Duration::from_secs(2))
                .with_max_message_bytes(1 << 20),
            ..config
        };

        let workflow = config.workflow_driver();
        let task = config.task_driver();
        let actor = config.actor_driver(Some("registration-1".into()));
        let registration = config.registration(&Registrations::new(
            ["checkout"],
            ["charge"],
            [] as [&str; 0],
        ));

        for identity in [
            &workflow.identity,
            &task.identity,
            &actor.identity,
            &registration.identity,
        ] {
            assert_eq!(identity, &config.identity);
        }
        assert_eq!(registration.service_id, config.identity);
        assert_eq!(actor.service_id, config.identity);
        for api_key in [
            &workflow.api_key,
            &task.api_key,
            &actor.api_key,
            &registration.api_key,
        ] {
            assert_eq!(
                api_key.as_ref().and_then(|key| key.sent_now()).as_deref(),
                Some("Bearer key")
            );
        }
        for org in [
            &workflow.organization_id,
            &task.organization_id,
            &actor.organization_id,
            &registration.organization_id,
        ] {
            assert_eq!(org.as_deref(), Some("org-1"));
        }
        for connect_timeout in [
            workflow.connect_timeout,
            task.connect_timeout,
            actor.connect_timeout,
            registration.connect_timeout,
        ] {
            assert_eq!(connect_timeout, std::time::Duration::from_secs(2));
        }
        for max_message_bytes in [
            workflow.max_message_bytes,
            task.max_message_bytes,
            actor.max_message_bytes,
        ] {
            assert_eq!(max_message_bytes, 1 << 20);
        }
        assert_eq!(workflow.version_id.as_deref(), Some("release-7"));
        assert_eq!(task.version_id.as_deref(), Some("release-7"));
        assert_eq!(registration.version_id.as_deref(), Some("release-7"));

        assert_eq!(workflow.poll_timeout, WORKFLOW_POLL_TIMEOUT);
        assert!(!workflow.strict_determinism);
        assert_eq!(
            workflow.protocol_version,
            crate::worker_protocol::CANCEL_REQUEST
        );
        assert_eq!(task.poll_timeout, TASK_POLL_TIMEOUT);
        assert!(task.auto_heartbeat);
        assert_eq!(task.heartbeat_interval, TASK_HEARTBEAT_INTERVAL);
        assert_eq!(actor.poll_timeout, ACTOR_POLL_TIMEOUT);
        assert_eq!(actor.registration_id.as_deref(), Some("registration-1"));
    }

    /// The worker protocol version is the language SDK's to raise, and every
    /// report of it says the same: registration and the workflow driver alike.
    #[test]
    fn the_protocol_version_is_the_sdks_to_raise() {
        let registrations = Registrations::default();
        let config = HostConfig::new("http://engine", "q");
        assert_eq!(config.workflow_driver().protocol_version, CANCEL_REQUEST);
        assert_eq!(
            config.registration(&registrations).protocol_version,
            CANCEL_REQUEST
        );
        let config = config.with_protocol_version(WORKFLOW_FAILURE_RETRYABILITY);
        assert_eq!(
            config.workflow_driver().protocol_version,
            WORKFLOW_FAILURE_RETRYABILITY
        );
        assert_eq!(
            config.registration(&registrations).protocol_version,
            WORKFLOW_FAILURE_RETRYABILITY
        );
    }

    /// An identity is generated once; a blank one or a blank release is not a
    /// value.
    #[test]
    fn identity_is_stable_and_blanks_are_unset() {
        let config = HostConfig::new("http://engine", "q");
        assert_eq!(
            config.workflow_driver().identity,
            config.task_driver().identity
        );
        let kept = config.identity.clone();
        let config = config.with_identity("  ").with_version_id(" ");
        assert_eq!(config.identity, kept);
        assert_eq!(config.version_id, None);
    }
}
