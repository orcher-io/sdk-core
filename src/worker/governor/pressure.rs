//! The pressure gate: whether the worker claims new work, by how loaded it
//! is.
//!
//! Three signals feed it: the process's own CPU and memory, which core
//! samples, and the language runtime's own signal, which the language SDK
//! reports through the host ([`LanguagePressure`]: how late its event loop
//! runs, and how much work is queued in it). Each has a limit in
//! [`PressureLimits`], and none is set by default.
//!
//! While any signal is over its limit the gate is closed: the drivers'
//! pollers take no credit, so the worker claims no new work. Work in hand
//! goes on, and so do its results and heartbeats: the gate holds back only
//! what would add to the load. It opens again once every signal is back
//! under [`RESUME_AT`] of its limit, so a load that hovers at a limit does not
//! open and close the gate on every reading.
//!
//! Pressure is advisory: it decides only whether to claim more, never how a
//! run or a task goes (`docs/kernel-protocol-v1.md` §10).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// Once closed, the gate opens again when every signal is under this share
/// of its limit.
pub(crate) const RESUME_AT: f64 = 0.8;

/// How often core samples the process's CPU and memory, and looks again at
/// the language's report.
pub(crate) const SAMPLE_EVERY: Duration = Duration::from_secs(1);

/// A language report older than this no longer counts: an SDK that stopped
/// reporting does not hold the gate shut.
pub(crate) const LANGUAGE_REPORT_LASTS: Duration = Duration::from_secs(10);

/// The limits over which the worker stops claiming new work
/// ([`HostConfig::with_pressure_limits`](crate::HostConfig::with_pressure_limits)).
///
/// None is set by default, and a limit not set is never over.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
#[non_exhaustive]
pub struct PressureLimits {
    /// How late the language runtime's event loop may run
    /// ([`LanguagePressure::loop_delay`]).
    pub max_loop_delay: Option<Duration>,
    /// How much work may be queued in the language runtime
    /// ([`LanguagePressure::queue_depth`]).
    pub max_queue_depth: Option<u32>,
    /// How much memory the process may hold, in bytes (its resident set).
    pub max_memory_bytes: Option<u64>,
    /// How much of the machine's CPU the process may use, from 0 to 1: 0.5
    /// is half of the CPUs this process may run on.
    pub max_cpu: Option<f64>,
}

impl PressureLimits {
    /// No limit at all: the gate never closes.
    pub fn new() -> Self {
        Self::default()
    }

    /// Stops claiming work while the language's event loop runs later than
    /// `delay`.
    pub fn with_max_loop_delay(mut self, delay: Duration) -> Self {
        self.max_loop_delay = Some(delay);
        self
    }

    /// Stops claiming work while more than `depth` items are queued in the
    /// language runtime.
    pub fn with_max_queue_depth(mut self, depth: u32) -> Self {
        self.max_queue_depth = Some(depth);
        self
    }

    /// Stops claiming work while the process holds more than `bytes` of
    /// memory.
    pub fn with_max_memory_bytes(mut self, bytes: u64) -> Self {
        self.max_memory_bytes = Some(bytes);
        self
    }

    /// Stops claiming work while the process uses more than `share` (0 to 1)
    /// of the machine's CPU.
    pub fn with_max_cpu(mut self, share: f64) -> Self {
        self.max_cpu = Some(share);
        self
    }

    /// Whether any limit is set.
    pub fn any(&self) -> bool {
        self.max_loop_delay.is_some()
            || self.max_queue_depth.is_some()
            || self.max_memory_bytes.is_some()
            || self.max_cpu.is_some()
    }

    /// Whether the process's own CPU or memory is limited, so it has to be
    /// sampled.
    fn samples_process(&self) -> bool {
        self.max_memory_bytes.is_some() || self.max_cpu.is_some()
    }
}

/// How loaded the language runtime is, as its SDK measures it
/// ([`Host::report_pressure`](crate::Host::report_pressure)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct LanguagePressure {
    /// How late the runtime's event loop runs a callback due now.
    pub loop_delay: Duration,
    /// How many items are queued in the runtime, waiting to run.
    pub queue_depth: u32,
}

impl LanguagePressure {
    /// A report of `loop_delay` and `queue_depth`.
    pub fn new(loop_delay: Duration, queue_depth: u32) -> Self {
        Self {
            loop_delay,
            queue_depth,
        }
    }
}

/// The latest reading of each signal.
#[derive(Debug, Clone, Copy, Default)]
struct Readings {
    language: Option<(LanguagePressure, Instant)>,
    memory_bytes: Option<u64>,
    cpu: Option<f64>,
}

/// Whether `readings` hold the gate shut. `closed` is whether it is shut
/// now: then a signal counts as over from [`RESUME_AT`] of its limit.
fn over(limits: &PressureLimits, readings: &Readings, closed: bool, now: Instant) -> bool {
    let share = if closed { RESUME_AT } else { 1.0 };
    let over = |reading: f64, limit: f64| reading > limit * share;
    let language = readings
        .language
        .filter(|(_, at)| now.saturating_duration_since(*at) <= LANGUAGE_REPORT_LASTS)
        .map(|(report, _)| report);
    let loop_delay = match (language, limits.max_loop_delay) {
        (Some(report), Some(limit)) => over(report.loop_delay.as_secs_f64(), limit.as_secs_f64()),
        _ => false,
    };
    let queue_depth = match (language, limits.max_queue_depth) {
        (Some(report), Some(limit)) => over(f64::from(report.queue_depth), f64::from(limit)),
        _ => false,
    };
    let memory = match (readings.memory_bytes, limits.max_memory_bytes) {
        (Some(bytes), Some(limit)) => over(bytes as f64, limit as f64),
        _ => false,
    };
    let cpu = match (readings.cpu, limits.max_cpu) {
        (Some(cpu), Some(limit)) => over(cpu, limit),
        _ => false,
    };
    loop_delay || queue_depth || memory || cpu
}

/// Whether the worker claims new work, by how loaded it is. See the module
/// docs.
///
/// Cloning shares the gate.
#[derive(Debug, Clone)]
pub(crate) struct PressureGate {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    limits: PressureLimits,
    readings: Mutex<Readings>,
    /// `true` while the worker may claim work.
    open: watch::Sender<bool>,
}

impl PressureGate {
    /// A gate under `limits`, open until a reading is over one.
    pub(crate) fn new(limits: PressureLimits) -> Self {
        Self {
            inner: Arc::new(Inner {
                limits,
                readings: Mutex::default(),
                open: watch::Sender::new(true),
            }),
        }
    }

    /// The language SDK's latest report.
    pub(crate) fn report_language(&self, pressure: LanguagePressure) {
        self.readings().language = Some((pressure, Instant::now()));
        self.look_again();
    }

    /// The process's latest CPU share and memory, as sampled.
    fn record_process(&self, cpu: Option<f64>, memory_bytes: Option<u64>) {
        {
            let mut readings = self.readings();
            readings.cpu = cpu;
            readings.memory_bytes = memory_bytes;
        }
        self.look_again();
    }

    /// Close or open the gate by the latest readings.
    fn look_again(&self) {
        let readings = *self.readings();
        let now = Instant::now();
        self.inner.open.send_if_modified(|open| {
            let shut = over(&self.inner.limits, &readings, !*open, now);
            let changed = *open == shut;
            if changed {
                if shut {
                    tracing::info!(
                        ?readings.language,
                        readings.memory_bytes,
                        readings.cpu,
                        "The worker is under pressure: it claims no new work until it eases"
                    );
                } else {
                    tracing::info!("The pressure on the worker eased: it claims work again");
                }
                *open = !shut;
            }
            changed
        });
    }

    /// Whether the worker may claim work now.
    pub(crate) fn is_open(&self) -> bool {
        *self.inner.open.borrow()
    }

    /// Wait until the worker may claim work.
    ///
    /// Cancel safe.
    pub(crate) async fn opened(&self) {
        let mut open = self.inner.open.subscribe();
        // The sender lives as long as the gate, which this borrows.
        let _ = open.wait_for(|open| *open).await;
    }

    /// Samples the process every [`SAMPLE_EVERY`], and looks again at the
    /// language's report, which lapses after [`LANGUAGE_REPORT_LASTS`]; `None`
    /// when no limit is set, as then the gate never closes. The task holds
    /// only a weak reference: it ends once the gate is dropped.
    pub(crate) fn watch(&self) -> Option<JoinHandle<()>> {
        if !self.inner.limits.any() {
            return None;
        }
        let gate = Arc::downgrade(&self.inner);
        let samples_process = self.inner.limits.samples_process();
        Some(tokio::spawn(async move {
            let mut process = samples_process.then(ProcessSampler::new);
            let mut every = tokio::time::interval(SAMPLE_EVERY);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                let Some(inner) = gate.upgrade() else {
                    return;
                };
                let gate = PressureGate { inner };
                match process.as_mut().map(ProcessSampler::sample) {
                    Some((cpu, memory)) => gate.record_process(cpu, memory),
                    None => gate.look_again(),
                }
            }
        }))
    }

    fn readings(&self) -> std::sync::MutexGuard<'_, Readings> {
        self.inner
            .readings
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The process's own CPU share and memory.
struct ProcessSampler {
    /// `None` where the platform's process table cannot be read.
    system: Option<sysinfo::System>,
    pid: Option<sysinfo::Pid>,
    /// The CPUs this process may run on: its CPU share is of these.
    cpus: f64,
}

impl ProcessSampler {
    fn new() -> Self {
        let cpus = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1) as f64;
        Self {
            system: sysinfo::System::new().ok(),
            pid: sysinfo::get_current_pid().ok(),
            cpus,
        }
    }

    /// The process's CPU share since the last sample (none on the first),
    /// and its resident memory in bytes; `None` for what the platform does
    /// not tell.
    fn sample(&mut self) -> (Option<f64>, Option<u64>) {
        let (Some(system), Some(pid)) = (self.system.as_mut(), self.pid) else {
            return (None, None);
        };
        system.refresh_processes_specifics(
            sysinfo::ProcessesToUpdate::Some(&[pid]),
            false,
            sysinfo::ProcessRefreshKind::nothing()
                .with_cpu()
                .with_memory(),
        );
        let Some(process) = system.process(pid) else {
            return (None, None);
        };
        // sysinfo gives the share of one CPU, so a busy process on four CPUs
        // reads up to 400.
        let cpu = f64::from(process.cpu_usage()) / 100.0 / self.cpus;
        (Some(cpu), Some(process.memory()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn language(loop_delay_ms: u64, queue_depth: u32) -> Readings {
        Readings {
            language: Some((
                LanguagePressure::new(Duration::from_millis(loop_delay_ms), queue_depth),
                Instant::now(),
            )),
            ..Readings::default()
        }
    }

    #[test]
    fn no_limit_is_ever_over() {
        let readings = Readings {
            cpu: Some(4.0),
            memory_bytes: Some(u64::MAX),
            ..language(60_000, u32::MAX)
        };
        assert!(!over(
            &PressureLimits::new(),
            &readings,
            false,
            Instant::now()
        ));
    }

    #[test]
    fn each_signal_over_its_limit_closes_the_gate() {
        let now = Instant::now();
        let limits = PressureLimits::new()
            .with_max_loop_delay(Duration::from_millis(100))
            .with_max_queue_depth(50)
            .with_max_memory_bytes(1_000)
            .with_max_cpu(0.5);
        assert!(
            !over(&limits, &language(100, 50), false, now),
            "at the limit"
        );
        assert!(over(&limits, &language(101, 0), false, now));
        assert!(over(&limits, &language(0, 51), false, now));
        let memory = Readings {
            memory_bytes: Some(1_001),
            ..Readings::default()
        };
        assert!(over(&limits, &memory, false, now));
        let cpu = Readings {
            cpu: Some(0.6),
            ..Readings::default()
        };
        assert!(over(&limits, &cpu, false, now));
    }

    #[test]
    fn a_closed_gate_opens_only_well_under_the_limit() {
        let now = Instant::now();
        let limits = PressureLimits::new().with_max_loop_delay(Duration::from_millis(100));
        // Just under the limit: it would not close, but once closed it stays.
        assert!(!over(&limits, &language(90, 0), false, now));
        assert!(over(&limits, &language(90, 0), true, now));
        assert!(!over(&limits, &language(79, 0), true, now));
    }

    #[test]
    fn a_stale_language_report_does_not_count() {
        let limits = PressureLimits::new().with_max_loop_delay(Duration::from_millis(100));
        let readings = language(500, 0);
        let later = Instant::now() + LANGUAGE_REPORT_LASTS + Duration::from_secs(1);
        assert!(!over(&limits, &readings, false, later));
    }

    #[tokio::test]
    async fn the_gate_closes_on_a_report_and_opens_when_it_eases() {
        let gate = PressureGate::new(PressureLimits::new().with_max_queue_depth(10));
        assert!(gate.is_open());
        gate.report_language(LanguagePressure::new(Duration::ZERO, 11));
        assert!(!gate.is_open());

        let waiting = tokio::spawn({
            let gate = gate.clone();
            async move { gate.opened().await }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        // Still above the share it reopens at.
        gate.report_language(LanguagePressure::new(Duration::ZERO, 9));
        assert!(!gate.is_open());
        gate.report_language(LanguagePressure::new(Duration::ZERO, 2));
        assert!(gate.is_open());
        waiting.await.unwrap();
    }

    #[tokio::test]
    async fn a_gate_with_no_limit_is_not_watched() {
        assert!(PressureGate::new(PressureLimits::new()).watch().is_none());
    }

    #[tokio::test]
    async fn the_process_is_sampled() {
        let mut sampler = ProcessSampler::new();
        let (_, memory) = sampler.sample();
        assert!(memory.is_some_and(|bytes| bytes > 0), "{memory:?}");
    }
}
