//! Which runs a workflow poll may take.
//!
//! While every place a worker has for live runs is taken, a run it does not
//! hold would be replayed from its whole journal on every step. The kernel
//! then narrows the driver's polls to the runs it holds
//! (`PollWorkflowExecutionRequest.only_held_runs`), and the others wait in
//! the engine's queue until a place's turn ends. The narrowing lasts only
//! until then: a poll made after it takes any run again, so the one that has
//! waited longest gets the place. Runs whose journal is short enough to
//! replay for about what a held run's step costs are let through all along,
//! so free slots stay busy and a new run starts at once.

use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Set by the workflow host, read by the driver's pollers before each poll.
#[derive(Debug, Default)]
pub(crate) struct PollScope {
    held_only: Mutex<Option<HeldOnly>>,
}

#[derive(Debug)]
struct HeldOnly {
    runs: Vec<String>,
    up_to: u32,
    until: Instant,
}

/// What a poll made now is restricted to.
#[derive(Debug, PartialEq)]
pub(crate) struct Restriction {
    /// The runs held.
    pub(crate) runs: Vec<String>,
    /// The most journal entries a run not held may have to be taken; 0:
    /// none is.
    pub(crate) up_to: u32,
    /// How long the restriction lasts.
    pub(crate) left: Duration,
}

impl PollScope {
    /// Polls take only `runs`, and runs whose journal has at most `up_to`
    /// entries, until `until`; then any run.
    pub(crate) fn hold_only(&self, runs: Vec<String>, up_to: u32, until: Instant) {
        *self.lock() = Some(HeldOnly { runs, up_to, until });
    }

    /// Polls take any run.
    pub(crate) fn open(&self) {
        *self.lock() = None;
    }

    /// What a poll made now is restricted to; `None` when it takes any
    /// run.
    pub(crate) fn now(&self) -> Option<Restriction> {
        let scope = self.lock();
        let held = scope.as_ref()?;
        let left = held.until.checked_duration_since(Instant::now())?;
        (!left.is_zero()).then(|| Restriction {
            runs: held.runs.clone(),
            up_to: held.up_to,
            left,
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<HeldOnly>> {
        self.held_only.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_restriction_lasts_until_its_end() {
        let scope = PollScope::default();
        assert!(scope.now().is_none(), "open by default");

        scope.hold_only(
            vec!["run-a".into()],
            40,
            Instant::now() + Duration::from_secs(5),
        );
        let now = scope.now().expect("restricted");
        assert_eq!(now.runs, ["run-a"]);
        assert_eq!(now.up_to, 40);
        assert!(now.left <= Duration::from_secs(5) && now.left > Duration::from_secs(4));

        scope.hold_only(vec!["run-a".into()], 0, Instant::now());
        assert!(scope.now().is_none(), "over once its end has passed");

        scope.hold_only(vec![], 0, Instant::now() + Duration::from_secs(5));
        scope.open();
        assert!(scope.now().is_none());
    }
}
