//! Which runs a workflow poll may take.
//!
//! While every place a worker has for live runs is taken, a run it does not
//! hold would be replayed from its whole journal on every step. The kernel
//! then narrows the driver's polls to the runs it holds
//! (`PollWorkflowExecutionRequest.only_held_runs`), and the others wait in
//! the engine's queue until a place's turn ends. The narrowing lasts only
//! until then: a poll made after it takes any run again, so the one that has
//! waited longest gets the place.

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
    until: Instant,
}

impl PollScope {
    /// Polls take only `runs` until `until`, then any run.
    pub(crate) fn hold_only(&self, runs: Vec<String>, until: Instant) {
        *self.lock() = Some(HeldOnly { runs, until });
    }

    /// Polls take any run.
    pub(crate) fn open(&self) {
        *self.lock() = None;
    }

    /// The runs a poll made now is restricted to, and how long it may wait
    /// before the restriction ends; `None` when it takes any run.
    pub(crate) fn now(&self) -> Option<(Vec<String>, Duration)> {
        let scope = self.lock();
        let held = scope.as_ref()?;
        let left = held.until.checked_duration_since(Instant::now())?;
        (!left.is_zero()).then(|| (held.runs.clone(), left))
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
            Instant::now() + Duration::from_secs(5),
        );
        let (runs, left) = scope.now().expect("restricted");
        assert_eq!(runs, ["run-a"]);
        assert!(left <= Duration::from_secs(5) && left > Duration::from_secs(4));

        scope.hold_only(vec!["run-a".into()], Instant::now());
        assert!(scope.now().is_none(), "over once its end has passed");

        scope.hold_only(vec![], Instant::now() + Duration::from_secs(5));
        scope.open();
        assert!(scope.now().is_none());
    }
}
