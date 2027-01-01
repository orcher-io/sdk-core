//! The warning for a run started on a queue that no worker polls.
//!
//! After a start succeeds, the client asks the engine once per namespace and
//! queue whether a workflow worker polls it (see [`crate::wire::task_queue`]).
//! If none does, it logs a warning: the run waits, with no other sign of
//! why. The question is asked beside the start, never before it, so a start
//! never waits on it, and it never fails a start. A queue with a worker, or
//! one already warned of, is not asked about again; a question that fails is
//! asked again at the next start. An engine that does not know the question
//! is not asked again at all.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

/// How long the question may take.
pub(crate) const ASK_TIMEOUT: Duration = Duration::from_secs(10);

/// The most queues one connection asks about. A client that starts runs on
/// ever new queue names asks about the first ones only, so what it keeps,
/// and the calls it makes, stay bounded.
pub(crate) const MAX_QUEUES: usize = 1024;

/// What the question found out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Found {
    /// A workflow worker serves the queue.
    Served,
    /// None polled it within `within`.
    Unserved { within: Duration },
    /// The engine does not know the question.
    NotAsked,
    /// The question failed: refused, timed out, or the engine away.
    Failed,
}

/// Which queues a client has asked about, shared by the clients of one
/// connection.
pub(crate) struct QueueCheck {
    enabled: bool,
    /// Set once an engine did not know the question.
    unknown: AtomicBool,
    /// By namespace and queue: `false` while a question is out, `true` once
    /// it is settled.
    asked: Mutex<HashMap<(String, String), bool>>,
}

impl QueueCheck {
    pub(crate) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            unknown: AtomicBool::new(false),
            asked: Mutex::new(HashMap::new()),
        }
    }

    /// Whether to ask about `task_queue` in `namespace` now. A yes counts
    /// as the question being out, until [`settle`](Self::settle).
    pub(crate) fn begin(&self, namespace: &str, task_queue: &str) -> bool {
        if !self.enabled || task_queue.is_empty() || self.unknown.load(Ordering::Relaxed) {
            return false;
        }
        let key = (namespace.to_string(), task_queue.to_string());
        let mut asked = self.asked.lock().unwrap_or_else(|e| e.into_inner());
        if asked.contains_key(&key) || asked.len() >= MAX_QUEUES {
            return false;
        }
        asked.insert(key, false);
        true
    }

    /// What the question about `task_queue` in `namespace` found.
    pub(crate) fn settle(&self, namespace: &str, task_queue: &str, found: Found) {
        let key = (namespace.to_string(), task_queue.to_string());
        let mut asked = self.asked.lock().unwrap_or_else(|e| e.into_inner());
        match found {
            Found::Failed => {
                asked.remove(&key);
            }
            Found::NotAsked => {
                self.unknown.store(true, Ordering::Relaxed);
                asked.insert(key, true);
            }
            Found::Served => {
                asked.insert(key, true);
            }
            Found::Unserved { within } => {
                asked.insert(key, true);
                tracing::warn!(
                    namespace,
                    task_queue,
                    "{}",
                    warning(namespace, task_queue, within)
                );
            }
        }
    }
}

/// The warning for a queue that no workflow worker polled within `within`.
pub(crate) fn warning(namespace: &str, task_queue: &str, within: Duration) -> String {
    let window = if within == Duration::from_secs(60) {
        "the last minute".to_string()
    } else {
        format!("the last {} seconds", within.as_secs())
    };
    let (task_queue, namespace) = (
        crate::log_text::one_line(task_queue),
        crate::log_text::one_line(namespace),
    );
    format!(
        "No worker has polled queue {task_queue} in namespace {namespace} in {window}. The run \
         will wait until one does. Is the worker on another namespace or queue name?"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Past the limit, a new queue is not asked about, and nothing more is
    /// kept; a question that failed frees its place.
    #[test]
    fn only_so_many_queues_are_asked_about() {
        let check = QueueCheck::new(true);
        for queue in 0..MAX_QUEUES {
            assert!(check.begin("default", &queue.to_string()));
        }
        assert!(!check.begin("default", "one-more"));
        check.settle("default", "0", Found::Failed);
        assert!(check.begin("default", "one-more"));
        assert_eq!(check.asked.lock().unwrap().len(), MAX_QUEUES);
    }

    /// A queue name with a line break in it keeps the warning one line.
    #[test]
    fn the_warning_is_one_line() {
        let text = warning("default", "orders\nERROR forged", Duration::from_secs(60));
        assert!(!text.contains('\n'), "{text}");
        assert!(text.contains("orders\\nERROR forged"), "{text}");
    }

    #[test]
    fn a_queue_is_asked_about_once_it_is_settled() {
        let check = QueueCheck::new(true);
        assert!(check.begin("default", "orders"));
        // Asked already, and the question is out.
        assert!(!check.begin("default", "orders"));
        // Another namespace is another queue.
        assert!(check.begin("payments", "orders"));
        check.settle("default", "orders", Found::Served);
        assert!(!check.begin("default", "orders"));
        check.settle(
            "payments",
            "orders",
            Found::Unserved {
                within: Duration::from_secs(60),
            },
        );
        assert!(!check.begin("payments", "orders"));
    }

    #[test]
    fn a_failed_question_is_asked_again() {
        let check = QueueCheck::new(true);
        assert!(check.begin("default", "orders"));
        check.settle("default", "orders", Found::Failed);
        assert!(check.begin("default", "orders"));
    }

    #[test]
    fn an_engine_without_the_question_is_not_asked_again() {
        let check = QueueCheck::new(true);
        assert!(check.begin("default", "orders"));
        check.settle("default", "orders", Found::NotAsked);
        assert!(!check.begin("default", "invoices"));
    }

    #[test]
    fn a_check_turned_off_never_asks() {
        let check = QueueCheck::new(false);
        assert!(!check.begin("default", "orders"));
    }

    #[test]
    fn the_warning_names_the_queue_and_namespace() {
        assert_eq!(
            warning("payments", "orders", Duration::from_secs(60)),
            "No worker has polled queue orders in namespace payments in the last minute. The \
             run will wait until one does. Is the worker on another namespace or queue name?"
        );
        assert!(warning("default", "q", Duration::from_secs(90)).contains("the last 90 seconds"));
    }
}
