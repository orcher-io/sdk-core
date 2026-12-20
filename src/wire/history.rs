//! The journals of the runs this worker process has activated, kept between
//! activations so the engine can send only a run's new entries.
//!
//! A poll says the process keeps them (`history_cached`). The engine then may
//! send an activation carrying only the entries after the last one it sent
//! this process for that run (`history_after_entry_id`), and they are joined
//! here to the entries held, so the SDK still receives the run's whole
//! journal and replays it as before. One process, one store: the engine
//! tracks what it sent per worker process, and every poller of the process
//! may be handed any run.
//!
//! The store and the activations of a run share one journal
//! (`Arc<Vec<JournalEntry>>`): a run's next activation extends it in place,
//! once the last one has let go of it, so an activation costs what it adds,
//! not the length of the run's history.
//!
//! The journal of a run whose code the language SDK holds between
//! activations ("live runs") is held too, whatever the budget: dropping it
//! would cost the run its whole history and a replay on its next activation
//! while its state is in memory anyway. The SDK holds a bounded number of
//! runs, so these journals are bounded with them.
//!
//! Holding nothing is never wrong, only slower. A run evicted, or never seen
//! by this process, cannot be joined; its activation is handed back with
//! `history_missing`, and the engine sends the whole journal next time.

use std::collections::HashSet;
use std::sync::{Arc, OnceLock};

use lru::LruCache;
use orcher_proto::orcher::v1::{JournalEntry, PollWorkflowExecutionResponse};
use parking_lot::Mutex;
use prost::Message;

/// The process's store; see [`RunHistories::of_process`].
static PROCESS: OnceLock<RunHistories> = OnceLock::new();

/// What the store may hold, in encoded bytes, when nothing else is said.
pub const DEFAULT_HISTORY_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// The activation carried only a run's new entries, and the store does not
/// hold the ones before them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Missing;

struct Held {
    entries: Arc<Vec<JournalEntry>>,
    bytes: usize,
}

/// An activation's whole journal, as the store makes it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Joined {
    /// The run's whole journal, shared with the store.
    pub(crate) journal: Arc<Vec<JournalEntry>>,
    /// Whether the activation's entries were joined to entries held.
    pub(crate) extended: bool,
}

impl Joined {
    /// The journal `response` carries, whole, taken from it.
    pub(crate) fn whole(response: &mut PollWorkflowExecutionResponse) -> Self {
        Self {
            journal: Arc::new(std::mem::take(&mut response.journal)),
            extended: false,
        }
    }
}

/// The journals of the runs this process has activated, least recently used
/// first out once over budget.
pub(crate) struct RunHistories {
    inner: Mutex<Store>,
}

struct Store {
    runs: LruCache<String, Held>,
    budget: usize,
    used: usize,
    /// The runs whose code the language SDK holds: their journals are not
    /// dropped to make room.
    live: HashSet<String>,
}

impl RunHistories {
    pub(crate) fn new(budget: usize) -> Self {
        RunHistories {
            inner: Mutex::new(Store {
                runs: LruCache::unbounded(),
                budget,
                used: 0,
                live: HashSet::new(),
            }),
        }
    }

    /// The process's store. The first poller to ask sets its budget; a
    /// budget of 0 keeps nothing, and its pollers do not say they keep
    /// journals.
    pub(crate) fn of_process(budget: usize) -> &'static RunHistories {
        PROCESS.get_or_init(|| RunHistories::new(budget))
    }

    /// The process's store, if a poller has made one.
    pub(crate) fn of_process_if_any() -> Option<&'static RunHistories> {
        PROCESS.get()
    }

    /// Whether this store keeps anything.
    pub(crate) fn keeps(&self) -> bool {
        self.inner.lock().budget > 0
    }

    /// The run's whole journal for `response`, taken from it, and kept.
    ///
    /// A whole journal is kept as it came. Only the entries after N are
    /// joined to entries 1 to N held for the run: exactly those, numbered
    /// from 1, and the new ones following on. Anything else is `Missing`,
    /// and the run's entries are dropped.
    ///
    /// The journal joined is the one held, extended in place: copied only
    /// while an earlier activation of the run still holds it too.
    pub(crate) fn join(
        &self,
        response: &mut PollWorkflowExecutionResponse,
    ) -> Result<Joined, Missing> {
        let run = response.execution_id.clone();
        let after = response.history_after_entry_id;
        let mut store = self.inner.lock();
        if after > 0 {
            let held = store.take(&run).ok_or(Missing)?;
            if held.entries.len() as i64 != after || !follows(&response.journal, after) {
                return Err(Missing);
            }
            // Held entries are numbered from 1, and the new ones follow on:
            // only the new ones are measured.
            let added: usize = response.journal.iter().map(Message::encoded_len).sum();
            let mut whole = held.entries;
            Arc::make_mut(&mut whole).extend(std::mem::take(&mut response.journal));
            response.history_after_entry_id = 0;
            store.keep_measured(run, whole.clone(), held.bytes + added);
            return Ok(Joined {
                journal: whole,
                extended: true,
            });
        }
        store.take(&run);
        let joined = Joined::whole(response);
        if numbered_from_one(&joined.journal) {
            store.keep(run, joined.journal.clone());
        }
        Ok(joined)
    }

    /// Drop what is held for `run`, which will not be activated again.
    pub(crate) fn forget(&self, run: &str) {
        let mut store = self.inner.lock();
        store.take(run);
        store.live.remove(run);
    }

    /// The language SDK holds `run`'s code between activations: its journal
    /// is kept, not dropped to make room, until [`let_go`](Self::let_go).
    pub(crate) fn hold(&self, run: &str) {
        let mut store = self.inner.lock();
        if store.budget > 0 && !store.live.contains(run) {
            store.live.insert(run.to_string());
        }
    }

    /// The language SDK no longer holds `run`'s code: its journal may be
    /// dropped to make room again.
    pub(crate) fn let_go(&self, run: &str) {
        self.inner.lock().live.remove(run);
    }
}

impl Store {
    fn take(&mut self, run: &str) -> Option<Held> {
        let held = self.runs.pop(run)?;
        self.used -= held.bytes;
        Some(held)
    }

    fn keep(&mut self, run: String, entries: Arc<Vec<JournalEntry>>) {
        let bytes: usize = entries.iter().map(Message::encoded_len).sum();
        self.keep_measured(run, entries, bytes);
    }

    /// [`Self::keep`], of `entries` that encode to `bytes`.
    ///
    /// Room is made by dropping the least recently used journals of runs the
    /// SDK does not hold. A held run's journal is kept even past the budget.
    fn keep_measured(&mut self, run: String, entries: Arc<Vec<JournalEntry>>, bytes: usize) {
        let live = self.live.contains(&run);
        if bytes > self.budget && !live {
            return;
        }
        while self.used + bytes > self.budget {
            // Least recently used first, passing over held runs.
            let Some(oldest) = self
                .runs
                .iter()
                .rev()
                .map(|(run, _)| run)
                .find(|run| !self.live.contains(*run))
                .cloned()
            else {
                break;
            };
            self.take(&oldest);
        }
        if self.used + bytes > self.budget && !live {
            return;
        }
        self.used += bytes;
        self.runs.put(run, Held { entries, bytes });
    }
}

/// Whether `entries` are numbered 1, 2, 3 … in order.
fn numbered_from_one(entries: &[JournalEntry]) -> bool {
    entries
        .iter()
        .enumerate()
        .all(|(i, entry)| entry.entry_id == i as i64 + 1)
}

/// Whether `entries` are numbered on from entry `after`.
fn follows(entries: &[JournalEntry], after: i64) -> bool {
    entries
        .iter()
        .enumerate()
        .all(|(i, entry)| entry.entry_id == after + i as i64 + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries(ids: std::ops::RangeInclusive<i64>) -> Vec<JournalEntry> {
        ids.map(|entry_id| JournalEntry {
            entry_id,
            ..Default::default()
        })
        .collect()
    }

    fn activation(
        run: &str,
        after: i64,
        journal: Vec<JournalEntry>,
    ) -> PollWorkflowExecutionResponse {
        PollWorkflowExecutionResponse {
            execution_id: run.to_string(),
            history_after_entry_id: after,
            journal,
            ..Default::default()
        }
    }

    fn ids(joined: &Joined) -> Vec<i64> {
        joined.journal.iter().map(|e| e.entry_id).collect()
    }

    /// New entries are joined to those held, and the whole journal kept for
    /// the next activation.
    #[test]
    fn new_entries_join_those_held() {
        let store = RunHistories::new(DEFAULT_HISTORY_CACHE_BYTES);
        let first = store
            .join(&mut activation("run", 0, entries(1..=3)))
            .unwrap();
        assert_eq!(ids(&first), vec![1, 2, 3]);
        assert!(!first.extended);

        let mut second = activation("run", 3, entries(4..=5));
        let joined = store.join(&mut second).unwrap();
        assert_eq!(ids(&joined), vec![1, 2, 3, 4, 5]);
        assert!(joined.extended);
        assert_eq!(second.history_after_entry_id, 0);
        assert!(second.journal.is_empty(), "taken from the response");

        let third = store
            .join(&mut activation("run", 5, entries(6..=6)))
            .unwrap();
        assert_eq!(ids(&third), (1..=6).collect::<Vec<_>>());
    }

    /// The journal joined is the one held, extended in place once the last
    /// activation has let go of it, and copied only while it has not.
    #[test]
    fn a_journal_is_extended_in_place_not_copied() {
        let store = RunHistories::new(DEFAULT_HISTORY_CACHE_BYTES);
        let first = store
            .join(&mut activation("run", 0, entries(1..=3)))
            .unwrap();
        let held_at = Arc::as_ptr(&first.journal);
        drop(first);
        let second = store
            .join(&mut activation("run", 3, entries(4..=4)))
            .unwrap();
        assert_eq!(ids(&second), vec![1, 2, 3, 4]);
        assert_eq!(Arc::as_ptr(&second.journal), held_at, "extended in place");
        assert_eq!(
            Arc::strong_count(&second.journal),
            2,
            "and shared with the store"
        );

        // Still held by the activation: the store copies it, and the
        // activation's journal stays as it was.
        let third = store
            .join(&mut activation("run", 4, entries(5..=5)))
            .unwrap();
        assert_eq!(ids(&second), vec![1, 2, 3, 4]);
        assert_eq!(ids(&third), vec![1, 2, 3, 4, 5]);
        assert_ne!(Arc::as_ptr(&third.journal), Arc::as_ptr(&second.journal));
    }

    /// A run never seen, or held up to another entry, is missing, and what
    /// was held for it is dropped.
    #[test]
    fn what_cannot_be_joined_is_missing() {
        let store = RunHistories::new(DEFAULT_HISTORY_CACHE_BYTES);
        assert_eq!(
            store.join(&mut activation("unseen", 3, entries(4..=4))),
            Err(Missing)
        );

        store
            .join(&mut activation("run", 0, entries(1..=3)))
            .unwrap();
        assert_eq!(
            store.join(&mut activation("run", 4, entries(5..=5))),
            Err(Missing)
        );
        // Dropped: even the right position is missing now.
        assert_eq!(
            store.join(&mut activation("run", 3, entries(4..=4))),
            Err(Missing)
        );

        store
            .join(&mut activation("gap", 0, entries(1..=3)))
            .unwrap();
        assert_eq!(
            store.join(&mut activation("gap", 3, entries(5..=5))),
            Err(Missing)
        );
    }

    /// A whole journal replaces whatever was held for the run.
    #[test]
    fn a_whole_journal_replaces_what_was_held() {
        let store = RunHistories::new(DEFAULT_HISTORY_CACHE_BYTES);
        store
            .join(&mut activation("run", 0, entries(1..=5)))
            .unwrap();
        store
            .join(&mut activation("run", 0, entries(1..=2)))
            .unwrap();
        let next = store
            .join(&mut activation("run", 2, entries(3..=3)))
            .unwrap();
        assert_eq!(ids(&next), vec![1, 2, 3]);
    }

    /// Over budget, the least recently used run goes first; a budget of 0
    /// keeps nothing.
    #[test]
    fn the_least_recently_used_run_goes_first() {
        let one = entries(1..=1);
        let size = one.iter().map(Message::encoded_len).sum::<usize>();
        let store = RunHistories::new(size * 2);
        store.join(&mut activation("a", 0, one.clone())).unwrap();
        store.join(&mut activation("b", 0, one.clone())).unwrap();
        store.join(&mut activation("c", 0, one.clone())).unwrap();
        assert_eq!(
            store.join(&mut activation("a", 1, entries(2..=2))),
            Err(Missing)
        );
        store.join(&mut activation("c", 1, entries(2..=2))).unwrap();

        let none = RunHistories::new(0);
        assert!(!none.keeps());
        none.join(&mut activation("a", 0, one)).unwrap();
        assert_eq!(
            none.join(&mut activation("a", 1, entries(2..=2))),
            Err(Missing)
        );
    }

    /// The journal of a run whose code the SDK holds is not dropped to make
    /// room, even past the budget; let go of, it is the first to go again.
    #[test]
    fn a_held_runs_journal_is_not_dropped_to_make_room() {
        let one = entries(1..=1);
        let size = one.iter().map(Message::encoded_len).sum::<usize>();
        let store = RunHistories::new(size * 2);
        store.join(&mut activation("held", 0, one.clone())).unwrap();
        store.hold("held");
        store.join(&mut activation("a", 0, one.clone())).unwrap();
        store.join(&mut activation("b", 0, one.clone())).unwrap();
        store.join(&mut activation("c", 0, one.clone())).unwrap();
        store.hold("c");
        // "held" was the least recently used, yet "a" and "b" went instead.
        assert_eq!(
            store.join(&mut activation("a", 1, entries(2..=2))),
            Err(Missing)
        );
        // Past the budget: held runs alone fill it, and they all stay.
        assert!(
            store
                .join(&mut activation("held", 1, entries(2..=2)))
                .unwrap()
                .extended
        );
        assert!(
            store
                .join(&mut activation("c", 1, entries(2..=2)))
                .unwrap()
                .extended
        );
        // A run not held finds no room, and is not kept.
        store.join(&mut activation("d", 0, one.clone())).unwrap();
        assert_eq!(
            store.join(&mut activation("d", 1, entries(2..=2))),
            Err(Missing)
        );

        // Let go of, a run's journal goes to make room again.
        store.let_go("held");
        store.let_go("c");
        store.join(&mut activation("e", 0, one.clone())).unwrap();
        assert_eq!(
            store.join(&mut activation("held", 2, entries(3..=3))),
            Err(Missing)
        );
    }

    #[test]
    fn a_forgotten_run_is_missing() {
        let store = RunHistories::new(DEFAULT_HISTORY_CACHE_BYTES);
        store
            .join(&mut activation("run", 0, entries(1..=2)))
            .unwrap();
        store.forget("run");
        assert_eq!(
            store.join(&mut activation("run", 2, entries(3..=3))),
            Err(Missing)
        );
    }
}

#[cfg(test)]
mod join_cost {
    use super::*;

    /// Not a test: how long joining each activation of a 3,000-step run
    /// takes. `cargo test --release join_per_step -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn join_per_step() {
        use orcher_proto::orcher::v1::journal_entry::Attributes;
        use orcher_proto::orcher::v1::StepCompletedEventAttributes;
        let store = RunHistories::new(DEFAULT_HISTORY_CACHE_BYTES * 4);
        let entry = |entry_id: i64| JournalEntry {
            entry_id,
            attributes: Some(Attributes::StepCompleted(StepCompletedEventAttributes {
                step_name: format!("charge_{entry_id}"),
                result: vec![9; 512],
                ..Default::default()
            })),
            ..Default::default()
        };
        let mut spent = std::time::Duration::ZERO;
        let mut last_100 = std::time::Duration::ZERO;
        let steps = 3000;
        for n in 0..steps {
            let (after, new) = if n == 0 {
                (0, vec![entry(1)])
            } else {
                (
                    n as i64 * 2 - 1,
                    vec![entry(n as i64 * 2), entry(n as i64 * 2 + 1)],
                )
            };
            let mut response = PollWorkflowExecutionResponse {
                execution_id: "run".into(),
                history_after_entry_id: after,
                journal: new,
                ..Default::default()
            };
            let start = std::time::Instant::now();
            let joined = store.join(&mut response);
            drop(joined);
            let took = start.elapsed();
            spent += took;
            if n >= steps - 100 {
                last_100 += took;
            }
        }
        eprintln!(
            "join: {steps} steps in {spent:?}; the last 100 took {:?} each",
            last_100 / 100
        );
    }
}
