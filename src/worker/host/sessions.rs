//! Worker sessions, run inside the host.
//!
//! A session pins a series of tasks to one worker: the workflow runs the
//! built-in session creation task, the worker that takes it starts polling a
//! queue only it polls and answers with that queue's name, and the
//! workflow sends the session's tasks there until it runs the built-in
//! completion task. Both built-in tasks are handled here and never reach the
//! language; a task on a session queue reaches it like any other task.
//!
//! The wire is what the three SDKs' workflow code already sends and reads:
//! the creation task's input names the session and its timeouts in
//! milliseconds, and its result is the session's `SessionInfo` as JSON.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::log_text::LogText;
use crate::worker::{
    CancellationToken, SessionQueueChange, TaskExecutionTask, TaskWork, TaskWorkResult,
    SESSION_COMPLETE_TASK, SESSION_CREATE_TASK,
};
use crate::TaskFailure;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, Semaphore};

/// How much earlier than its creation timeout a session creation gives up
/// waiting for a slot, so the workflow learns why before the engine times
/// the task out.
pub const SLOT_WAIT_MARGIN: Duration = Duration::from_millis(500);

/// The failure type a session creation that found no free slot reports.
pub const NO_SESSION_SLOT: &str = "ResourceExhausted";

/// What the workflow sends the creation task. Missing fields take the
/// defaults the SDKs document.
#[derive(Debug, Deserialize)]
#[serde(default)]
struct CreateSession {
    session_id: String,
    creation_timeout_ms: u64,
    execution_timeout_ms: u64,
}

impl Default for CreateSession {
    fn default() -> Self {
        Self {
            session_id: String::new(),
            creation_timeout_ms: 30_000,
            execution_timeout_ms: 600_000,
        }
    }
}

/// What the workflow sends the completion task.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct CompleteSession {
    session_id: String,
}

/// The creation task's result. `state` is spelled `Open`, which every SDK's
/// workflow code accepts: the Rust SDK decodes it strictly, the Python and
/// TypeScript SDKs ignore it.
#[derive(Debug, Serialize)]
struct SessionInfo<'a> {
    session_id: &'a str,
    session_queue: &'a str,
    worker_identity: &'a str,
    state: &'static str,
}

/// Names an open session: the workflow that opened it, and the session id
/// that workflow gave it.
///
/// The SDKs number a workflow's sessions from zero, so the id alone is
/// shared by every workflow's first session. The workflow id, not the run
/// id, is kept with it: a reset or retried run's tasks carry another run id
/// but still speak for the same workflow, so its completion ends the session
/// its earlier run opened, and its creation takes over from it.
type SessionKey = (String, String);

/// What the engine answered about the runs a worker holds sessions for.
#[derive(Debug)]
pub(crate) enum RunsAnswer {
    /// The ones asked about that are no longer open: ended, missing, or not
    /// the caller's to see.
    NotOpen(HashSet<String>),
    /// The engine cannot answer, and never will on this connection (older
    /// than the question): sessions wait for their execution timeout.
    Unsupported,
    /// No answer this time; ask again at the next check.
    Failed(String),
}

/// Asks the engine which of some runs, by execution id, are no longer open.
pub(crate) trait RunCheck: Send + Sync + 'static {
    /// The most execution ids one question may carry.
    fn limit(&self) -> usize;

    fn not_open(
        &self,
        execution_ids: Vec<String>,
    ) -> Pin<Box<dyn Future<Output = RunsAnswer> + Send>>;
}

/// An open session: which opening it was, the run it belongs to now, and
/// what ends it.
struct Open {
    opening: u64,
    /// The execution id of the latest run of the workflow that reached this
    /// worker: a reset or retried run carries on its earlier run's
    /// sessions, a run restarted fresh opens its own.
    run_id: String,
    end: CancellationToken,
}

/// The sessions one worker hosts.
pub(crate) struct Sessions {
    /// Names this worker's session queue, `{task_queue}__session__{id}`;
    /// fresh for each host, so a restarted worker never polls the queue of
    /// sessions it no longer holds.
    resource_id: String,
    max_sessions: usize,
    slots: Arc<Semaphore>,
    /// Each open session, by the workflow that opened it and its id: which
    /// opening it was, and what ends it.
    open: Mutex<HashMap<SessionKey, Open>>,
    openings: AtomicU64,
    /// How the sessions' runs are checked, and how often; none: each
    /// session lasts until it is completed or its execution timeout.
    runs: Option<(Arc<dyn RunCheck>, Duration)>,
    /// Whether the check of the sessions' runs has started.
    watching: std::sync::Once,
    queue_changes: mpsc::UnboundedSender<SessionQueueChange>,
    results: mpsc::Sender<TaskWorkResult>,
}

impl Sessions {
    pub(crate) fn new(
        max_sessions: usize,
        queue_changes: mpsc::UnboundedSender<SessionQueueChange>,
        results: mpsc::Sender<TaskWorkResult>,
        runs: Option<(Arc<dyn RunCheck>, Duration)>,
    ) -> Self {
        Self {
            resource_id: uuid::Uuid::new_v4().to_string(),
            max_sessions,
            slots: Arc::new(Semaphore::new(max_sessions)),
            open: Mutex::new(HashMap::new()),
            openings: AtomicU64::new(0),
            runs,
            watching: std::sync::Once::new(),
            queue_changes,
            results,
        }
    }

    /// Whether `task_type` is one of the built-in session tasks.
    pub(crate) fn handles(task_type: &str) -> bool {
        task_type == SESSION_CREATE_TASK || task_type == SESSION_COMPLETE_TASK
    }

    /// Runs a built-in session task and reports its outcome. Creation can
    /// wait for a slot, so this runs on its own task; the caller does not
    /// wait for it.
    pub(crate) fn run(self: &Arc<Self>, work: TaskWork) {
        let sessions = Arc::clone(self);
        tokio::spawn(async move {
            let task = &work.task;
            let result = if task.task_type == SESSION_CREATE_TASK {
                sessions.create(task).await
            } else {
                sessions.complete(&task.execution.workflow_id, &task.input)
            };
            let _ = sessions
                .results
                .send(TaskWorkResult::new(
                    task.task_token.clone(),
                    result.map_err(Into::into),
                ))
                .await;
            // Heartbeated until the outcome has been handed back.
            drop(work);
        });
    }

    async fn create(self: &Arc<Self>, task: &TaskExecutionTask) -> Result<Vec<u8>, TaskFailure> {
        let workflow_id = task.execution.workflow_id.as_str();
        let task_queue = task.task_queue.as_str();
        let request: CreateSession = decode(&task.input)?;
        let wait =
            Duration::from_millis(request.creation_timeout_ms).saturating_sub(SLOT_WAIT_MARGIN);
        let permit = match tokio::time::timeout(wait, self.slots.clone().acquire_owned()).await {
            Ok(Ok(permit)) => permit,
            _ => {
                return Err(TaskFailure::new(format!(
                    "no session slot came free in time ({} of {} in use)",
                    self.max_sessions - self.slots.available_permits(),
                    self.max_sessions
                ))
                .with_type(NO_SESSION_SLOT))
            }
        };

        let session_queue = format!("{task_queue}__session__{}", self.resource_id);
        let end = CancellationToken::new();
        let opening = self.openings.fetch_add(1, Ordering::Relaxed);
        let key: SessionKey = (workflow_id.to_string(), request.session_id.clone());
        let replaced = self.open_sessions().insert(
            key.clone(),
            Open {
                opening,
                run_id: task.execution.run_id.clone(),
                end: end.clone(),
            },
        );
        if let Some(replaced) = replaced {
            // A retried creation of a session already open here: the retry
            // takes over, and the earlier one ends.
            replaced.end.cancel();
        }
        self.watch_runs();
        let _ = self
            .queue_changes
            .send(SessionQueueChange::Add(session_queue.clone()));
        tracing::info!(
            session_id = %LogText(&request.session_id),
            workflow_id = %LogText(&workflow_id),
            session_queue = %LogText(&session_queue),
            "Session opened"
        );

        // The session holds its slot until it ends: completed, past its
        // execution timeout, or the worker stopping.
        let sessions = Arc::clone(self);
        let session_id = request.session_id.clone();
        let queue = session_queue.clone();
        let lifetime = Duration::from_millis(request.execution_timeout_ms);
        tokio::spawn(async move {
            let timed_out = tokio::select! {
                _ = end.cancelled() => false,
                _ = tokio::time::sleep(lifetime) => true,
            };
            if timed_out {
                let mut open = sessions.open_sessions();
                if open.get(&key).is_some_and(|open| open.opening == opening) {
                    open.remove(&key);
                }
                tracing::info!(session_id = %LogText(&session_id), "Session closed: past its execution timeout");
            }
            let _ = sessions
                .queue_changes
                .send(SessionQueueChange::Remove(queue));
            drop(permit);
        });

        serde_json::to_vec(&SessionInfo {
            session_id: &request.session_id,
            session_queue: &session_queue,
            worker_identity: &self.resource_id,
            state: "Open",
        })
        .map_err(|error| TaskFailure::new(format!("could not encode the session: {error}")))
    }

    /// Ends a session. Ending one this worker does not hold (already ended,
    /// or a retried completion) succeeds.
    fn complete(&self, workflow_id: &str, input: &[u8]) -> Result<Vec<u8>, TaskFailure> {
        let request: CompleteSession = decode(input)?;
        let key: SessionKey = (workflow_id.to_string(), request.session_id.clone());
        match self.open_sessions().remove(&key) {
            Some(open) => {
                open.end.cancel();
                tracing::info!(session_id = %LogText(&request.session_id), "Session completed");
            }
            None => tracing::debug!(
                session_id = %LogText(&request.session_id),
                "Completion of a session not open on this worker"
            ),
        }
        Ok(b"{}".to_vec())
    }

    /// Ends every session, when the worker stops.
    pub(crate) fn close_all(&self) {
        let open = std::mem::take(&mut *self.open_sessions());
        if !open.is_empty() {
            tracing::info!(count = open.len(), "Closing the worker's sessions");
        }
        for open in open.into_values() {
            open.end.cancel();
        }
    }

    /// Notes a task that is about to reach the language: one on this
    /// worker's session queue from a later run of a workflow with sessions
    /// here (a reset or retried run, carrying on its earlier run's) moves
    /// them to that run, so they are checked by it from then on.
    pub(crate) fn saw_task(&self, task: &TaskExecutionTask) {
        if !task
            .task_queue
            .ends_with(&format!("__session__{}", self.resource_id))
        {
            return;
        }
        for (key, open) in self.open_sessions().iter_mut() {
            if key.0 == task.execution.workflow_id && open.run_id != task.execution.run_id {
                open.run_id = task.execution.run_id.clone();
            }
        }
    }

    /// Starts checking the open sessions' runs, once, if the worker can.
    fn watch_runs(self: &Arc<Self>) {
        let Some((check, every)) = self.runs.clone() else {
            return;
        };
        // Holds no strong reference: the check ends with the sessions.
        let sessions = Arc::downgrade(self);
        self.watching.call_once(move || {
            tokio::spawn(async move {
                let mut ticks =
                    tokio::time::interval_at(tokio::time::Instant::now() + every, every);
                ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticks.tick().await;
                    let Some(sessions) = sessions.upgrade() else {
                        return;
                    };
                    if !sessions.check_runs(check.as_ref()).await {
                        return;
                    }
                }
            });
        });
    }

    /// Closes every session whose run is no longer open. False once the
    /// engine has said it cannot answer: then nothing is asked again.
    async fn check_runs(&self, check: &dyn RunCheck) -> bool {
        let runs: Vec<String> = {
            let open = self.open_sessions();
            let runs: HashSet<&String> = open.values().map(|open| &open.run_id).collect();
            let mut runs: Vec<String> = runs.into_iter().cloned().collect();
            runs.sort();
            runs
        };
        for batch in runs.chunks(check.limit().max(1)) {
            match check.not_open(batch.to_vec()).await {
                RunsAnswer::NotOpen(ended) => self.close_runs(&ended),
                RunsAnswer::Unsupported => {
                    tracing::info!(
                        "The engine cannot say whether a session's workflow has ended: \
                         each session lasts until it is completed or its execution timeout"
                    );
                    return false;
                }
                RunsAnswer::Failed(error) => {
                    tracing::debug!(error = %LogText(&error), "Could not check the sessions' workflows; checking again later");
                    return true;
                }
            }
        }
        true
    }

    fn close_runs(&self, ended: &HashSet<String>) {
        if ended.is_empty() {
            return;
        }
        let mut open = self.open_sessions();
        let closed: Vec<SessionKey> = open
            .iter()
            .filter(|(_, open)| ended.contains(&open.run_id))
            .map(|(key, _)| key.clone())
            .collect();
        for key in closed {
            if let Some(session) = open.remove(&key) {
                session.end.cancel();
                tracing::info!(
                    session_id = %LogText(&key.1),
                    workflow_id = %LogText(&key.0),
                    "Session closed: its workflow has ended"
                );
            }
        }
    }

    fn open_sessions(&self) -> std::sync::MutexGuard<'_, HashMap<SessionKey, Open>> {
        self.open
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn decode<T: Default + for<'de> Deserialize<'de>>(input: &[u8]) -> Result<T, TaskFailure> {
    if input.is_empty() {
        return Ok(T::default());
    }
    serde_json::from_slice(input).map_err(|error| {
        TaskFailure::new(format!(
            "the session task's input is not valid: {}",
            crate::payload::read_failure::<T>(&error)
        ))
        .with_non_retryable(true)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A check that answers from a script and records what it was asked.
    #[derive(Default)]
    struct Script {
        ended: Mutex<HashSet<String>>,
        unsupported: std::sync::atomic::AtomicBool,
        asked: Mutex<Vec<Vec<String>>>,
    }

    impl RunCheck for Arc<Script> {
        fn limit(&self) -> usize {
            2
        }

        fn not_open(
            &self,
            execution_ids: Vec<String>,
        ) -> Pin<Box<dyn Future<Output = RunsAnswer> + Send>> {
            self.asked.lock().unwrap().push(execution_ids.clone());
            let answer = if self.unsupported.load(Ordering::Relaxed) {
                RunsAnswer::Unsupported
            } else {
                let ended = self.ended.lock().unwrap();
                RunsAnswer::NotOpen(
                    execution_ids
                        .into_iter()
                        .filter(|id| ended.contains(id))
                        .collect(),
                )
            };
            Box::pin(async move { answer })
        }
    }

    const EVERY: Duration = Duration::from_secs(10);

    struct Fixture {
        sessions: Arc<Sessions>,
        script: Arc<Script>,
        changes: mpsc::UnboundedReceiver<SessionQueueChange>,
        _results: mpsc::Receiver<TaskWorkResult>,
    }

    fn fixture() -> Fixture {
        let (queue_changes, changes) = mpsc::unbounded_channel();
        let (results, _results) = mpsc::channel(16);
        let script = Arc::new(Script::default());
        let check: Arc<dyn RunCheck> = Arc::new(Arc::clone(&script));
        Fixture {
            sessions: Arc::new(Sessions::new(
                4,
                queue_changes,
                results,
                Some((check, EVERY)),
            )),
            script,
            changes,
            _results,
        }
    }

    fn task(
        workflow_id: &str,
        run_id: &str,
        task_type: &str,
        queue: &str,
        input: &str,
    ) -> TaskExecutionTask {
        TaskExecutionTask {
            execution: crate::types::WorkflowExecution::new(workflow_id, run_id),
            client_workflow_id: workflow_id.into(),
            task_id: format!("{task_type}_0"),
            task_type: task_type.into(),
            task_queue: queue.into(),
            input: input.as_bytes().to_vec(),
            task_token: format!("{workflow_id}-{run_id}").into_bytes(),
            attempt: 1,
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            priority: 0,
            rate_limit: None,
            headers: Default::default(),
        }
    }

    /// Opens session `id` for the run; returns its queue.
    async fn open(f: &Fixture, workflow_id: &str, run_id: &str, id: &str) -> String {
        let input = format!(r#"{{"session_id":"{id}"}}"#);
        let task = task(workflow_id, run_id, SESSION_CREATE_TASK, "orders", &input);
        let info: serde_json::Value =
            serde_json::from_slice(&f.sessions.create(&task).await.unwrap()).unwrap();
        info["session_queue"].as_str().unwrap().to_string()
    }

    fn is_open(f: &Fixture, workflow_id: &str, id: &str) -> bool {
        f.sessions
            .open_sessions()
            .contains_key(&(workflow_id.to_string(), id.to_string()))
    }

    async fn checked(times: usize) {
        for _ in 0..times {
            tokio::time::sleep(EVERY).await;
        }
        // Let the check's answer be acted on.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_session_whose_workflow_ended_is_closed_at_the_next_check() {
        let mut f = fixture();
        let queue = open(&f, "order-1", "run-1", "session_0").await;
        open(&f, "order-2", "run-2", "session_0").await;
        open(&f, "order-3", "run-3", "session_0").await;

        f.script.ended.lock().unwrap().insert("run-1".into());
        checked(1).await;

        assert!(!is_open(&f, "order-1", "session_0"));
        assert!(is_open(&f, "order-2", "session_0"));
        assert!(is_open(&f, "order-3", "session_0"));
        // Asked about every open run, at most two at a time.
        assert_eq!(
            *f.script.asked.lock().unwrap(),
            vec![
                vec!["run-1".to_string(), "run-2".into()],
                vec!["run-3".to_string()]
            ]
        );
        // Its queue is let go, and its slot frees.
        let mut removed = false;
        while let Ok(change) = f.changes.try_recv() {
            removed |= matches!(change, SessionQueueChange::Remove(ref q) if *q == queue);
        }
        assert!(removed, "the ended session's queue was not let go");
        assert_eq!(f.sessions.slots.available_permits(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn an_engine_that_cannot_answer_is_not_asked_again() {
        let f = fixture();
        open(&f, "order-1", "run-1", "session_0").await;
        f.script.unsupported.store(true, Ordering::Relaxed);
        checked(3).await;

        assert_eq!(f.script.asked.lock().unwrap().len(), 1);
        assert!(is_open(&f, "order-1", "session_0"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_later_run_on_the_session_queue_carries_the_session_on() {
        let f = fixture();
        let queue = open(&f, "order-1", "run-1", "session_0").await;

        // A reset run of the workflow sends a task to the session.
        f.sessions
            .saw_task(&task("order-1", "run-2", "charge", &queue, ""));
        // A task on another queue moves nothing.
        f.sessions
            .saw_task(&task("order-1", "run-9", "charge", "orders", ""));
        f.script.ended.lock().unwrap().insert("run-1".into());
        checked(1).await;
        assert!(is_open(&f, "order-1", "session_0"));
        assert_eq!(
            *f.script.asked.lock().unwrap(),
            vec![vec!["run-2".to_string()]]
        );

        f.script.ended.lock().unwrap().insert("run-2".into());
        checked(1).await;
        assert!(!is_open(&f, "order-1", "session_0"));
    }
}
