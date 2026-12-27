//! Tasks, handed to the language by pull.
//!
//! The language asks for its next task when it has room to run one, reports
//! the task's heartbeats while it runs, and hands back its outcome. The host
//! keeps a registry of the tasks the language holds, so a heartbeat or a
//! cancellation wait finds its task, and a task the language reported stops
//! being heartbeated for. The built-in session tasks are run by the host
//! ([`crate::worker::host::sessions`]) and never handed over.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::proto::host::v1::{task_outcome, HeartbeatAnswer, TaskAssignment, TaskOutcome};
use crate::proto::kernel::v1::{Payload, RunRef};
use crate::proto::prost_types;
use crate::worker::drivers::task::{RateLimitReport, TaskUsage};
use crate::worker::poll::polling::TaskExecutionTask;
use crate::worker::{CancellationToken, TaskHeartbeat, TaskWork, TaskWorkResult};
use crate::{Error, Result, TaskFailure};
use tokio::sync::mpsc;

use crate::worker::host::sessions::Sessions;

/// A task the language holds.
struct Running {
    /// The task's heartbeat: what the language reports through, and how a
    /// cancellation request reaches it.
    heartbeat: TaskHeartbeat,
    /// Cancelled when the task's outcome is reported.
    reported: CancellationToken,
    /// Numbers the chunks it writes to its streams.
    sequences: StreamSequences,
}

/// Numbers the chunks one task attempt or actor operation writes, per
/// stream, from 1: the engine recognizes a chunk sent again by its number,
/// so a write the host resends is not stored twice.
#[derive(Default)]
pub(crate) struct StreamSequences(HashMap<String, u64>);

impl StreamSequences {
    /// The next numbers, one for each chunk written to `streams`, in order.
    pub(crate) fn take<'a>(&mut self, streams: impl IntoIterator<Item = &'a str>) -> Vec<u64> {
        streams
            .into_iter()
            .map(|stream| {
                let next = self.0.entry(stream.to_string()).or_insert(0);
                *next += 1;
                *next
            })
            .collect()
    }
}

/// The host's side of the task driver.
pub(crate) struct Tasks {
    namespace: String,
    work: tokio::sync::Mutex<mpsc::Receiver<TaskWork>>,
    results: mpsc::Sender<TaskWorkResult>,
    running: Mutex<HashMap<Vec<u8>, Running>>,
    sessions: Arc<Sessions>,
}

impl Tasks {
    pub(crate) fn new(
        namespace: String,
        work: mpsc::Receiver<TaskWork>,
        results: mpsc::Sender<TaskWorkResult>,
        sessions: Sessions,
    ) -> Self {
        Self {
            namespace,
            work: tokio::sync::Mutex::new(work),
            results,
            running: Mutex::new(HashMap::new()),
            sessions: Arc::new(sessions),
        }
    }

    /// The worker's sessions.
    pub(crate) fn sessions(&self) -> &Sessions {
        &self.sessions
    }

    /// The next task to run, once there is one; `None` once the driver has
    /// stopped and handed over everything it took.
    pub(crate) async fn next(&self) -> Option<TaskAssignment> {
        let work = loop {
            let work = self.work.lock().await.recv().await?;
            if !Sessions::handles(&work.task.task_type) {
                self.sessions.saw_task(&work.task);
                break work;
            }
            self.sessions.run(work);
        };
        let assignment = self.assignment(&work.task);
        self.running_tasks().insert(
            work.task.task_token.clone(),
            Running {
                heartbeat: work.heartbeat,
                reported: CancellationToken::new(),
                sequences: StreamSequences::default(),
            },
        );
        Some(assignment)
    }

    /// Records a heartbeat for the task, with progress details, and says
    /// whether it has been asked to cancel. A task the host does not hold (it
    /// was already reported) is not asked to cancel.
    pub(crate) fn heartbeat(&self, token: &[u8], details: Option<Payload>) -> HeartbeatAnswer {
        let running = self.running_tasks();
        let Some(task) = running.get(token) else {
            return HeartbeatAnswer::default();
        };
        task.heartbeat.record(details.map(|payload| payload.data));
        HeartbeatAnswer {
            cancel_requested: task.heartbeat.is_cancelled(),
            ..Default::default()
        }
    }

    /// Numbers the chunks the task writes to `streams`, and says whether it
    /// has been asked to cancel; `None` for a task the host does not hold.
    pub(crate) fn stream_sequences<'a>(
        &self,
        token: &[u8],
        streams: impl IntoIterator<Item = &'a str>,
    ) -> Option<(Vec<u64>, bool)> {
        let mut running = self.running_tasks();
        let task = running.get_mut(token)?;
        Some((task.sequences.take(streams), task.heartbeat.is_cancelled()))
    }

    /// Waits until the task is asked to cancel (`true`) or its outcome is
    /// reported (`false`). A task the host does not hold returns `false` at
    /// once.
    pub(crate) async fn cancelled(&self, token: &[u8]) -> bool {
        let (cancel, reported) = {
            let running = self.running_tasks();
            let Some(task) = running.get(token) else {
                return false;
            };
            (task.heartbeat.cancellation_token(), task.reported.clone())
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => true,
            _ = reported.cancelled() => false,
        }
    }

    /// Reports the task's outcome. A failure goes to the engine as a
    /// [`TaskFailure`] with the type and retryability the language gave: it
    /// is the task's own failure, never an error of the host's.
    pub(crate) async fn complete(&self, outcome: TaskOutcome) -> Result<()> {
        let result = match outcome.result {
            Some(task_outcome::Result::Value(value)) => Ok(value.data),
            Some(task_outcome::Result::Failure(failure)) => {
                let mut reported =
                    TaskFailure::new(failure.message).with_non_retryable(failure.non_retryable);
                if !failure.error_type.is_empty() {
                    reported = reported.with_type(failure.error_type);
                }
                Err(reported.into())
            }
            None => {
                return Err(Error::Configuration(
                    "a task outcome must carry a value or a failure".to_string(),
                ))
            }
        };
        if let Some(task) = self.running_tasks().remove(&outcome.token) {
            task.reported.cancel();
        }
        let mut rate_limit = RateLimitReport::used(outcome.rate_limit_used_cost);
        let usage = outcome
            .usage
            .map(|usage| {
                // A language on an older protocol reports its cost in
                // micro-USD, which is the same cost in USD.
                #[allow(deprecated)]
                let (cost_micros, currency) = if usage.cost_micros == 0 && usage.cost_micro_usd > 0
                {
                    (usage.cost_micro_usd, "USD".to_string())
                } else {
                    (usage.cost_micros, usage.currency)
                };
                TaskUsage {
                    input_tokens: usage.input_tokens,
                    output_tokens: usage.output_tokens,
                    finish_reason: usage.finish_reason,
                    cost_micros,
                    currency,
                }
            })
            .unwrap_or_default();
        if result.is_err() {
            if let Some(wait) = outcome
                .rate_limited_for
                .and_then(|wait| std::time::Duration::try_from(wait).ok())
                .filter(|wait| !wait.is_zero())
            {
                rate_limit = rate_limit.with_refused_for(wait);
            }
        }
        self.results
            .send(
                TaskWorkResult::new(outcome.token, result)
                    .with_rate_limit(rate_limit)
                    .with_usage(usage),
            )
            .await
            .map_err(|_| Error::WorkerError("the task driver has stopped".to_string()))
    }

    /// How many tasks the language holds.
    pub(crate) fn running(&self) -> usize {
        self.running_tasks().len()
    }

    /// Lets go of the tasks the language still holds, when the worker stops:
    /// each is asked to cancel, and stops being heartbeated, so the engine
    /// times it out and retries it.
    pub(crate) fn abandon_running(&self) {
        let running = std::mem::take(&mut *self.running_tasks());
        if !running.is_empty() {
            tracing::warn!(
                count = running.len(),
                "Tasks still running at shutdown; left to time out and be retried"
            );
        }
        for task in running.into_values() {
            task.heartbeat.cancellation_token().cancel();
            task.reported.cancel();
        }
    }

    fn running_tasks(&self) -> std::sync::MutexGuard<'_, HashMap<Vec<u8>, Running>> {
        self.running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn assignment(&self, task: &TaskExecutionTask) -> TaskAssignment {
        TaskAssignment {
            token: task.task_token.clone(),
            task_id: task.task_id.clone(),
            task_type: task.task_type.clone(),
            run: Some(RunRef {
                // The id the run's users know it by; see `kernel::resolve`.
                workflow_id: task.client_workflow_id.clone(),
                run_id: task.execution.run_id.clone(),
                task_queue: task.task_queue.clone(),
                namespace: self.namespace.clone(),
                ..Default::default()
            }),
            input: if task.input.is_empty() {
                vec![]
            } else {
                vec![json(task.input.clone())]
            },
            attempt: u32::try_from(task.attempt).unwrap_or(0),
            attempt_timeout: task.start_to_close_timeout.map(duration),
            heartbeat_timeout: task.heartbeat_timeout.map(duration),
            rate_limit: task
                .rate_limit
                .as_ref()
                .map(|limit| crate::proto::kernel::v1::RateLimit {
                    key: limit.key.clone(),
                    cost: limit.cost,
                    ..Default::default()
                }),
            headers: task
                .headers
                .iter()
                .map(|(name, value)| (name.clone(), json(value.clone())))
                .collect(),
            ..Default::default()
        }
    }
}

/// A value the engine carries as bytes, as the JSON payload the workflow
/// encoded it as.
fn json(data: Vec<u8>) -> Payload {
    Payload {
        data,
        metadata: [("encoding".to_string(), b"json".to_vec())].into(),
        ..Default::default()
    }
}

fn duration(d: std::time::Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: d.as_secs() as i64,
        nanos: d.subsec_nanos() as i32,
    }
}
