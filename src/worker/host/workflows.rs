//! Workflow activations, handed to the language by pull, as the kernel
//! protocol's messages.
//!
//! The language asks for its next activation, runs the workflow's code
//! against the resolved history it carries, and answers with every durable
//! call the code made. The kernel resolves the history on the way out
//! ([`crate::kernel::resolve`]) and turns the answer back into
//! commands on the way in ([`crate::kernel::execution_result`]).
//! The language never sees the journal.
//!
//! While the code runs, the language may hand over the calls it has made so
//! far ([`Workflows::checkpoint`]): the results of the inline steps among
//! them are then sent to the engine at once, so a crash later in the
//! activation does not run them again.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use crate::kernel;
use crate::proto::kernel::v1::{RunActivation, RunActivationResult};
use crate::protocol::Command as BridgeCommand;
use crate::state::replayer::JournalSteps;
use crate::worker::drivers::StepResults;
use crate::worker::{WorkflowWork, WorkflowWorkResult};
use crate::{Error, Result};
use orcher_proto::orcher::v1::JournalEntry;
use tokio::sync::mpsc;

/// An activation the language holds, and what its answer is sent with.
struct Held {
    /// The engine's id for the run, which the outcome is reported with.
    workflow_id: String,
    /// The id the run's users know it by, which logs name it by.
    client_workflow_id: String,
    run: kernel::RunBinding,
    task_token: Vec<u8>,
    stream_entry_id: Option<String>,
    /// Where finished steps' results go ahead of the answer, and what they
    /// are checked against first; `None` when they go with the answer only.
    ahead: Option<Ahead>,
}

/// An activation's step results sent ahead of its answer.
struct Ahead {
    sink: StepResults,
    /// The journal the activation was handed, until the first checkpoint
    /// reads its steps.
    journal: Vec<JournalEntry>,
    steps: Option<JournalSteps>,
    /// The steps whose results have been handed over to be sent.
    sent: HashSet<String>,
}

/// The host's side of the workflow driver.
pub(crate) struct Workflows {
    namespace: String,
    work: tokio::sync::Mutex<mpsc::Receiver<WorkflowWork>>,
    results: mpsc::Sender<WorkflowWorkResult>,
    held: Mutex<HashMap<Vec<u8>, Held>>,
}

impl Workflows {
    pub(crate) fn new(
        namespace: String,
        work: mpsc::Receiver<WorkflowWork>,
        results: mpsc::Sender<WorkflowWorkResult>,
    ) -> Self {
        Self {
            namespace,
            work: tokio::sync::Mutex::new(work),
            results,
            held: Mutex::new(HashMap::new()),
        }
    }

    /// The next activation, once there is one; `None` once the driver has
    /// stopped and handed over everything it took.
    pub(crate) async fn next(&self) -> Option<RunActivation> {
        let mut work = self.work.lock().await.recv().await?;
        let activation = kernel::resolve(&work.task, &self.namespace);
        // Bound before the journal is moved out for the results sent ahead:
        // the patch rule reads the steps it records.
        let run = kernel::RunBinding::of(&work.task);
        let ahead = work.step_results.take().map(|sink| Ahead {
            sink,
            journal: std::mem::take(&mut work.task.journal),
            steps: None,
            sent: HashSet::new(),
        });
        self.held_activations().insert(
            activation.activation_id.clone(),
            Held {
                workflow_id: work.task.execution.workflow_id.clone(),
                client_workflow_id: work.task.client_workflow_id.clone(),
                run,
                task_token: work.task.task_token.clone(),
                stream_entry_id: work.stream_entry_id.clone(),
                ahead,
            },
        );
        Some(activation)
    }

    /// Sends the language's answer to an activation it holds.
    ///
    /// An answer the kernel cannot carry is not the run's failure: the
    /// activation is handed back to the engine, for this or another worker.
    pub(crate) async fn complete(&self, answer: RunActivationResult) -> Result<()> {
        let Some(held) = self.held_activations().remove(&answer.activation_id) else {
            return Err(Error::Protocol(
                "no activation with this id is held: it was already answered, or the worker \
                 stopped"
                    .to_string(),
            ));
        };
        let result = kernel::execution_result(&held.run, answer);
        self.results
            .send(WorkflowWorkResult {
                workflow_id: held.workflow_id,
                client_workflow_id: held.client_workflow_id,
                run_id: held.run.run_id,
                task_token: held.task_token,
                stream_entry_id: held.stream_entry_id,
                result,
            })
            .await
            .map_err(|_| Error::WorkerError("the workflow driver has stopped".to_string()))
    }

    /// The calls the code has made so far in an activation it still runs, as
    /// an answer carrying them (`commands`, in issue order). The results of
    /// the inline steps among them not handed over before are sent to the
    /// engine now, with a renewal of the activation's claim, so a crash later
    /// in the activation does not run those steps again.
    ///
    /// Nothing is sent while the calls do not replay the run's history in
    /// full, as the answer's would be checked: code still replaying it, or no
    /// longer able to. Nor once they record a new patch marker, which the
    /// answer carries with the steps after it. Nor when the engine does not record results ahead of
    /// an answer, or the activation's claim is not renewed: the answer then
    /// carries them, as it always does.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`] for an activation the host does not hold, or calls
    /// the kernel cannot read.
    pub(crate) fn checkpoint(&self, progress: RunActivationResult) -> Result<()> {
        let mut held = self.held_activations();
        let Some(activation) = held.get_mut(&progress.activation_id) else {
            return Err(Error::Protocol(
                "no activation with this id is held: it was already answered, or the worker \
                 stopped"
                    .to_string(),
            ));
        };
        let Some(ahead) = activation.ahead.as_mut() else {
            return Ok(());
        };
        let so_far = kernel::execution_result(&activation.run, progress)?;
        // A new patch marker goes with the answer, in the same completion as
        // the steps it guards. A step result sent ahead of it would leave a
        // run that crashes now with a step of the patch's new path in
        // history and no marker, which a replay would put on the old path.
        if so_far
            .commands
            .iter()
            .any(|command| matches!(command, BridgeCommand::RecordPatch(_)))
        {
            return Ok(());
        }
        let unsent: Vec<BridgeCommand> = so_far
            .commands
            .iter()
            .filter(|command| {
                matches!(command, BridgeCommand::RecordStepResult(step)
                    if !ahead.sent.contains(&step.step_name))
            })
            .cloned()
            .collect();
        if unsent.is_empty() {
            return Ok(());
        }
        let journal = &ahead.journal;
        let steps = ahead
            .steps
            .get_or_insert_with(|| JournalSteps::from_journal(journal));
        if !steps.replayed_in_full(&so_far) || !steps.check_activation(&so_far).is_empty() {
            return Ok(());
        }
        let names: Vec<String> = unsent
            .iter()
            .filter_map(|command| match command {
                BridgeCommand::RecordStepResult(step) => Some(step.step_name.clone()),
                _ => None,
            })
            .collect();
        if ahead.sink.send(unsent) {
            ahead.sent.extend(names);
        } else {
            // Not to be sent ahead after all: the answer carries them.
            activation.ahead = None;
        }
        Ok(())
    }

    /// How many activations the language holds.
    pub(crate) fn held(&self) -> usize {
        self.held_activations().len()
    }

    /// Hands every activation the language still holds back to the engine,
    /// when the worker stops, for another worker to run at once.
    pub(crate) async fn release_held(&self) {
        let held = std::mem::take(&mut *self.held_activations());
        if !held.is_empty() {
            tracing::warn!(
                count = held.len(),
                "Workflow activations unanswered at shutdown; handing them back"
            );
        }
        for held in held.into_values() {
            let _ = self
                .results
                .send(WorkflowWorkResult {
                    workflow_id: held.workflow_id,
                    client_workflow_id: held.client_workflow_id,
                    run_id: held.run.run_id,
                    task_token: held.task_token,
                    stream_entry_id: held.stream_entry_id,
                    result: Err(Error::Protocol(
                        "the worker stopped before the activation was answered".to_string(),
                    )),
                })
                .await;
        }
    }

    fn held_activations(&self) -> std::sync::MutexGuard<'_, HashMap<Vec<u8>, Held>> {
        self.held
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::kernel::v1::{
        command, run_activation_result, Command, Commands, Patch, RunTask,
    };
    use crate::types::WorkflowExecution;
    use crate::worker::WorkflowExecutionTask;
    use orcher_proto::orcher::v1::journal_entry::Attributes;
    use orcher_proto::orcher::v1::{EntryType, TaskScheduledEventAttributes};

    /// A run handed over with a sink for results sent ahead is still held to
    /// the steps its history records: a patch asked before them answers
    /// false, and that answer is accepted.
    #[tokio::test]
    async fn a_run_with_results_sent_ahead_keeps_its_recorded_steps_for_the_patch_rule() {
        let (work_tx, work_rx) = mpsc::channel(1);
        let (results_tx, mut results_rx) = mpsc::channel(1);
        let workflows = Workflows::new("default".into(), work_rx, results_tx);
        let scheduled = JournalEntry {
            entry_id: 2,
            entry_type: EntryType::TaskScheduled as i32,
            attributes: Some(Attributes::TaskScheduled(TaskScheduledEventAttributes {
                task_id: "charge_1".into(),
                task_type: "charge".into(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let task = WorkflowExecutionTask {
            execution: WorkflowExecution::new("engine-id", "run-1"),
            client_workflow_id: "order-7".into(),
            workflow_type: "checkout".into(),
            task_queue: "orders".into(),
            input: serde_json::json!({}),
            journal: vec![scheduled],
            started_event_id: 1,
            previous_started_event_id: 0,
            attempt: 1,
            task_token: b"act-1".to_vec(),
            stream_entry_id: None,
            queries: vec![],
            updates: vec![],
            step_ids: None,
            history_lineage: String::new(),
        };
        work_tx
            .send(WorkflowWork {
                task,
                stream_entry_id: None,
                step_results: Some(StepResults::nowhere()),
            })
            .await
            .unwrap();
        let activation = workflows.next().await.unwrap();
        assert_eq!(activation.recorded_steps, vec!["charge_1".to_string()]);

        let answer = RunActivationResult {
            activation_id: activation.activation_id,
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands: vec![
                    Command {
                        what: Some(command::What::Patch(Patch {
                            patch_id: "v2".into(),
                            taken: false,
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                    Command {
                        satisfied: true,
                        step_id: "charge_1".into(),
                        what: Some(command::What::RunTask(RunTask {
                            task_type: "charge".into(),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })),
            ..Default::default()
        };
        workflows.complete(answer).await.unwrap();
        let sent = results_rx.recv().await.unwrap();
        assert!(sent.result.is_ok(), "{:?}", sent.result.err());
    }
}
