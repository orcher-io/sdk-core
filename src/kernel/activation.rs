//! An activation's history, resolved into the outcomes the run observes.
//!
//! This is the reading every SDK did for itself: the jobs core derived from
//! the journal, plus the times each SDK read from the journal beside them, plus
//! its own decoding of failures. Here it is done once:
//!
//! - **Order.** Outcomes are ordered by when the engine recorded them, then by
//!   journal position. Position alone is wrong: the engine appends step results
//!   after the rest of the journal. Each resolution carries its place in that
//!   order as its `sequence`, so an SDK tells which of two outcomes came first
//!   (a wait's result or a cancel request) by comparing integers, never times,
//!   which tie within a millisecond.
//! - **Time.** Each outcome carries its recorded time; a run's deterministic
//!   clock moves to the time of the last outcome it has consumed.
//! - **One decoding.** A failed step or child is a [`Failure`] in an
//!   [`Outcome`], never a marker string inside a result.
//!
//! Step ids are the ones the run recorded, so a run replays under the scheme it
//! started with. Assigning ids is the kernel's next step.

use crate::proto::kernel::v1::{
    outcome, resolution, CancelAsked, ChildSettled, ChildStarted, End, EventArrived, Failure,
    FailureCode, Outcome, Payload, QueryAsked, Resolution, RunActivation, RunRef, RunStarted,
    StepSettled, TimerElapsed, UpdateArrived,
};
use crate::proto::prost_types::Timestamp;
use crate::types::StepIdScheme;
use crate::worker::poll::polling::WorkflowExecutionTask;
use orcher_proto::orcher::v1::{journal_entry::Attributes, EntryType, JournalEntry, StepType};

/// What the engine bound a run to at its first activation: how its step ids
/// are made, and the history lineage its default child ids and random seed
/// derive from (`docs/kernel-protocol-v1.md` §8.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunBinding {
    /// The run.
    pub run_id: String,
    /// The scheme its step ids are made under. `None`, bound to none: the
    /// SDK supplies them, as under its own scheme.
    pub step_ids: Option<StepIdScheme>,
    /// Its history lineage, as the engine bound it. Empty from an engine
    /// that binds none, which binds no scheme either, so the run's SDK
    /// supplies its ids and the kernel derives nothing from it.
    pub history_lineage: String,
    /// Every patch id the run's history holds a marker for: `patched`
    /// answers true for these.
    pub recorded_patches: Vec<String>,
    /// Every step the run's history records, settled or still open, by the
    /// key its outcomes name it by, in journal order: what a `patched` call
    /// is placed against.
    pub recorded_steps: Vec<String>,
}

impl RunBinding {
    /// The binding an activation of `task` carries.
    pub(crate) fn of(task: &WorkflowExecutionTask) -> Self {
        let (recorded_patches, recorded_steps) = recorded_marks(&task.journal);
        Self {
            run_id: task.execution.run_id.clone(),
            step_ids: task.step_ids,
            history_lineage: task.history_lineage.clone(),
            recorded_patches,
            recorded_steps,
        }
    }

    /// A run whose SDK supplies its step ids.
    pub(crate) fn sdk_ids(run_id: &str) -> Self {
        Self {
            run_id: run_id.to_string(),
            step_ids: None,
            history_lineage: String::new(),
            recorded_patches: Vec::new(),
            recorded_steps: Vec::new(),
        }
    }

    /// Whether the kernel assigns the run's step ids.
    pub(crate) fn kernel_assigns(&self) -> bool {
        self.step_ids == Some(StepIdScheme::Kernel)
    }
}

/// The patch ids a journal holds markers for, and the steps it records, each
/// once, in journal order.
///
/// A step is keyed the way the run's outcomes name it (`Resolution.step_id`):
/// a task by its step id, a timer by its timer id, a child by its workflow
/// id, a recorded value by its step name. A step counts from the entry that
/// scheduled or started it, so one still open counts too.
pub(crate) fn recorded_marks(journal: &[JournalEntry]) -> (Vec<String>, Vec<String>) {
    let mut patches: Vec<String> = Vec::new();
    let mut steps: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for entry in journal {
        let step = match entry.attributes.as_ref() {
            Some(Attributes::PatchRecorded(patch)) => {
                if !patch.patch_id.is_empty() && !patches.contains(&patch.patch_id) {
                    patches.push(patch.patch_id.clone());
                }
                continue;
            }
            Some(Attributes::TaskScheduled(task)) => &task.task_id,
            Some(Attributes::TimerStarted(timer)) => &timer.timer_id,
            Some(Attributes::ChildWorkflowExecutionStarted(child)) => &child.workflow_id,
            Some(Attributes::StepCompleted(step)) if step.step_type == StepType::Closure as i32 => {
                &step.step_name
            }
            _ => continue,
        };
        if !step.is_empty() && seen.insert(step.clone()) {
            steps.push(step.clone());
        }
    }
    (patches, steps)
}

/// Resolves the history an activation carries into the [`RunActivation`] the
/// language SDK runs the workflow against.
///
/// `namespace` is the namespace the worker polled, which the engine does not
/// repeat in the activation.
pub fn resolve(task: &WorkflowExecutionTask, namespace: &str) -> RunActivation {
    let mut resolutions: Vec<(Option<Timestamp>, i64, Resolution)> = Vec::new();
    let mut started_at = None;
    // The run already observed every outcome up to the journal entry its
    // last applied activation read to, which the engine reports; 0, an
    // engine that reports none or a run's first activation, marks nothing.
    let observed_through = task.previous_started_event_id;
    let observed = |entry_id: i64| observed_through > 0 && entry_id <= observed_through;

    for entry in &task.journal {
        let Some((step_id, what)) = resolution_for(entry) else {
            if entry.entry_type == EntryType::WorkflowExecutionStarted as i32 {
                started_at = started_at.or(entry.timestamp);
            }
            continue;
        };
        resolutions.push((
            entry.timestamp,
            entry.entry_id,
            Resolution {
                step_id,
                at: entry.timestamp,
                replaying: observed(entry.entry_id),
                what: Some(what),
                ..Default::default()
            },
        ));
    }
    // By recorded time, then journal position. An outcome with no recorded
    // time keeps its place after those that have one.
    resolutions.sort_by(|(a_at, a_id, _), (b_at, b_id, _)| {
        let key = |at: &Option<Timestamp>| at.as_ref().map(|t| (t.seconds, t.nanos));
        match (key(a_at), key(b_at)) {
            (Some(a), Some(b)) => a.cmp(&b).then(a_id.cmp(b_id)),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => a_id.cmp(b_id),
        }
    });

    let binding = RunBinding::of(task);
    let recorded_patches = binding.recorded_patches.clone();
    let recorded_steps = binding.recorded_steps.clone();
    // The id the run's code is told. A run under the kernel's scheme derives
    // nothing from it, so it is told the id its users know it by. A run under
    // an SDK's own scheme keeps the engine's id, which that SDK may derive
    // values from (its random seed among them): told another id part way
    // through, it would replay differently.
    let workflow_id = if binding.kernel_assigns() {
        task.client_workflow_id.clone()
    } else {
        task.execution.workflow_id.clone()
    };
    let started = Resolution {
        step_id: String::new(),
        at: started_at,
        // Any applied activation before this one began with the start.
        replaying: observed_through > 0,
        what: Some(resolution::What::Started(RunStarted {
            input: vec![json_payload(
                serde_json::to_vec(&task.input).unwrap_or_else(|_| b"null".to_vec()),
            )],
            attempt: u32::try_from(task.attempt).unwrap_or(0),
            started_at,
            // Under the kernel's scheme every SDK draws from the one
            // generator, seeded from the lineage; a run under an SDK's own
            // scheme keeps that SDK's generator, and gets no seed.
            random_seed: if binding.kernel_assigns() {
                super::random::seed_for_lineage(&binding.history_lineage).to_vec()
            } else {
                Vec::new()
            },
            step_ids: binding.step_ids.map_or(0, i32::from),
            history_lineage: binding.history_lineage,
            ..Default::default()
        })),
        ..Default::default()
    };

    RunActivation {
        activation_id: task.task_token.clone(),
        run: Some(RunRef {
            workflow_id,
            run_id: task.execution.run_id.clone(),
            workflow_type: task.workflow_type.clone(),
            task_queue: task.task_queue.clone(),
            namespace: namespace.to_string(),
            ..Default::default()
        }),
        resolutions: std::iter::once(started)
            .chain(resolutions.into_iter().map(|(_, _, resolution)| resolution))
            // Updates waiting to be applied in this activation. The engine
            // journals an update only once the worker has answered it, so
            // these are never also among the journaled ones above; they come
            // last, with no recorded time.
            .chain(task.updates.iter().map(|update| Resolution {
                step_id: String::new(),
                at: None,
                // Never observed: the engine journals an update only once
                // the worker has answered it.
                replaying: false,
                what: Some(resolution::What::Update(UpdateArrived {
                    update_id: update.update_id.clone(),
                    name: update.update_type.clone(),
                    args: if update.args.is_empty() {
                        vec![]
                    } else {
                        vec![json_payload(update.args.clone())]
                    },
                    ..Default::default()
                })),
                ..Default::default()
            }))
            .zip(1..)
            // Each outcome's place in the order the run observes them, from 1:
            // the one exact before/after between two outcomes, for every SDK.
            .map(|(resolution, sequence)| Resolution {
                sequence,
                ..resolution
            })
            .collect(),
        queries: task
            .queries
            .iter()
            .map(|query| QueryAsked {
                query_id: query.query_id.clone(),
                name: query.query_type.clone(),
                args: if query.query_args.is_empty() {
                    vec![]
                } else {
                    vec![json_payload(query.query_args.clone())]
                },
                ..Default::default()
            })
            .collect(),
        recorded_patches,
        recorded_steps,
        ..Default::default()
    }
}

/// The failure type the engine gives a task step that ended cancelled: by its
/// worker, or by its workflow's cancellation before it started.
const CANCELLED_STEP: &str = "Cancelled";

/// How a failed step ended: cancelled, for the engine's cancelled steps, so
/// each language raises its cancellation error; failed for everything else.
fn step_ending(failure_type: &str) -> (End, FailureCode) {
    if failure_type == CANCELLED_STEP {
        (End::Cancelled, FailureCode::Cancelled)
    } else {
        (End::Failed, FailureCode::Application)
    }
}

/// The outcome a journal entry records, if it records one the run observes,
/// with the step it belongs to as the run recorded it (empty for outcomes of
/// no step: an event, an update, a cancel request).
fn resolution_for(entry: &JournalEntry) -> Option<(String, resolution::What)> {
    let attributes = entry.attributes.as_ref()?;
    let step = |id: &str, what| (id.to_string(), what);
    let no_step = |what| (String::new(), what);
    Some(match attributes {
        Attributes::StepCompleted(step_completed) => step(
            &step_completed.step_name,
            resolution::What::Step(StepSettled {
                outcome: Some(match &step_completed.failure {
                    Some(failure) => {
                        let (end, code) = step_ending(&failure.failure_type);
                        Outcome {
                            result: Some(outcome::Result::Failure(Failure {
                                message: failure.message.clone(),
                                error_type: failure.failure_type.clone(),
                                non_retryable: failure.non_retryable,
                                code: code as i32,
                                details: Vec::new(),
                                ..Default::default()
                            })),
                            end: end as i32,
                            attempts: attempts(step_completed.execution_attempt),
                            ..Default::default()
                        }
                    }
                    None => Outcome {
                        result: Some(outcome::Result::Value(json_payload(
                            step_completed.result.clone(),
                        ))),
                        end: End::Completed as i32,
                        attempts: attempts(step_completed.execution_attempt),
                        ..Default::default()
                    },
                }),
                ..Default::default()
            }),
        ),
        Attributes::TimerFired(fired) => step(
            &fired.timer_id,
            resolution::What::Timer(TimerElapsed::default()),
        ),
        Attributes::EventReceived(event) => no_step(resolution::What::Event(EventArrived {
            event_id: entry.entry_id.to_string(),
            name: event.event_name.clone(),
            payload: Some(json_payload(event.payload.clone())),
            ..Default::default()
        })),
        Attributes::UpdateAccepted(update) => no_step(resolution::What::Update(UpdateArrived {
            update_id: update.update_id.clone(),
            name: update.update_type.clone(),
            // The arguments as the client sent them, in one payload: the
            // engine journals them together.
            args: if update.args.is_empty() {
                vec![]
            } else {
                vec![json_payload(update.args.clone())]
            },
            ..Default::default()
        })),
        Attributes::WorkflowExecutionCancelRequested(cancel) => {
            no_step(resolution::What::Cancel(CancelAsked {
                reason: cancel.cause.clone(),
                requested_at: entry.timestamp,
                ..Default::default()
            }))
        }
        // Started, not yet settled: what history holds for a child the run
        // started, by the workflow id it was started under.
        Attributes::ChildWorkflowExecutionStarted(child) => step(
            &child.workflow_id,
            resolution::What::ChildStarted(ChildStarted {
                child_workflow_id: child.workflow_id.clone(),
                child_run_id: child.execution_id.clone(),
                ..Default::default()
            }),
        ),
        Attributes::ChildWorkflowExecutionCompleted(child) => child_settled(
            &child.workflow_id,
            &child.execution_id,
            Outcome {
                result: Some(outcome::Result::Value(json_payload(child.result.clone()))),
                end: End::Completed as i32,
                attempts: 0,
                ..Default::default()
            },
        ),
        Attributes::ChildWorkflowExecutionFailed(child) => {
            let (message, error_type, non_retryable) = child
                .failure
                .as_ref()
                .map(|f| (f.message.clone(), f.failure_type.clone(), f.non_retryable))
                .unwrap_or_else(|| {
                    (
                        "Child workflow failed".to_string(),
                        "ChildWorkflowFailed".to_string(),
                        false,
                    )
                });
            child_settled(
                &child.workflow_id,
                &child.execution_id,
                ended(
                    End::Failed,
                    FailureCode::Application,
                    message,
                    error_type,
                    non_retryable,
                ),
            )
        }
        Attributes::ChildWorkflowExecutionCanceled(child) => child_settled(
            &child.workflow_id,
            &child.execution_id,
            ended(
                End::Cancelled,
                FailureCode::Cancelled,
                "Child workflow was canceled".to_string(),
                String::new(),
                false,
            ),
        ),
        // The message is the reason given for the termination, empty when
        // none was: each SDK words the failure its own way around it.
        Attributes::ChildWorkflowExecutionTerminated(child) => child_settled(
            &child.workflow_id,
            &child.execution_id,
            ended(
                End::Terminated,
                FailureCode::Terminated,
                child.reason.clone(),
                String::new(),
                false,
            ),
        ),
        Attributes::ChildWorkflowExecutionTimedOut(child) => child_settled(
            &child.workflow_id,
            &child.execution_id,
            ended(
                End::TimedOut,
                FailureCode::TimedOut,
                "Child workflow timed out".to_string(),
                String::new(),
                false,
            ),
        ),
        _ => return None,
    })
}

/// A settled child, whose step the run recorded by the child's workflow id.
fn child_settled(workflow_id: &str, run_id: &str, outcome: Outcome) -> (String, resolution::What) {
    (
        workflow_id.to_string(),
        resolution::What::Child(ChildSettled {
            child_workflow_id: workflow_id.to_string(),
            child_run_id: run_id.to_string(),
            outcome: Some(outcome),
            ..Default::default()
        }),
    )
}

fn ended(
    end: End,
    code: FailureCode,
    message: String,
    error_type: String,
    non_retryable: bool,
) -> Outcome {
    Outcome {
        result: Some(outcome::Result::Failure(Failure {
            message,
            error_type,
            non_retryable,
            code: code as i32,
            details: Vec::new(),
            ..Default::default()
        })),
        end: end as i32,
        attempts: 0,
        ..Default::default()
    }
}

fn attempts(execution_attempt: i32) -> u32 {
    u32::try_from(execution_attempt).unwrap_or(0)
}

/// Bytes the engine holds as JSON, as a payload saying so.
fn json_payload(data: Vec<u8>) -> Payload {
    Payload {
        data,
        metadata: [("encoding".to_string(), b"json".to_vec())].into(),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::WorkflowExecution;
    use orcher_proto::orcher::v1::{
        Failure as WireFailure, QueryRequest, StepCompletedEventAttributes,
        TimerFiredEventAttributes, WorkflowExecutionCancelRequestedEventAttributes,
        WorkflowExecutionStartedEventAttributes,
    };

    fn at(ms: i64) -> Option<Timestamp> {
        Some(Timestamp {
            seconds: ms / 1000,
            nanos: ((ms % 1000) * 1_000_000) as i32,
        })
    }

    fn entry(id: i64, ms: i64, entry_type: EntryType, attributes: Attributes) -> JournalEntry {
        JournalEntry {
            entry_id: id,
            timestamp: at(ms),
            entry_type: entry_type as i32,
            attributes: Some(attributes),
            ..Default::default()
        }
    }

    fn task(journal: Vec<JournalEntry>) -> WorkflowExecutionTask {
        WorkflowExecutionTask {
            execution: WorkflowExecution::new("3f2a9c1e-engine-id", "run-1"),
            client_workflow_id: "order-7".into(),
            workflow_type: "checkout".into(),
            task_queue: "orders".into(),
            input: serde_json::json!({"n": 1}),
            journal,
            started_event_id: 1,
            previous_started_event_id: 0,
            attempt: 1,
            task_token: b"act-1".to_vec(),
            stream_entry_id: None,
            queries: vec![],
            updates: vec![],
            step_ids: None,
            history_lineage: String::new(),
            journal_extended: false,
        }
    }

    fn started(ms: i64) -> JournalEntry {
        entry(
            1,
            ms,
            EntryType::WorkflowExecutionStarted,
            Attributes::WorkflowExecutionStarted(WorkflowExecutionStartedEventAttributes::default()),
        )
    }

    /// A child the run started is resolved as started, under the id history
    /// holds for it, before it settles: code that started it without naming
    /// it keeps that id while it still runs.
    #[test]
    fn a_child_still_running_is_resolved_as_started() {
        use orcher_proto::orcher::v1::ChildWorkflowExecutionStartedEventAttributes;
        let journal = vec![
            started(1_000),
            entry(
                2,
                2_000,
                EntryType::ChildWorkflowExecutionStarted,
                Attributes::ChildWorkflowExecutionStarted(
                    ChildWorkflowExecutionStartedEventAttributes {
                        workflow_id: "child_1".into(),
                        execution_id: "run-9".into(),
                        workflow_type: "ship".into(),
                        ..Default::default()
                    },
                ),
            ),
        ];
        let activation = resolve(&task(journal), "default");
        let child = &activation.resolutions[1];
        assert_eq!(child.step_id, "child_1");
        assert_eq!(child.at, at(2_000));
        let Some(resolution::What::ChildStarted(started)) = &child.what else {
            panic!("{:?}", child.what);
        };
        assert_eq!(
            (
                started.child_workflow_id.as_str(),
                started.child_run_id.as_str()
            ),
            ("child_1", "run-9")
        );
    }

    /// A terminated child carries the reason it was terminated for, which
    /// each SDK words its own failure around.
    #[test]
    fn a_terminated_child_carries_its_reason() {
        use orcher_proto::orcher::v1::ChildWorkflowExecutionTerminatedEventAttributes;
        let journal = vec![
            started(1_000),
            entry(
                2,
                2_000,
                EntryType::ChildWorkflowExecutionTerminated,
                Attributes::ChildWorkflowExecutionTerminated(
                    ChildWorkflowExecutionTerminatedEventAttributes {
                        workflow_id: "child_1".into(),
                        reason: "operator stopped it".into(),
                        ..Default::default()
                    },
                ),
            ),
        ];
        let activation = resolve(&task(journal), "default");
        let Some(resolution::What::Child(child)) = &activation.resolutions[1].what else {
            panic!("{:?}", activation.resolutions[1]);
        };
        let outcome = child.outcome.as_ref().unwrap();
        assert_eq!(outcome.end, End::Terminated as i32);
        let Some(outcome::Result::Failure(failure)) = &outcome.result else {
            panic!("{outcome:?}");
        };
        assert_eq!(failure.message, "operator stopped it");
    }

    /// The engine appends step results after the rest of the journal. A cancel
    /// request recorded before a step finished is observed before it.
    #[test]
    fn outcomes_are_observed_in_recorded_order_not_journal_position() {
        let journal = vec![
            started(1_000),
            entry(
                2,
                3_000,
                EntryType::WorkflowExecutionCancelRequested,
                Attributes::WorkflowExecutionCancelRequested(
                    WorkflowExecutionCancelRequestedEventAttributes {
                        cause: "user".into(),
                        ..Default::default()
                    },
                ),
            ),
            // Appended after the cancel, recorded before it.
            entry(
                3,
                2_000,
                EntryType::StepCompleted,
                Attributes::StepCompleted(StepCompletedEventAttributes {
                    step_name: "charge_0".into(),
                    result: b"\"ok\"".to_vec(),
                    execution_attempt: 1,
                    ..Default::default()
                }),
            ),
        ];
        let activation = resolve(&task(journal), "default");
        let kinds: Vec<&str> = activation
            .resolutions
            .iter()
            .map(|r| match r.what.as_ref().unwrap() {
                resolution::What::Started(_) => "started",
                resolution::What::Step(_) => "step",
                resolution::What::Cancel(_) => "cancel",
                _ => "other",
            })
            .collect();
        assert_eq!(kinds, ["started", "step", "cancel"]);
        assert_eq!(activation.resolutions[1].step_id, "charge_0");
        assert_eq!(activation.resolutions[1].at, at(2_000));
    }

    /// A journal of a run whose task `charge_0` failed and that was asked to
    /// cancel: the failure is entry `step_id` recorded at `step_us` and the
    /// request entry `cancel_id` recorded at `cancel_us` (microseconds).
    fn failure_and_cancel(
        step_id: i64,
        step_us: i64,
        cancel_id: i64,
        cancel_us: i64,
    ) -> Vec<JournalEntry> {
        let at_us = |us: i64| {
            Some(Timestamp {
                seconds: us / 1_000_000,
                nanos: ((us % 1_000_000) * 1_000) as i32,
            })
        };
        let mut journal = vec![
            started(1_000),
            JournalEntry {
                entry_id: step_id,
                timestamp: at_us(step_us),
                entry_type: EntryType::StepCompleted as i32,
                attributes: Some(Attributes::StepCompleted(StepCompletedEventAttributes {
                    step_name: "charge_0".into(),
                    failure: Some(WireFailure {
                        message: "Task cancelled".into(),
                        failure_type: "Cancelled".into(),
                        non_retryable: true,
                        ..Default::default()
                    }),
                    execution_attempt: 1,
                    ..Default::default()
                })),
                ..Default::default()
            },
            JournalEntry {
                entry_id: cancel_id,
                timestamp: at_us(cancel_us),
                entry_type: EntryType::WorkflowExecutionCancelRequested as i32,
                attributes: Some(Attributes::WorkflowExecutionCancelRequested(
                    WorkflowExecutionCancelRequestedEventAttributes {
                        cause: "user".into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
        ];
        journal.sort_by_key(|entry| entry.entry_id);
        journal
    }

    /// The sequences of the step and of the cancel request, as resolved.
    fn step_and_cancel_sequences(journal: Vec<JournalEntry>) -> (u64, u64) {
        let activation = resolve(&task(journal), "default");
        let find = |want: fn(&resolution::What) -> bool| {
            activation
                .resolutions
                .iter()
                .find(|r| r.what.as_ref().is_some_and(want))
                .map(|r| r.sequence)
                .unwrap()
        };
        (
            find(|w| matches!(w, resolution::What::Step(_))),
            find(|w| matches!(w, resolution::What::Cancel(_))),
        )
    }

    /// Every resolution carries its place in the order the run observes it:
    /// from 1 for the start, one more for each, pending updates last.
    #[test]
    fn each_resolution_carries_its_place_in_the_order() {
        let mut task = task(failure_and_cancel(3, 2_000_000, 2, 3_000_000));
        task.updates = vec![orcher_proto::orcher::v1::UpdateRequest {
            update_id: "u1".into(),
            update_type: "rename".into(),
            ..Default::default()
        }];
        let activation = resolve(&task, "default");
        let sequences: Vec<u64> = activation.resolutions.iter().map(|r| r.sequence).collect();
        assert_eq!(sequences, [1, 2, 3, 4]);
        assert!(matches!(
            activation.resolutions[0].what,
            Some(resolution::What::Started(_))
        ));
        assert!(matches!(
            activation.resolutions[3].what,
            Some(resolution::What::Update(_))
        ));
    }

    /// A task failure and a cancel request recorded in the same millisecond
    /// are ordered by when they were recorded within it, whichever way round
    /// the journal holds them: the sequences say which came first, where
    /// their times in milliseconds tie.
    #[test]
    fn a_failure_and_a_cancel_in_one_millisecond_are_ordered_exactly() {
        // The request first, the failure 300 microseconds later.
        let (step, cancel) =
            step_and_cancel_sequences(failure_and_cancel(3, 2_000_400, 2, 2_000_100));
        assert!(cancel < step, "cancel {cancel}, step {step}");
        let (step, cancel) =
            step_and_cancel_sequences(failure_and_cancel(2, 2_000_400, 3, 2_000_100));
        assert!(cancel < step, "cancel {cancel}, step {step}");
        // The failure first.
        let (step, cancel) =
            step_and_cancel_sequences(failure_and_cancel(3, 2_000_100, 2, 2_000_400));
        assert!(step < cancel, "cancel {cancel}, step {step}");
        let (step, cancel) =
            step_and_cancel_sequences(failure_and_cancel(2, 2_000_100, 3, 2_000_400));
        assert!(step < cancel, "cancel {cancel}, step {step}");
    }

    /// A task failure and a cancel request with identical times are ordered
    /// by journal position, in either order, and never share a sequence.
    #[test]
    fn a_failure_and_a_cancel_at_one_instant_follow_the_journal() {
        let (step, cancel) =
            step_and_cancel_sequences(failure_and_cancel(3, 2_000_000, 2, 2_000_000));
        assert!(cancel < step, "cancel {cancel}, step {step}");
        let (step, cancel) =
            step_and_cancel_sequences(failure_and_cancel(2, 2_000_000, 3, 2_000_000));
        assert!(step < cancel, "cancel {cancel}, step {step}");
    }

    /// A failed step is a Failure in its Outcome, never a marker in a result.
    #[test]
    fn a_failed_step_is_one_failure_shape() {
        let journal = vec![
            started(1_000),
            entry(
                2,
                2_000,
                EntryType::StepCompleted,
                Attributes::StepCompleted(StepCompletedEventAttributes {
                    step_name: "charge_0".into(),
                    failure: Some(WireFailure {
                        message: "card declined".into(),
                        failure_type: "Declined".into(),
                        non_retryable: true,
                        ..Default::default()
                    }),
                    execution_attempt: 3,
                    ..Default::default()
                }),
            ),
        ];
        let activation = resolve(&task(journal), "default");
        let Some(resolution::What::Step(step)) = &activation.resolutions[1].what else {
            panic!("not a step: {:?}", activation.resolutions[1]);
        };
        let outcome = step.outcome.as_ref().unwrap();
        assert_eq!(outcome.end, End::Failed as i32);
        assert_eq!(outcome.attempts, 3);
        let Some(outcome::Result::Failure(failure)) = &outcome.result else {
            panic!("not a failure: {outcome:?}");
        };
        assert_eq!(failure.message, "card declined");
        assert_eq!(failure.error_type, "Declined");
        assert_eq!(failure.code, FailureCode::Application as i32);
        assert!(failure.non_retryable);
    }

    /// A step the engine ended cancelled settles cancelled, with the
    /// cancellation code, so each language raises its cancellation error.
    #[test]
    fn a_cancelled_step_settles_cancelled() {
        let journal = vec![
            started(1_000),
            entry(
                2,
                2_000,
                EntryType::StepCompleted,
                Attributes::StepCompleted(StepCompletedEventAttributes {
                    step_name: "charge_0".into(),
                    failure: Some(WireFailure {
                        message: "Task cancelled by its worker".into(),
                        failure_type: "Cancelled".into(),
                        non_retryable: true,
                        ..Default::default()
                    }),
                    execution_attempt: 1,
                    ..Default::default()
                }),
            ),
        ];
        let activation = resolve(&task(journal), "default");
        let Some(resolution::What::Step(step)) = &activation.resolutions[1].what else {
            panic!("not a step: {:?}", activation.resolutions[1]);
        };
        let outcome = step.outcome.as_ref().unwrap();
        assert_eq!(outcome.end, End::Cancelled as i32);
        let Some(outcome::Result::Failure(failure)) = &outcome.result else {
            panic!("not a failure: {outcome:?}");
        };
        assert_eq!(failure.code, FailureCode::Cancelled as i32);
        assert_eq!(failure.error_type, "Cancelled");
        assert_eq!(failure.message, "Task cancelled by its worker");
        assert!(failure.non_retryable);
    }

    /// A run under the kernel's scheme is told the id its users know it by;
    /// one under an SDK's own scheme keeps the engine's id, which that SDK
    /// may derive its values from.
    #[test]
    fn a_run_under_the_kernel_scheme_is_told_the_id_its_users_know() {
        let mut task = task(vec![started(1_000)]);
        task.step_ids = Some(crate::types::StepIdScheme::Kernel);
        task.history_lineage = "lineage-1".into();
        let activation = resolve(&task, "payments");
        assert_eq!(activation.run.as_ref().unwrap().workflow_id, "order-7");

        task.step_ids = Some(crate::types::StepIdScheme::RustV0);
        let activation = resolve(&task, "payments");
        assert_eq!(
            activation.run.as_ref().unwrap().workflow_id,
            "3f2a9c1e-engine-id"
        );
    }

    #[test]
    fn the_run_starts_first_with_its_input_and_names_its_run() {
        let mut task = task(vec![
            started(1_000),
            entry(
                2,
                4_000,
                EntryType::TimerFired,
                Attributes::TimerFired(TimerFiredEventAttributes {
                    timer_id: "timer_1".into(),
                    ..Default::default()
                }),
            ),
        ]);
        task.queries = vec![QueryRequest {
            query_id: "q1".into(),
            query_type: "status".into(),
            query_args: vec![],
            ..Default::default()
        }];
        let activation = resolve(&task, "payments");

        let run = activation.run.as_ref().unwrap();
        assert_eq!(
            (
                run.workflow_id.as_str(),
                run.run_id.as_str(),
                run.namespace.as_str()
            ),
            ("3f2a9c1e-engine-id", "run-1", "payments"),
            "a run bound to no kernel scheme keeps the engine's id"
        );
        assert_eq!(activation.activation_id, b"act-1");
        let Some(resolution::What::Started(start)) = &activation.resolutions[0].what else {
            panic!("the run does not start first");
        };
        assert_eq!(activation.resolutions[0].at, at(1_000));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&start.input[0].data).unwrap(),
            serde_json::json!({"n": 1})
        );
        assert_eq!(activation.resolutions[1].step_id, "timer_1");
        assert_eq!(activation.queries[0].name, "status");
    }

    /// An update waiting to be applied reaches the language after the
    /// journaled outcomes; the engine journals it only once answered.
    #[test]
    fn a_pending_update_is_delivered_last() {
        let mut task = task(vec![started(1_000)]);
        task.updates = vec![orcher_proto::orcher::v1::UpdateRequest {
            update_id: "u1".into(),
            update_type: "rename".into(),
            args: br#"["new name"]"#.to_vec(),
            ..Default::default()
        }];
        let activation = resolve(&task, "default");
        let last = activation.resolutions.last().unwrap();
        let Some(resolution::What::Update(update)) = &last.what else {
            panic!("the update was not delivered: {:?}", activation.resolutions);
        };
        assert_eq!(
            (update.update_id.as_str(), update.name.as_str()),
            ("u1", "rename")
        );
        assert_eq!(update.args[0].data, br#"["new name"]"#);
        assert!(last.at.is_none() && !last.replaying);
    }
    /// The outcomes at or before the entry the last applied activation read
    /// to are marked replaying, by journal position, whatever their place in
    /// the order the run observes them; pending updates never are.
    #[test]
    fn outcomes_the_run_observed_before_are_replaying() {
        let step = |id: i64, ms: i64, name: &str| {
            entry(
                id,
                ms,
                EntryType::StepCompleted,
                Attributes::StepCompleted(StepCompletedEventAttributes {
                    step_name: name.into(),
                    result: b"null".to_vec(),
                    execution_attempt: 1,
                    ..Default::default()
                }),
            )
        };
        let journal = vec![
            started(1_000),
            step(2, 2_000, "a_0"),
            step(3, 3_000, "b_0"),
            // Recorded before b_0, appended after it, and after the last
            // applied activation read to entry 3.
            step(4, 2_500, "c_0"),
        ];
        let mut task = task(journal);
        task.previous_started_event_id = 3;
        task.updates = vec![orcher_proto::orcher::v1::UpdateRequest {
            update_id: "u1".into(),
            update_type: "rename".into(),
            ..Default::default()
        }];
        let activation = resolve(&task, "default");
        let marks: Vec<(String, bool)> = activation
            .resolutions
            .iter()
            .map(|r| {
                let name = match r.what.as_ref().unwrap() {
                    resolution::What::Started(_) => "started".to_string(),
                    resolution::What::Update(_) => "update".to_string(),
                    _ => r.step_id.clone(),
                };
                (name, r.replaying)
            })
            .collect();
        let expected = [
            ("started", true),
            ("a_0", true),
            ("c_0", false),
            ("b_0", true),
            ("update", false),
        ];
        assert_eq!(
            marks,
            expected.map(|(name, replaying)| (name.to_string(), replaying))
        );

        // An engine that reports no position, or a run's first activation:
        // nothing is marked.
        task.previous_started_event_id = 0;
        let activation = resolve(&task, "default");
        assert!(activation.resolutions.iter().all(|r| !r.replaying));
    }

    /// The activation names every marker the history holds and every step it
    /// records, open ones included, each once, by the key its outcome uses.
    #[test]
    fn an_activation_carries_the_runs_markers_and_recorded_steps() {
        use orcher_proto::orcher::v1::{
            ChildWorkflowExecutionStartedEventAttributes, PatchRecordedEventAttributes,
            TaskScheduledEventAttributes, TimerStartedEventAttributes,
        };
        let marker = |id: i64, patch: &str| {
            entry(
                id,
                id,
                EntryType::PatchRecorded,
                Attributes::PatchRecorded(PatchRecordedEventAttributes {
                    patch_id: patch.into(),
                    ..Default::default()
                }),
            )
        };
        let journal = vec![
            started(1),
            entry(
                2,
                2,
                EntryType::TaskScheduled,
                Attributes::TaskScheduled(TaskScheduledEventAttributes {
                    task_id: "task-0".into(),
                    task_type: "charge".into(),
                    ..Default::default()
                }),
            ),
            // The task's result names the same step: it is not counted twice.
            entry(
                3,
                3,
                EntryType::StepCompleted,
                Attributes::StepCompleted(StepCompletedEventAttributes {
                    step_name: "task-0".into(),
                    step_type: StepType::Task as i32,
                    ..Default::default()
                }),
            ),
            marker(4, "v2"),
            entry(
                5,
                5,
                EntryType::StepCompleted,
                Attributes::StepCompleted(StepCompletedEventAttributes {
                    step_name: "value-1".into(),
                    step_type: StepType::Closure as i32,
                    ..Default::default()
                }),
            ),
            entry(
                6,
                6,
                EntryType::TimerStarted,
                Attributes::TimerStarted(TimerStartedEventAttributes {
                    timer_id: "timer-2".into(),
                    ..Default::default()
                }),
            ),
            entry(
                7,
                7,
                EntryType::ChildWorkflowExecutionStarted,
                Attributes::ChildWorkflowExecutionStarted(
                    ChildWorkflowExecutionStartedEventAttributes {
                        workflow_id: "lineage-1-child-3".into(),
                        ..Default::default()
                    },
                ),
            ),
            marker(8, "v2"),
            marker(9, "fraud-check"),
        ];
        let activation = resolve(&task(journal), "default");
        assert_eq!(activation.recorded_patches, vec!["v2", "fraud-check"]);
        assert_eq!(
            activation.recorded_steps,
            vec!["task-0", "value-1", "timer-2", "lineage-1-child-3"]
        );
    }
}
