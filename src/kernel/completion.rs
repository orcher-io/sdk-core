//! An activation's result, from the kernel protocol back to what the workflow
//! driver sends the engine.
//!
//! The language SDK answers a [`RunActivation`](crate::proto::kernel::v1::RunActivation)
//! with a [`RunActivationResult`]: every durable call the run's code made, in
//! issue order, satisfied ones marked. [`execution_result`] turns that into the
//! [`ExecutionResult`] the driver checks for determinism and sends on:
//!
//! - **Every call to a step** (a task, a timer, a child), satisfied or not,
//!   is a step the code reached, which the determinism check compares, in
//!   order, with history.
//! - **Satisfied calls** send nothing; **new calls** become commands for the
//!   engine.
//! - **Query and update answers** pass through.
//! - **A workflow failure** fails the run. The calls the code made before it
//!   failed, when the SDK says what they were, are steps reached like a
//!   completing activation's, so code that fails after leaving a recorded
//!   step behind is held rather than failed; none of them is sent.
//! - **A protocol error** (the SDK could not process the activation) is
//!   [`Error::Protocol`], which hands the activation back rather than failing
//!   the run.
//!
//! **Step ids.** A run bound to a legacy step-id scheme keeps the ids its SDK
//! supplies, in the command's own fields (a task's id, a timer's id, a child's
//! workflow id) or in `Command.step_id`; the conversion is one to one, so the
//! engine receives exactly what the SDK sent before the kernel protocol. A
//! run bound to the kernel's own scheme gets its ids from the kernel
//! ([`super::step_ids`]): every step's from its kind and call sequence, and a
//! child started without a workflow id one from the run's history lineage. An
//! SDK that supplies an id there must supply the kernel's; any other is
//! refused rather than sent, since history written under it would not replay.

use std::time::Duration;

use super::RunBinding;
use crate::error::{Error, Result};
use crate::payload::Payload;
use crate::proto::kernel::v1::{
    command, query_answer, run_activation_result, update_answer, Command as KernelCommand,
    FailureCode, OrphanPolicy as KernelOrphanPolicy, Outcome, Payload as KernelPayload,
    RetryPolicy, RunActivationResult,
};
use crate::proto::prost_types;
use crate::protocol::result::{
    AnsweredCall, AnsweredKind, CancelChildWorkflowCommand, CancelTimerCommand,
    CancelWorkflowCommand, Command, CompleteWorkflowCommand, ExecutionError, ExecutionResult,
    FailWorkflowCommand, OrphanPolicy, QueryResponse, QueryResult, RecordPatchCommand,
    RecordStepResultCommand, RestartFreshCommand, ScheduleTaskCommand, SendEventCommand,
    StartChildWorkflowCommand, StartTimerCommand, StepFailure, TaskRetryPolicy, UpdateResponse,
    UpdateResult, WaitForEventCommand, WorkflowRetryPolicy,
};

/// How long a task attempt may run when the command does not say.
pub const DEFAULT_TASK_TIMEOUT: Duration = Duration::from_secs(300);

/// The default delay before a task's first retry, for a retry policy that
/// leaves it unset; the same for every SDK. A policy's attempts have no
/// default: 0 is unlimited, as the engine reads it.
pub const DEFAULT_RETRY_FIRST_DELAY: Duration = Duration::from_secs(1);
/// The default longest delay between retries; see [`DEFAULT_RETRY_FIRST_DELAY`].
pub const DEFAULT_RETRY_MAX_DELAY: Duration = Duration::from_secs(60);
/// The default factor a retry delay grows by; also taken by a factor of zero
/// or less, which is no factor at all. See [`DEFAULT_RETRY_FIRST_DELAY`].
pub const DEFAULT_RETRY_MULTIPLIER: f64 = 2.0;

/// The step type a recorded value is journaled under (`StepType::Closure`).
const CLOSURE_STEP: i32 = 2;

/// Turns the language SDK's answer to an activation of the run `run` names
/// into the result the workflow driver checks and sends.
///
/// # Errors
///
/// Returns [`Error::Protocol`] when the SDK reported it could not process the
/// activation, or answered with something the kernel cannot carry (no
/// outcome, a command of no kind, a command the engine does not take yet, a
/// step id other than the kernel's for a run under the kernel's scheme, two
/// steps that share an id).
pub(crate) fn execution_result(
    run: &RunBinding,
    mut answer: RunActivationResult,
) -> Result<ExecutionResult> {
    if run.kernel_assigns() {
        if let Some(run_activation_result::Outcome::Commands(commands)) = &mut answer.outcome {
            assign_step_ids(&mut commands.commands, &run.history_lineage)?;
        }
        if let Some(calls) = &mut answer.calls_before_failure {
            assign_step_ids(&mut calls.commands, &run.history_lineage)?;
        }
    }
    if let Some(run_activation_result::Outcome::Commands(commands)) = &mut answer.outcome {
        check_patches(run, &mut commands.commands)?;
    }
    if let Some(calls) = &mut answer.calls_before_failure {
        check_patches(run, &mut calls.commands)?;
    }
    let run_id = run.run_id.as_str();
    let mut result =
        match answer.outcome {
            Some(run_activation_result::Outcome::Commands(commands)) => {
                let reached = reached_steps(&commands.commands);
                let answered = answered_calls(&commands.commands);
                // Satisfied calls send nothing; new calls become commands.
                let issued = commands
                    .commands
                    .into_iter()
                    .filter(|command| !command.satisfied)
                    .map(engine_command)
                    .collect::<Result<Vec<_>>>()?;
                let mut result = ExecutionResult::success(run_id.to_string(), issued);
                result.set_reached_steps(reached);
                result.answered_calls = answered;
                result
            }
            Some(run_activation_result::Outcome::WorkflowFailed(failure)) => {
                // Code that no longer replays its history is reported as such,
                // so the engine holds the run instead of failing it as code.
                let error = if failure.code == FailureCode::NonDeterminism as i32 {
                    ExecutionError::non_determinism(failure.message, None)
                } else {
                    ExecutionError::workflow_error(failure.message, !failure.non_retryable)
                };
                let mut result = ExecutionResult::failed(run_id.to_string(), error);
                // The calls the code made before it failed are only checked,
                // never sent: the steps they reached are held to history as a
                // completing activation's are. An SDK that does not say what
                // calls the code made leaves the failure unchecked.
                if let Some(calls) = &answer.calls_before_failure {
                    result.set_reached_steps(reached_steps(&calls.commands));
                    result.answered_calls = answered_calls(&calls.commands);
                }
                result
            }
            Some(run_activation_result::Outcome::ProtocolError(error)) => {
                return Err(Error::Protocol(error.message));
            }
            None => return Err(Error::Protocol(
                "an activation result must carry commands, a workflow failure or a protocol error"
                    .to_string(),
            )),
        };
    result.query_responses = answer
        .queries
        .into_iter()
        .map(|answer| QueryResponse {
            query_id: answer.query_id,
            result: match answer.answer {
                Some(query_answer::Answer::Value(value)) => QueryResult::Success {
                    output: payload(value),
                },
                Some(query_answer::Answer::Failure(failure)) => QueryResult::Failed {
                    message: failure.message,
                    details: None,
                },
                None => QueryResult::Failed {
                    message: "the query handler gave no answer".to_string(),
                    details: None,
                },
            },
        })
        .collect();
    result.update_results = answer
        .updates
        .into_iter()
        .map(|answer| UpdateResponse {
            update_id: answer.update_id,
            result: match answer.answer {
                Some(update_answer::Answer::Value(value)) => UpdateResult::Completed {
                    output: payload(value),
                },
                Some(update_answer::Answer::Rejected(failure)) => UpdateResult::Rejected {
                    error_type: named(failure.error_type),
                    message: failure.message,
                },
                Some(update_answer::Answer::Failed(failure)) => UpdateResult::Failed {
                    error_type: named(failure.error_type),
                    message: failure.message,
                    details: None,
                },
                None => UpdateResult::Failed {
                    message: "the update handler gave no answer".to_string(),
                    error_type: None,
                    details: None,
                },
            },
        })
        .collect();
    Ok(result)
}

/// Gives every call the ids the kernel's scheme assigns it, for a run whose
/// history lineage is `lineage`: each step's from its kind and call sequence,
/// and a child started without a workflow id one from the lineage.
fn assign_step_ids(calls: &mut [KernelCommand], lineage: &str) -> Result<()> {
    for call in &mut *calls {
        let seq = call.seq;
        let Some(what) = call.what.as_mut() else {
            continue;
        };
        if let command::What::StartChild(child) = what {
            if child.workflow_id.is_empty() {
                // Every run's children would share the ids made from no
                // lineage. The engine binds one with the scheme, so this is
                // an engine that did not.
                if lineage.is_empty() {
                    return Err(Error::Protocol(format!(
                        "call {seq} starts a child without a workflow id, but the run has no \
                         history lineage to derive one from"
                    )));
                }
                child.workflow_id = super::step_ids::default_child_workflow_id(lineage, seq);
            }
        }
        let Some(id) = super::step_ids::step_id(what, seq) else {
            continue;
        };
        if !call.step_id.is_empty() && call.step_id != id {
            return Err(Error::Protocol(format!(
                "call {seq} carries step id {:?}, but the run is under the kernel's step-id \
                 scheme, which assigns it {id:?}: an SDK supplies ids only for a run under its \
                 own scheme",
                call.step_id
            )));
        }
        call.step_id = id;
    }
    refuse_shared_step_ids(calls)
}

/// Refuses calls of which two make steps with one id.
///
/// The engine keeps one step for each id, so the second would be dropped
/// without a word: two sends with one id deliver one event. Under the kernel's
/// scheme that is an SDK that gave two calls one sequence number. A new call
/// that takes the number of one answered from history is refused too.
///
/// A child answered from history is the exception: it is known by its
/// workflow id, so an SDK may give it no number, and it sends nothing.
fn refuse_shared_step_ids(calls: &[KernelCommand]) -> Result<()> {
    let mut seen = std::collections::HashSet::new();
    for call in calls {
        let Some(what) = call.what.as_ref() else {
            continue;
        };
        if call.satisfied && matches!(what, command::What::StartChild(_)) {
            continue;
        }
        if super::step_ids::step_id(what, call.seq).is_none() {
            continue;
        }
        if !seen.insert(call.step_id.as_str()) {
            return Err(Error::Protocol(format!(
                "two calls in one answer make the step {:?}, so the engine would keep only the \
                 first: every call that makes a step needs a sequence number of its own",
                call.step_id
            )));
        }
    }
    Ok(())
}

/// Holds every `patched` answer among `calls` to the rule
/// (`docs/workflow-versioning.md`, Patches), and leaves unsatisfied only the
/// answers that record a new marker.
///
/// A patch answers true when the run's history holds its marker. Otherwise it
/// answers false while the code has not yet issued every step history
/// records (the run passed this point on code without the patch), and true
/// once it has (new work takes the new path, and a marker is recorded).
/// An id answered again in one activation repeats its first answer.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for an answer the rule does not give: that is
/// the SDK's mistake, not the code's, so the run is released, not held.
fn check_patches(run: &RunBinding, calls: &mut [KernelCommand]) -> Result<()> {
    // Most answers ask no `patched`: nothing to check, whatever their
    // length.
    if !calls
        .iter()
        .any(|call| matches!(call.what, Some(command::What::Patch(_))))
    {
        return Ok(());
    }
    let mut issued = std::collections::HashSet::new();
    let mut answered: Vec<(String, bool)> = Vec::new();
    for call in calls {
        let Some(what) = call.what.as_ref() else {
            continue;
        };
        let patch = match what {
            command::What::Patch(patch) => patch,
            command::What::StartChild(child) => {
                issued.insert(child.workflow_id.clone());
                continue;
            }
            _ => {
                if !call.step_id.is_empty() {
                    issued.insert(call.step_id.clone());
                }
                continue;
            }
        };
        let id = patch.patch_id.as_str();
        if id.is_empty() {
            return Err(Error::Protocol(format!(
                "call {} answers patched() for no patch id",
                call.seq
            )));
        }
        let recorded = run.recorded_patches.iter().any(|p| p == id);
        let expected = match answered.iter().find(|(p, _)| p == id) {
            Some((_, first)) => *first,
            None => recorded || run.recorded_steps.iter().all(|s| issued.contains(s)),
        };
        if patch.taken != expected {
            let why = if recorded {
                "its history holds the patch's marker".to_string()
            } else if expected {
                "the code had issued every step its history records".to_string()
            } else {
                let ahead = run
                    .recorded_steps
                    .iter()
                    .find(|s| !issued.contains(*s))
                    .cloned()
                    .unwrap_or_default();
                format!("its history records step {ahead:?} after this point")
            };
            return Err(Error::Protocol(format!(
                "patched({id:?}) answered {}, but the rule answers {expected} for this run: {why}",
                patch.taken
            )));
        }
        let first = !answered.iter().any(|(p, _)| p == id);
        if first {
            answered.push((id.to_string(), expected));
        }
        // Only a first answer that took the patch, with no marker in history
        // yet, records one.
        call.satisfied = !(first && expected && !recorded);
    }
    Ok(())
}

/// Every step the calls reached, in issue order. A call to a step is a step
/// reached, answered from history or not: a step still open in history is
/// sent again, and the determinism check compares the order of all of them
/// with the journal's.
fn reached_steps(calls: &[KernelCommand]) -> Vec<String> {
    calls.iter().filter_map(reached_step).collect()
}

/// The step a call reached, as the determinism check names it: a
/// task's, a timer's or a child's id. Recorded values and waits are not
/// steps the check compares.
fn reached_step(command: &KernelCommand) -> Option<String> {
    match command.what.as_ref()? {
        command::What::RunTask(_) | command::What::StartTimer(_) => {
            Some(command.step_id.clone()).filter(|id| !id.is_empty())
        }
        command::What::StartChild(child) => {
            Some(child.workflow_id.clone()).filter(|id| !id.is_empty())
        }
        _ => None,
    }
}

/// What each call answered from history said it was for; see
/// [`AnsweredCall`]. A satisfied call carries no payloads, but it does say
/// what it called: the determinism check holds that to the journal, so code
/// that now calls other work where a recorded step stood is not handed that
/// step's outcome.
fn answered_calls(calls: &[KernelCommand]) -> Vec<AnsweredCall> {
    calls
        .iter()
        .filter(|call| call.satisfied)
        .filter_map(|call| {
            let said = |text: &str| Some(text.to_string()).filter(|text| !text.is_empty());
            let (kind, step_id, work_type, length) = match call.what.as_ref()? {
                command::What::RunTask(task) => (
                    AnsweredKind::Task,
                    &call.step_id,
                    said(&task.task_type),
                    None,
                ),
                command::What::StartTimer(timer) => (
                    AnsweredKind::Timer,
                    &call.step_id,
                    None,
                    timer.duration.map(duration),
                ),
                command::What::StartChild(child) => (
                    AnsweredKind::Child,
                    &child.workflow_id,
                    said(&child.workflow_type),
                    None,
                ),
                _ => return None,
            };
            Some(AnsweredCall {
                kind,
                step_id: step_id.clone(),
                work_type,
                duration: length,
            })
            .filter(|call| !call.step_id.is_empty())
        })
        .collect()
}

/// The engine command for a new call.
fn engine_command(command: KernelCommand) -> Result<Command> {
    let seq = u32::try_from(command.seq).unwrap_or(u32::MAX);
    let step_id = command.step_id;
    Ok(match command.what {
        Some(command::What::RunTask(task)) => Command::ScheduleTask(ScheduleTaskCommand {
            sequence: seq,
            task_id: step_id,
            task_type: task.task_type,
            task_queue: task.task_queue,
            input: one_value("a task", task.input)?,
            timeout: task
                .attempt_timeout
                .map(duration)
                .unwrap_or(DEFAULT_TASK_TIMEOUT),
            queue_timeout: task.queue_timeout.map(duration),
            heartbeat_timeout: task.heartbeat_timeout.map(duration),
            retry_policy: task.retry_policy.map(retry_policy),
            headers: task
                .headers
                .into_iter()
                .map(|(name, value)| (name, payload(value)))
                .collect(),
            priority: task.priority,
            rate_limit: task
                .rate_limit
                .filter(|limit| !limit.key.trim().is_empty())
                .map(|limit| crate::protocol::TaskRateLimit::new(limit.key, limit.cost)),
        }),
        Some(command::What::StartTimer(timer)) => Command::StartTimer(StartTimerCommand {
            sequence: seq,
            timer_id: step_id,
            duration: timer.duration.map(duration).unwrap_or_default(),
        }),
        Some(command::What::CancelTimer(cancel)) => Command::CancelTimer(CancelTimerCommand {
            sequence: seq,
            timer_id: cancel.step_id,
        }),
        Some(command::What::StartChild(child)) => {
            Command::StartChildWorkflow(StartChildWorkflowCommand {
                sequence: seq,
                workflow_id: child.workflow_id,
                workflow_type: child.workflow_type,
                task_queue: child.task_queue,
                input: one_value("a child workflow", child.input)?,
                timeout: child.execution_timeout.map(duration),
                orphan_policy: match KernelOrphanPolicy::try_from(child.orphan_policy) {
                    Ok(KernelOrphanPolicy::Terminate) => OrphanPolicy::Terminate,
                    Ok(KernelOrphanPolicy::Abandon) => OrphanPolicy::Abandon,
                    _ => OrphanPolicy::Cancel,
                },
                retry_policy: child.retry_policy.map(workflow_retry_policy),
                priority: child.priority,
                fairness_key: child.fairness_key,
                fairness_weight: child.fairness_weight,
            })
        }
        Some(command::What::CancelChild(cancel)) => {
            Command::CancelChildWorkflow(CancelChildWorkflowCommand {
                workflow_id: cancel.step_id,
                run_id: String::new(),
            })
        }
        Some(command::What::SendEvent(event)) => Command::SendEvent(SendEventCommand {
            workflow_id: event.workflow_id,
            run_id: Some(event.run_id).filter(|id| !id.is_empty()),
            event_name: event.name,
            payload: event
                .payload
                .map(payload)
                .unwrap_or_else(|| Payload::new_data(vec![])),
            headers: event
                .headers
                .into_iter()
                .map(|(name, value)| (name, payload(value)))
                .collect(),
            step_id: Some(step_id).filter(|id| !id.is_empty()),
        }),
        Some(command::What::RecordValue(record)) => {
            let (result, failure, attempts) = recorded(record.outcome);
            Command::RecordStepResult(RecordStepResultCommand {
                step_name: step_id,
                step_type: CLOSURE_STEP,
                result,
                failure,
                execution_attempt: attempts,
            })
        }
        Some(command::What::Patch(patch)) => Command::RecordPatch(RecordPatchCommand {
            patch_id: patch.patch_id,
        }),
        Some(command::What::AwaitEvent(wait)) => Command::WaitForEvent(WaitForEventCommand {
            step_id,
            event_name: wait.name,
            timeout_ms: wait.timeout.map(|t| duration(t).as_millis() as i64),
        }),
        Some(command::What::CompleteRun(complete)) => {
            Command::CompleteWorkflow(CompleteWorkflowCommand {
                result: complete
                    .result
                    .map(payload)
                    .unwrap_or_else(|| Payload::new_data(vec![])),
            })
        }
        Some(command::What::FailRun(fail)) => {
            let failure = fail.failure.unwrap_or_default();
            Command::FailWorkflow(FailWorkflowCommand {
                message: failure.message,
                details: (!failure.details.is_empty()).then(|| Payload::new_data(failure.details)),
                error_type: failure.error_type,
            })
        }
        Some(command::What::EndCancelled(cancelled)) => {
            Command::CancelWorkflowExecution(CancelWorkflowCommand {
                details: (!cancelled.details.is_empty())
                    .then(|| Payload::new_data(cancelled.details.into_bytes())),
            })
        }
        Some(command::What::RestartFresh(restart)) => Command::RestartFresh(RestartFreshCommand {
            workflow_type: restart.workflow_type,
            input: one_value("a restart-fresh", restart.input)?,
            task_queue: Some(restart.task_queue).filter(|queue| !queue.is_empty()),
            timeout: restart.execution_timeout.map(duration),
            // Unset: the fresh run keeps the policy of the run it replaces.
            retry_policy: restart.retry_policy.map(workflow_retry_policy),
        }),
        Some(command::What::UpsertLabels(_)) => {
            return Err(Error::Protocol(
                "setting labels from a workflow is not supported by the engine yet".to_string(),
            ))
        }
        None => return Err(Error::Protocol("a command of no kind".to_string())),
    })
}

/// The arguments a call's `input` carries, as the engine stores them: one
/// value at most. Several parameters are the SDK's to bind from that one
/// value, as every SDK does; several payloads are refused, as a protocol
/// error, rather than joined into one value nothing could read back.
fn one_value(call: &str, input: Vec<KernelPayload>) -> Result<Vec<Payload>> {
    if input.len() > 1 {
        return Err(Error::Protocol(format!(
            "{call} was given {} argument payloads; a call carries one value, from which the \
             SDK binds the function's parameters",
            input.len()
        )));
    }
    Ok(input.into_iter().map(payload).collect())
}

/// A recorded value's result, failure and attempts, as a step result.
fn recorded(outcome: Option<Outcome>) -> (Vec<u8>, Option<StepFailure>, i32) {
    use crate::proto::kernel::v1::outcome::Result as Recorded;
    let Some(outcome) = outcome else {
        return (vec![], None, 1);
    };
    let attempts = i32::try_from(outcome.attempts.max(1)).unwrap_or(1);
    match outcome.result {
        Some(Recorded::Value(value)) => (value.data, None, attempts),
        Some(Recorded::Failure(failure)) => (
            vec![],
            Some(StepFailure {
                message: failure.message,
                stack_trace: String::new(),
                source: String::new(),
                failure_type: failure.error_type,
            }),
            attempts,
        ),
        None => (vec![], None, attempts),
    }
}

/// A workflow's retry policy, its unset fields left unset: the engine fills
/// them with its defaults for workflow retries, which are not the task
/// defaults above.
fn workflow_retry_policy(policy: RetryPolicy) -> WorkflowRetryPolicy {
    WorkflowRetryPolicy {
        max_attempts: policy.max_attempts,
        initial_interval: policy.first_delay.map(duration),
        max_interval: policy.max_delay.map(duration),
        backoff_coefficient: policy.delay_multiplier,
        non_retryable_errors: policy.never_retry_types,
    }
}

/// A retry policy, with the kernel's defaults for the fields left unset.
fn retry_policy(policy: RetryPolicy) -> TaskRetryPolicy {
    TaskRetryPolicy {
        // 0 is unlimited, as the engine reads it: the SDK sent the policy, so
        // it is passed on as given. A policy left out takes the defaults.
        max_attempts: policy.max_attempts,
        initial_interval: policy
            .first_delay
            .map(duration)
            .unwrap_or(DEFAULT_RETRY_FIRST_DELAY),
        max_interval: policy
            .max_delay
            .map(duration)
            .unwrap_or(DEFAULT_RETRY_MAX_DELAY),
        backoff_coefficient: if policy.delay_multiplier > 0.0 {
            policy.delay_multiplier
        } else {
            DEFAULT_RETRY_MULTIPLIER
        },
        non_retryable_errors: policy.never_retry_types,
    }
}

fn payload(payload: KernelPayload) -> Payload {
    Payload {
        data: payload.data,
        metadata: payload.metadata.into_iter().collect(),
    }
}

fn duration(d: prost_types::Duration) -> Duration {
    Duration::from_secs(u64::try_from(d.seconds).unwrap_or(0))
        + Duration::from_nanos(u64::try_from(d.nanos).unwrap_or(0))
}

/// An error type the code named; `None` for the empty one it sends when it
/// named none.
fn named(error_type: String) -> Option<String> {
    Some(error_type).filter(|kind| !kind.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::kernel::v1::{
        outcome, AwaitEvent, CancelTimer, Commands, CompleteRun, Failure, ProtocolError,
        QueryAnswer, RecordValue, RunTask, StartChild, StartTimer, UpdateAnswer, UpsertLabels,
    };

    /// The answer for run `run_id`, whose SDK supplies its step ids.
    fn execution_result(run_id: &str, answer: RunActivationResult) -> Result<ExecutionResult> {
        super::execution_result(&RunBinding::sdk_ids(run_id), answer)
    }

    fn call(seq: u64, satisfied: bool, step_id: &str, what: command::What) -> KernelCommand {
        KernelCommand {
            seq,
            satisfied,
            step_id: step_id.into(),
            what: Some(what),
            ..Default::default()
        }
    }

    fn json(data: &str) -> KernelPayload {
        KernelPayload {
            data: data.as_bytes().to_vec(),
            metadata: [("encoding".to_string(), b"json".to_vec())].into(),
            ..Default::default()
        }
    }

    fn answered(commands: Vec<KernelCommand>) -> RunActivationResult {
        RunActivationResult {
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands,
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn seconds(s: i64) -> Option<prost_types::Duration> {
        Some(prost_types::Duration {
            seconds: s,
            nanos: 0,
        })
    }

    /// Every call to a step is a step the code reached, in order, answered
    /// from history or not. Answered calls send nothing; new calls become
    /// commands, with the ids the SDK supplied.
    #[test]
    fn every_step_call_is_reached_and_new_ones_are_commands() {
        let result = execution_result(
            "run-1",
            answered(vec![
                call(
                    0,
                    true,
                    "charge_0",
                    command::What::RunTask(RunTask::default()),
                ),
                call(
                    1,
                    true,
                    "timer_1",
                    command::What::StartTimer(StartTimer::default()),
                ),
                call(
                    2,
                    true,
                    "",
                    command::What::StartChild(StartChild {
                        workflow_id: "order-7-child-2".into(),
                        ..Default::default()
                    }),
                ),
                call(
                    3,
                    true,
                    "note_3",
                    command::What::RecordValue(RecordValue::default()),
                ),
                call(
                    4,
                    false,
                    "ship_4",
                    command::What::RunTask(RunTask {
                        task_type: "ship".into(),
                        input: vec![json(r#"{"to":"home"}"#)],
                        priority: 9,
                        ..Default::default()
                    }),
                ),
            ]),
        )
        .unwrap();
        assert!(result.successful);
        assert_eq!(
            result.reached_steps.as_deref(),
            Some(
                &[
                    "charge_0".to_string(),
                    "timer_1".into(),
                    "order-7-child-2".into(),
                    "ship_4".into()
                ][..]
            )
        );
        assert_eq!(result.commands.len(), 1);
        let Command::ScheduleTask(task) = &result.commands[0] else {
            panic!("{:?}", result.commands[0]);
        };
        assert_eq!(
            (task.task_id.as_str(), task.task_type.as_str()),
            ("ship_4", "ship")
        );
        assert_eq!(task.sequence, 4);
        assert_eq!(task.input[0].data, br#"{"to":"home"}"#);
        assert_eq!(task.timeout, DEFAULT_TASK_TIMEOUT);
        assert!(task.retry_policy.is_none());
        assert_eq!(task.priority, 9, "the task's priority was dropped");
    }

    /// A retry policy's unset delays take the kernel's defaults, the same
    /// for every SDK; its attempts are passed on as given, where 0 is
    /// unlimited, as the engine reads it.
    #[test]
    fn unset_retry_delays_take_the_kernels_defaults_and_attempts_pass_through() {
        let result = execution_result(
            "run-1",
            answered(vec![call(
                0,
                false,
                "charge_0",
                command::What::RunTask(RunTask {
                    task_type: "charge".into(),
                    retry_policy: Some(RetryPolicy {
                        max_delay: seconds(10),
                        never_retry_types: vec!["Declined".into()],
                        ..Default::default()
                    }),
                    attempt_timeout: seconds(30),
                    ..Default::default()
                }),
            )]),
        )
        .unwrap();
        let Command::ScheduleTask(task) = &result.commands[0] else {
            panic!();
        };
        let policy = task.retry_policy.as_ref().unwrap();
        assert_eq!(policy.max_attempts, 0, "unlimited, not a default");
        assert_eq!(policy.initial_interval, DEFAULT_RETRY_FIRST_DELAY);
        assert_eq!(policy.max_interval, Duration::from_secs(10));
        assert_eq!(policy.backoff_coefficient, DEFAULT_RETRY_MULTIPLIER);
        assert_eq!(policy.non_retryable_errors, ["Declined"]);
        assert_eq!(task.timeout, Duration::from_secs(30));
    }

    /// Every other kind of call maps one to one onto the command the engine
    /// takes, keeping the ids the SDK supplied.
    #[test]
    fn each_kind_of_call_maps_to_its_command() {
        let result = execution_result(
            "run-1",
            answered(vec![
                call(
                    0,
                    false,
                    "timer_0",
                    command::What::StartTimer(StartTimer {
                        duration: seconds(900),
                        ..Default::default()
                    }),
                ),
                call(
                    1,
                    false,
                    "",
                    command::What::CancelTimer(CancelTimer {
                        step_id: "timer_0".into(),
                        ..Default::default()
                    }),
                ),
                call(
                    2,
                    false,
                    "note_2",
                    command::What::RecordValue(RecordValue {
                        outcome: Some(Outcome {
                            result: Some(outcome::Result::Value(json("42"))),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                ),
                call(
                    3,
                    false,
                    "event_go_3",
                    command::What::AwaitEvent(AwaitEvent {
                        name: "go".into(),
                        timeout: seconds(60),
                        ..Default::default()
                    }),
                ),
                call(
                    4,
                    false,
                    "",
                    command::What::CompleteRun(CompleteRun {
                        result: Some(json("\"done\"")),
                        ..Default::default()
                    }),
                ),
            ]),
        )
        .unwrap();
        let kinds: Vec<String> = result
            .commands
            .iter()
            .map(|command| match command {
                Command::StartTimer(t) => format!("timer {} {:?}", t.timer_id, t.duration),
                Command::CancelTimer(t) => format!("cancel {}", t.timer_id),
                Command::RecordStepResult(r) => format!(
                    "record {} {} {}",
                    r.step_name,
                    r.step_type,
                    String::from_utf8_lossy(&r.result)
                ),
                Command::WaitForEvent(w) => {
                    format!("wait {} {} {:?}", w.step_id, w.event_name, w.timeout_ms)
                }
                Command::CompleteWorkflow(c) => {
                    format!("complete {}", String::from_utf8_lossy(&c.result.data))
                }
                other => format!("{other:?}"),
            })
            .collect();
        assert_eq!(
            kinds,
            [
                "timer timer_0 900s",
                "cancel timer_0",
                "record note_2 2 42",
                "wait event_go_3 go Some(60000)",
                "complete \"done\"",
            ]
        );
    }

    #[test]
    fn query_and_update_answers_pass_through() {
        let mut answer = answered(vec![]);
        answer.queries = vec![QueryAnswer {
            query_id: "q1".into(),
            answer: Some(query_answer::Answer::Value(json("1"))),
            ..Default::default()
        }];
        answer.updates = vec![UpdateAnswer {
            update_id: "u1".into(),
            answer: Some(update_answer::Answer::Rejected(Failure {
                message: "closed".into(),
                error_type: "Closed".into(),
                ..Default::default()
            })),
            ..Default::default()
        }];
        let result = execution_result("run-1", answer).unwrap();
        assert!(
            matches!(&result.query_responses[0].result, QueryResult::Success { output } if output.data == b"1")
        );
        assert!(
            matches!(&result.update_results[0].result, UpdateResult::Rejected { message, error_type } if message == "closed" && error_type.as_deref() == Some("Closed"))
        );
    }

    #[test]
    fn a_workflow_failure_fails_the_run() {
        let result = execution_result(
            "run-1",
            RunActivationResult {
                outcome: Some(run_activation_result::Outcome::WorkflowFailed(Failure {
                    message: "out of stock".into(),
                    non_retryable: true,
                    ..Default::default()
                })),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!result.successful);
        let error = result.error.unwrap();
        assert_eq!(error.message, "out of stock");
        assert!(!error.retryable);
    }

    fn failed(calls_before_failure: Option<Vec<KernelCommand>>) -> RunActivationResult {
        RunActivationResult {
            outcome: Some(run_activation_result::Outcome::WorkflowFailed(Failure {
                message: "out of stock".into(),
                ..Default::default()
            })),
            calls_before_failure: calls_before_failure.map(|commands| Commands {
                commands,
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    /// A failure's calls are steps reached, answered from history or not, in
    /// order, exactly as a completing activation's; none is sent, not even
    /// one the engine could not take.
    #[test]
    fn a_failure_reports_the_steps_its_calls_reached_and_sends_none() {
        let result = execution_result(
            "run-1",
            failed(Some(vec![
                call(
                    0,
                    true,
                    "charge_0",
                    command::What::RunTask(RunTask::default()),
                ),
                call(
                    1,
                    false,
                    "",
                    command::What::RecordValue(RecordValue::default()),
                ),
                call(
                    2,
                    false,
                    "timer_2",
                    command::What::StartTimer(StartTimer {
                        duration: seconds(60),
                        ..Default::default()
                    }),
                ),
                call(
                    3,
                    false,
                    "",
                    command::What::UpsertLabels(UpsertLabels::default()),
                ),
            ])),
        )
        .unwrap();
        assert!(!result.successful);
        assert!(result.commands.is_empty(), "{:?}", result.commands);
        assert_eq!(
            result.reached_steps.as_deref(),
            Some(&["charge_0".to_string(), "timer_2".to_string()][..])
        );
    }

    /// Code that failed before making any call reached no step, which is not
    /// the same as an SDK that does not say: only the first is checked.
    #[test]
    fn a_failure_with_no_calls_reached_nothing_and_one_without_calls_is_unchecked() {
        let none_made = execution_result("run-1", failed(Some(vec![]))).unwrap();
        assert_eq!(none_made.reached_steps, Some(vec![]));
        let unsaid = execution_result("run-1", failed(None)).unwrap();
        assert_eq!(unsaid.reached_steps, None);
    }

    /// The calls before a failure belong with the failure: beside any other
    /// outcome they are not read.
    #[test]
    fn calls_before_failure_beside_commands_are_not_read() {
        let mut answer = answered(vec![call(
            0,
            false,
            "ship_0",
            command::What::RunTask(RunTask::default()),
        )]);
        answer.calls_before_failure = Some(Commands {
            commands: vec![call(
                0,
                true,
                "charge_0",
                command::What::RunTask(RunTask::default()),
            )],
            ..Default::default()
        });
        let result = execution_result("run-1", answer).unwrap();
        assert_eq!(
            result.reached_steps.as_deref(),
            Some(&["ship_0".to_string()][..])
        );
    }

    /// Code that fails after skipping a step history recorded no longer
    /// replays that history (a changed deploy, say), and is held, as code
    /// that completes after skipping one is; code that fails having reached
    /// every recorded step fails the run. So is code that fails before any
    /// call, when history recorded a step.
    #[test]
    fn a_failure_after_leaving_a_recorded_step_behind_is_held() {
        use orcher_proto::orcher::v1::journal_entry::Attributes;
        use orcher_proto::orcher::v1::{
            EntryType, JournalEntry, TaskCompletedEventAttributes, TaskScheduledEventAttributes,
            WorkflowExecutionStartedEventAttributes,
        };
        let entry = |entry_id: i64, entry_type: EntryType, attributes: Attributes| JournalEntry {
            entry_id,
            entry_type: entry_type as i32,
            attributes: Some(attributes),
            ..Default::default()
        };
        let scheduled = |task_id: &str, task_type: &str| {
            Attributes::TaskScheduled(TaskScheduledEventAttributes {
                task_id: task_id.into(),
                task_type: task_type.into(),
                ..Default::default()
            })
        };
        let completed = |scheduled_event_id| {
            Attributes::TaskCompleted(TaskCompletedEventAttributes {
                scheduled_event_id,
                ..Default::default()
            })
        };
        let journal = vec![
            entry(
                1,
                EntryType::WorkflowExecutionStarted,
                Attributes::WorkflowExecutionStarted(WorkflowExecutionStartedEventAttributes {
                    workflow_type: "checkout".into(),
                    ..Default::default()
                }),
            ),
            entry(2, EntryType::TaskScheduled, scheduled("charge_0", "charge")),
            entry(3, EntryType::TaskCompleted, completed(2)),
            entry(4, EntryType::TaskScheduled, scheduled("ship_1", "ship")),
            entry(5, EntryType::TaskCompleted, completed(4)),
        ];
        let task = |seq, step_id: &str| {
            call(
                seq,
                true,
                step_id,
                command::What::RunTask(RunTask::default()),
            )
        };
        let check = |calls| {
            let result = execution_result("run-1", failed(calls)).unwrap();
            crate::state::replayer::Replayer::check_activation(&journal, &result)
        };

        let left_last = check(Some(vec![task(0, "charge_0")]));
        assert_eq!(left_last.len(), 1, "{left_last:?}");
        assert_eq!(left_last[0].step_id.as_deref(), Some("ship_1"));
        assert!(
            left_last[0]
                .to_string()
                .contains("failed the workflow (out of stock)"),
            "{}",
            left_last[0]
        );

        let skipped_first = check(Some(vec![task(0, "ship_1")]));
        assert_eq!(skipped_first.len(), 1, "{skipped_first:?}");
        assert_eq!(skipped_first[0].step_id.as_deref(), Some("charge_0"));

        let failed_before_any_call = check(Some(vec![]));
        assert_eq!(
            failed_before_any_call.len(),
            1,
            "{failed_before_any_call:?}"
        );

        let reached_every_step = check(Some(vec![task(0, "charge_0"), task(1, "ship_1")]));
        assert!(reached_every_step.is_empty(), "{reached_every_step:?}");

        let unsaid = check(None);
        assert!(unsaid.is_empty(), "{unsaid:?}");
    }

    /// Code that no longer replays its history is reported as
    /// non-determinism, so the engine holds the run rather than failing it
    /// as an error in the workflow's code.
    #[test]
    fn a_non_determinism_failure_is_reported_as_such() {
        let result = execution_result(
            "run-1",
            RunActivationResult {
                outcome: Some(run_activation_result::Outcome::WorkflowFailed(Failure {
                    message: "step charge_0 is now a timer".into(),
                    code: FailureCode::NonDeterminism as i32,
                    ..Default::default()
                })),
                ..Default::default()
            },
        )
        .unwrap();
        let error = result.error.unwrap();
        assert_eq!(
            error.error_type,
            crate::protocol::result::ExecutionErrorType::NonDeterminism
        );
        assert_eq!(error.message, "step charge_0 is now a timer");
    }

    /// A restart keeps the execution timeout the workflow asked for.
    #[test]
    fn a_restart_keeps_its_execution_timeout() {
        let result = execution_result(
            "run-1",
            answered(vec![call(
                0,
                false,
                "",
                command::What::RestartFresh(crate::proto::kernel::v1::RestartFresh {
                    execution_timeout: seconds(3600),
                    ..Default::default()
                }),
            )]),
        )
        .unwrap();
        let Command::RestartFresh(restart) = &result.commands[0] else {
            panic!("{:?}", result.commands);
        };
        assert_eq!(restart.timeout, Some(Duration::from_secs(3600)));
    }

    /// A restart's retry policy reaches the engine command as the SDK gave
    /// it, its unset delays unset; a restart without one keeps the policy of
    /// the run it replaces.
    #[test]
    fn a_restart_retry_policy_is_carried_with_its_unset_delays_unset() {
        let restart = |retry_policy| {
            call(
                0,
                false,
                "",
                command::What::RestartFresh(crate::proto::kernel::v1::RestartFresh {
                    retry_policy,
                    ..Default::default()
                }),
            )
        };
        let with_policy = execution_result(
            "run-1",
            answered(vec![restart(Some(RetryPolicy {
                max_attempts: 4,
                max_delay: seconds(60),
                delay_multiplier: 2.0,
                never_retry_types: vec!["Invalid".into()],
                ..Default::default()
            }))]),
        )
        .unwrap();
        let Command::RestartFresh(with_policy) = &with_policy.commands[0] else {
            panic!("{:?}", with_policy.commands);
        };
        assert_eq!(
            with_policy.retry_policy,
            Some(WorkflowRetryPolicy {
                max_attempts: 4,
                initial_interval: None,
                max_interval: Some(Duration::from_secs(60)),
                backoff_coefficient: 2.0,
                non_retryable_errors: vec!["Invalid".into()],
            })
        );
        let without = execution_result("run-1", answered(vec![restart(None)])).unwrap();
        let Command::RestartFresh(without) = &without.commands[0] else {
            panic!("{:?}", without.commands);
        };
        assert_eq!(
            without.retry_policy, None,
            "unset: the fresh run keeps its run's policy"
        );
    }

    /// A child's retry policy reaches the engine command as the SDK gave it.
    /// Its unset delays stay unset, for the engine's workflow-retry defaults
    /// rather than the task defaults.
    #[test]
    fn a_child_retry_policy_is_carried_with_its_unset_delays_unset() {
        let child = |retry_policy| {
            call(
                0,
                false,
                "",
                command::What::StartChild(StartChild {
                    workflow_id: "order-7-child-0".into(),
                    workflow_type: "ship".into(),
                    retry_policy,
                    ..Default::default()
                }),
            )
        };
        let result = execution_result(
            "run-1",
            answered(vec![
                child(Some(RetryPolicy {
                    max_attempts: 3,
                    first_delay: seconds(5),
                    delay_multiplier: 1.5,
                    never_retry_types: vec!["Declined".into()],
                    ..Default::default()
                })),
                child(None),
            ]),
        )
        .unwrap();
        let Command::StartChildWorkflow(with_policy) = &result.commands[0] else {
            panic!("{:?}", result.commands);
        };
        assert_eq!(
            with_policy.retry_policy,
            Some(WorkflowRetryPolicy {
                max_attempts: 3,
                initial_interval: Some(Duration::from_secs(5)),
                max_interval: None,
                backoff_coefficient: 1.5,
                non_retryable_errors: vec!["Declined".into()],
            })
        );
        let Command::StartChildWorkflow(without) = &result.commands[1] else {
            panic!("{:?}", result.commands);
        };
        assert_eq!(
            without.retry_policy, None,
            "unset: the child is not retried"
        );
    }

    /// What the kernel cannot carry hands the activation back, never fails
    /// the run.
    #[test]
    fn what_cannot_be_carried_is_a_protocol_error() {
        let refused = [
            RunActivationResult {
                outcome: Some(run_activation_result::Outcome::ProtocolError(
                    ProtocolError {
                        message: "unknown resolution".into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            },
            RunActivationResult::default(),
            answered(vec![call(
                0,
                false,
                "",
                command::What::UpsertLabels(UpsertLabels::default()),
            )]),
            answered(vec![KernelCommand::default()]),
        ];
        for answer in refused {
            let error = execution_result("run-1", answer).unwrap_err();
            assert!(matches!(error, Error::Protocol(_)), "{error:?}");
        }
    }

    /// A call carries one argument value: several payloads are refused as
    /// a protocol error rather than joined into bytes nothing could read
    /// back, and one is sent as it is.
    #[test]
    fn a_call_carries_one_argument_value() {
        use crate::proto::kernel::v1::{RestartFresh, StartChild};
        let value = |data: &[u8]| KernelPayload {
            data: data.to_vec(),
            ..Default::default()
        };
        let two = || vec![value(b"1"), value(b"2")];
        for what in [
            command::What::RunTask(RunTask {
                task_type: "charge".into(),
                input: two(),
                ..Default::default()
            }),
            command::What::StartChild(StartChild {
                workflow_type: "child".into(),
                input: two(),
                ..Default::default()
            }),
            command::What::RestartFresh(RestartFresh {
                workflow_type: "again".into(),
                input: two(),
                ..Default::default()
            }),
        ] {
            let error = execution_result("run-1", answered(vec![call(0, false, "step_0", what)]))
                .unwrap_err();
            assert!(
                matches!(&error, Error::Protocol(message) if message.contains("2 argument payloads")),
                "{error:?}"
            );
        }

        let result = execution_result(
            "run-1",
            answered(vec![call(
                0,
                false,
                "charge_0",
                command::What::RunTask(RunTask {
                    task_type: "charge".into(),
                    input: vec![value(br#"[1,2]"#)],
                    ..Default::default()
                }),
            )]),
        )
        .unwrap();
        let Command::ScheduleTask(task) = &result.commands[0] else {
            panic!("a task");
        };
        assert_eq!(task.input.len(), 1);
        assert_eq!(
            task.input[0].data, br#"[1,2]"#,
            "a list is one value, whole"
        );
    }

    /// Two tasks issued together; the second has finished, the first is
    /// still running. Re-running, the code calls the first (not yet
    /// answered, so sent again in full) and then the second (answered from
    /// history). That is the order the journal recorded them in, and the
    /// determinism check must see both steps reached in it.
    #[test]
    fn steps_issued_again_count_as_reached_in_issue_order() {
        use orcher_proto::orcher::v1::journal_entry::Attributes;
        use orcher_proto::orcher::v1::{
            EntryType, JournalEntry, TaskCompletedEventAttributes, TaskScheduledEventAttributes,
            WorkflowExecutionStartedEventAttributes,
        };
        let entry = |entry_id: i64, entry_type: EntryType, attributes: Attributes| JournalEntry {
            entry_id,
            entry_type: entry_type as i32,
            attributes: Some(attributes),
            ..Default::default()
        };
        let scheduled = |task_id: &str, task_type: &str| {
            Attributes::TaskScheduled(TaskScheduledEventAttributes {
                task_id: task_id.into(),
                task_type: task_type.into(),
                ..Default::default()
            })
        };
        let journal = vec![
            entry(
                1,
                EntryType::WorkflowExecutionStarted,
                Attributes::WorkflowExecutionStarted(WorkflowExecutionStartedEventAttributes {
                    workflow_type: "checkout".into(),
                    ..Default::default()
                }),
            ),
            entry(2, EntryType::TaskScheduled, scheduled("charge_0", "charge")),
            entry(3, EntryType::TaskScheduled, scheduled("ship_1", "ship")),
            entry(
                4,
                EntryType::TaskCompleted,
                Attributes::TaskCompleted(TaskCompletedEventAttributes {
                    scheduled_event_id: 3,
                    ..Default::default()
                }),
            ),
        ];
        let task = |task_type: &str| {
            command::What::RunTask(RunTask {
                task_type: task_type.into(),
                ..Default::default()
            })
        };
        let result = execution_result(
            "run-1",
            answered(vec![
                call(0, false, "charge_0", task("charge")),
                call(1, true, "ship_1", task("ship")),
            ]),
        )
        .unwrap();

        assert_eq!(
            result.reached_steps.as_deref(),
            Some(&["charge_0".to_string(), "ship_1".to_string()][..])
        );
        let violations = crate::state::replayer::Replayer::check_activation(&journal, &result);
        assert!(violations.is_empty(), "{violations:?}");
    }

    fn under_the_kernel(answer: RunActivationResult) -> Result<ExecutionResult> {
        super::execution_result(
            &RunBinding {
                run_id: "run-1".into(),
                step_ids: Some(crate::types::StepIdScheme::Kernel),
                history_lineage: "lineage-1".into(),
                recorded_patches: Default::default(),
                recorded_steps: Default::default(),
            },
            answer,
        )
    }

    /// Under the kernel's scheme every step is named by its kind and call
    /// sequence, the names the determinism check compares too, and a child
    /// started without a workflow id is named from the lineage.
    #[test]
    fn the_kernel_names_the_steps_of_a_run_under_its_scheme() {
        let result = under_the_kernel(answered(vec![
            call(0, true, "", command::What::RunTask(RunTask::default())),
            call(
                1,
                false,
                "",
                command::What::StartTimer(StartTimer::default()),
            ),
            call(
                2,
                false,
                "",
                command::What::StartChild(StartChild::default()),
            ),
            call(
                3,
                false,
                "",
                command::What::StartChild(StartChild {
                    workflow_id: "chosen".into(),
                    ..Default::default()
                }),
            ),
            call(
                4,
                false,
                "",
                command::What::RecordValue(RecordValue::default()),
            ),
            call(
                5,
                false,
                "",
                command::What::AwaitEvent(AwaitEvent::default()),
            ),
            call(
                6,
                false,
                "",
                command::What::SendEvent(orcher_proto::kernel::v1::SendEvent::default()),
            ),
        ]))
        .unwrap();

        assert_eq!(
            result.reached_steps,
            Some(vec![
                "task-0".to_string(),
                "timer-1".into(),
                "lineage-1-child-2".into(),
                "chosen".into(),
            ])
        );
        let ids: Vec<String> = result
            .commands
            .iter()
            .map(|command| match command {
                Command::StartTimer(timer) => timer.timer_id.clone(),
                Command::StartChildWorkflow(child) => child.workflow_id.clone(),
                Command::RecordStepResult(record) => record.step_name.clone(),
                Command::WaitForEvent(wait) => wait.step_id.clone(),
                Command::SendEvent(send) => send.step_id.clone().unwrap_or_default(),
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        assert_eq!(
            ids,
            [
                "timer-1",
                "lineage-1-child-2",
                "chosen",
                "value-4",
                "await-5",
                "send-6"
            ]
        );
    }

    /// Two sends given one sequence number would be one step to the engine,
    /// which delivers the first and drops the second: the answer is refused.
    /// A send and the value that records it may share a number, since their
    /// kinds tell their ids apart, and so may commands that make no step.
    #[test]
    fn a_run_under_the_kernel_scheme_refuses_two_steps_with_one_id() {
        let send = || command::What::SendEvent(orcher_proto::kernel::v1::SendEvent::default());
        let error = under_the_kernel(answered(vec![
            call(0, false, "", send()),
            call(0, false, "", send()),
        ]))
        .unwrap_err();
        assert!(
            matches!(&error, Error::Protocol(reason) if reason.contains("\"send-0\"")),
            "{error:?}"
        );

        let error = under_the_kernel(RunActivationResult {
            calls_before_failure: Some(Commands {
                commands: vec![call(3, true, "", send()), call(3, false, "", send())],
                ..Default::default()
            }),
            outcome: Some(run_activation_result::Outcome::WorkflowFailed(
                Failure::default(),
            )),
            ..Default::default()
        })
        .unwrap_err();
        assert!(matches!(error, Error::Protocol(_)), "{error:?}");

        let result = under_the_kernel(answered(vec![
            call(4, false, "", send()),
            call(
                4,
                false,
                "",
                command::What::RecordValue(RecordValue::default()),
            ),
            call(5, false, "", send()),
            call(
                0,
                false,
                "",
                command::What::CompleteRun(CompleteRun::default()),
            ),
            call(
                0,
                false,
                "",
                command::What::CancelTimer(CancelTimer {
                    step_id: "timer-1".into(),
                    ..Default::default()
                }),
            ),
        ]))
        .unwrap();
        assert_eq!(result.commands.len(), 5);

        // Children answered from history may carry no number (a child is
        // known by its workflow id) beside a new one: they send nothing, so
        // they are not compared. A new call is, with every other kind.
        let child = |id: &str| {
            command::What::StartChild(StartChild {
                workflow_id: id.into(),
                ..Default::default()
            })
        };
        let result = under_the_kernel(answered(vec![
            call(0, true, "", child("first")),
            call(0, true, "", child("second")),
            call(3, false, "", child("third")),
        ]))
        .unwrap();
        assert_eq!(result.commands.len(), 1);
        let error = under_the_kernel(answered(vec![
            call(4, true, "", command::What::RunTask(RunTask::default())),
            call(4, false, "", command::What::RunTask(RunTask::default())),
        ]))
        .unwrap_err();
        assert!(matches!(error, Error::Protocol(_)), "{error:?}");
    }

    /// An SDK may send the kernel's id itself, but not another: history
    /// written under it would never replay.
    #[test]
    fn a_run_under_the_kernel_scheme_refuses_an_id_of_the_sdks_own() {
        let same = under_the_kernel(answered(vec![call(
            0,
            false,
            "task-0",
            command::What::RunTask(RunTask::default()),
        )]));
        assert!(same.is_ok(), "{same:?}");

        let other = under_the_kernel(answered(vec![call(
            0,
            false,
            "charge_0",
            command::What::RunTask(RunTask::default()),
        )]));
        assert!(
            matches!(&other, Err(Error::Protocol(message)) if message.contains("task-0")),
            "{other:?}"
        );
    }

    /// A journal of a checkout that charged, waited an hour, started a child
    /// and shipped, every step finished.
    fn checkout_journal() -> Vec<orcher_proto::orcher::v1::JournalEntry> {
        use orcher_proto::orcher::v1::{
            journal_entry::Attributes, ChildWorkflowExecutionStartedEventAttributes, EntryType,
            JournalEntry, TaskScheduledEventAttributes, TimerStartedEventAttributes,
        };
        let entry = |entry_id: i64, entry_type: EntryType, attributes: Attributes| JournalEntry {
            entry_id,
            entry_type: entry_type as i32,
            attributes: Some(attributes),
            ..Default::default()
        };
        let scheduled = |task_id: &str, task_type: &str| {
            Attributes::TaskScheduled(TaskScheduledEventAttributes {
                task_id: task_id.into(),
                task_type: task_type.into(),
                ..Default::default()
            })
        };
        vec![
            entry(1, EntryType::TaskScheduled, scheduled("task-0", "charge")),
            entry(
                2,
                EntryType::TimerStarted,
                Attributes::TimerStarted(TimerStartedEventAttributes {
                    timer_id: "timer-1".into(),
                    start_to_fire_timeout: seconds(3600),
                    ..Default::default()
                }),
            ),
            entry(
                3,
                EntryType::ChildWorkflowExecutionStarted,
                Attributes::ChildWorkflowExecutionStarted(
                    ChildWorkflowExecutionStartedEventAttributes {
                        workflow_id: "order-7-receipt".into(),
                        workflow_type: "receipt".into(),
                        ..Default::default()
                    },
                ),
            ),
            entry(4, EntryType::TaskScheduled, scheduled("task-3", "ship")),
        ]
    }

    /// The calls of code that replays `checkout_journal` as recorded, each
    /// answered from history and saying what it called, then one new task.
    fn checkout_calls() -> Vec<KernelCommand> {
        let task = |seq, step_id: &str, satisfied, task_type: &str| {
            call(
                seq,
                satisfied,
                step_id,
                command::What::RunTask(RunTask {
                    task_type: task_type.into(),
                    ..Default::default()
                }),
            )
        };
        vec![
            task(0, "task-0", true, "charge"),
            call(
                1,
                true,
                "timer-1",
                command::What::StartTimer(StartTimer {
                    duration: seconds(3600),
                    ..Default::default()
                }),
            ),
            call(
                2,
                true,
                "",
                command::What::StartChild(StartChild {
                    workflow_id: "order-7-receipt".into(),
                    workflow_type: "receipt".into(),
                    ..Default::default()
                }),
            ),
            task(3, "task-3", true, "ship"),
            task(4, "task-4", false, "notify"),
        ]
    }

    fn checked(calls: Vec<KernelCommand>) -> Vec<crate::state::replayer::DeterminismViolation> {
        let result = execution_result("run-1", answered(calls)).unwrap();
        crate::state::replayer::Replayer::check_activation(&checkout_journal(), &result)
    }

    /// Code that replays its journal as recorded and then goes on is not
    /// held up: each answered call says the work the journal recorded.
    #[test]
    fn answered_calls_for_the_recorded_work_pass() {
        let result = execution_result("run-1", answered(checkout_calls())).unwrap();
        assert_eq!(
            result.answered_calls[0],
            AnsweredCall {
                kind: AnsweredKind::Task,
                step_id: "task-0".into(),
                work_type: Some("charge".into()),
                duration: None,
            }
        );
        assert_eq!(result.answered_calls.len(), 4);
        let violations = checked(checkout_calls());
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// A task added ahead of a recorded one calls for other work where the
    /// recorded step stood. It would be handed that step's result, and the
    /// recorded task, pushed one call on, would run again as new work
    /// (sdk-core#182).
    #[test]
    fn a_task_added_before_a_recorded_one_is_not_handed_its_result() {
        use crate::state::replayer::Difference;
        let mut calls = checkout_calls();
        // `audit` now stands where `ship` was recorded; `ship` moves on to be
        // issued as new work.
        let Some(command::What::RunTask(task)) = &mut calls[3].what else {
            panic!()
        };
        task.task_type = "audit".into();
        let Some(command::What::RunTask(task)) = &mut calls[4].what else {
            panic!()
        };
        task.task_type = "ship".into();

        let violations = checked(calls);
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert_eq!(violations[0].step_id.as_deref(), Some("task-3"));
        assert_eq!(violations[0].difference, Some(Difference::TaskType));
        let said = violations[0].to_string();
        assert!(
            said.contains("\"ship\"") && said.contains("\"audit\""),
            "{said}"
        );
    }

    /// A timer answered from history for another length, and a child answered
    /// for another workflow type, are other work too.
    #[test]
    fn an_answered_timer_or_child_for_other_work_is_a_violation() {
        use crate::state::replayer::Difference;
        let mut calls = checkout_calls();
        calls[1].what = Some(command::What::StartTimer(StartTimer {
            duration: seconds(60),
            ..Default::default()
        }));
        let violations = checked(calls);
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert_eq!(violations[0].difference, Some(Difference::Duration));

        let mut calls = checkout_calls();
        let Some(command::What::StartChild(child)) = &mut calls[2].what else {
            panic!()
        };
        child.workflow_type = "invoice".into();
        let violations = checked(calls);
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert_eq!(violations[0].difference, Some(Difference::WorkflowType));
    }

    /// An SDK that does not say what an answered call was for (one from
    /// before it did) is not held to it: nothing is known to differ.
    #[test]
    fn an_answered_call_that_does_not_say_what_it_called_is_not_compared() {
        let mut calls = checkout_calls();
        calls[3].what = Some(command::What::RunTask(RunTask::default()));
        calls[1].what = Some(command::What::StartTimer(StartTimer::default()));
        let violations = checked(calls);
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// A run under the kernel's scheme whose history holds `patches` and
    /// records `steps`.
    fn patched_run(patches: &[&str], steps: &[&str]) -> RunBinding {
        RunBinding {
            run_id: "run-1".into(),
            step_ids: Some(crate::types::StepIdScheme::Kernel),
            history_lineage: "lineage-1".into(),
            recorded_patches: std::sync::Arc::new(patches.iter().map(|p| p.to_string()).collect()),
            recorded_steps: std::sync::Arc::new(steps.iter().map(|s| s.to_string()).collect()),
        }
    }

    fn task_call(seq: u64, satisfied: bool) -> KernelCommand {
        call(
            seq,
            satisfied,
            "",
            command::What::RunTask(RunTask {
                task_type: format!("task-type-{seq}"),
                ..Default::default()
            }),
        )
    }

    fn patch(seq: u64, id: &str, taken: bool) -> KernelCommand {
        call(
            seq,
            false,
            "",
            command::What::Patch(crate::proto::kernel::v1::Patch {
                patch_id: id.into(),
                taken,
                ..Default::default()
            }),
        )
    }

    fn markers(result: &ExecutionResult) -> Vec<String> {
        result
            .commands
            .iter()
            .filter_map(|command| match command {
                Command::RecordPatch(marker) => Some(marker.patch_id.clone()),
                _ => None,
            })
            .collect()
    }

    /// A closure's value read back from history is sent as a satisfied
    /// `RecordValue`: it places a later patch as any recorded step does, and
    /// sends nothing to the engine.
    #[test]
    fn a_value_answered_from_history_places_a_patch_and_sends_nothing() {
        let run = patched_run(&[], &["task-0", "value-1"]);
        let value = call(
            1,
            true,
            "",
            command::What::RecordValue(crate::proto::kernel::v1::RecordValue::default()),
        );
        let result = super::execution_result(
            &run,
            answered(vec![task_call(0, true), value, patch(2, "v2", true)]),
        )
        .unwrap();
        assert_eq!(markers(&result), vec!["v2".to_string()]);
        assert_eq!(result.commands.len(), 1, "only the marker is sent");

        let wrong = super::execution_result(
            &run,
            answered(vec![task_call(0, true), patch(1, "v2", true)]),
        )
        .unwrap_err();
        assert!(wrong.to_string().contains("value-1"), "{wrong}");
    }

    /// A run that passed the patch's place on old code has steps recorded
    /// after it: the patch answers false, and nothing is recorded.
    #[test]
    fn a_run_past_the_patch_takes_the_old_path() {
        let run = patched_run(&[], &["task-0", "task-1"]);
        let result = super::execution_result(
            &run,
            answered(vec![
                task_call(0, true),
                patch(1, "v2", false),
                task_call(1, true),
            ]),
        )
        .unwrap();
        assert!(markers(&result).is_empty());

        let wrong = super::execution_result(
            &run,
            answered(vec![
                task_call(0, true),
                patch(1, "v2", true),
                task_call(1, true),
            ]),
        )
        .unwrap_err();
        assert!(
            wrong.to_string().contains("\"task-1\""),
            "the error names the step ahead: {wrong}"
        );
    }

    /// Code that has reached the end of history takes the new path and
    /// records one marker, in its place among the new commands, which moves
    /// no step's id.
    #[test]
    fn a_run_at_the_end_of_history_takes_the_new_path_and_records_a_marker() {
        let run = patched_run(&[], &["task-0"]);
        let result = super::execution_result(
            &run,
            answered(vec![
                task_call(0, true),
                patch(1, "v2", true),
                patch(1, "v2", true),
                task_call(1, false),
            ]),
        )
        .unwrap();
        assert_eq!(markers(&result), vec!["v2".to_string()]);
        let kinds: Vec<&str> = result.commands.iter().map(Command::command_type).collect();
        assert_eq!(kinds, vec!["RecordPatch", "ScheduleTask"]);
        match &result.commands[1] {
            Command::ScheduleTask(task) => assert_eq!(task.task_id, "task-1"),
            other => panic!("expected the task, got {other:?}"),
        }

        let wrong = super::execution_result(
            &run,
            answered(vec![task_call(0, true), patch(1, "v2", false)]),
        );
        assert!(
            wrong.is_err(),
            "the new path is the only answer at the end of history"
        );
    }

    /// A marker in history answers true wherever the call stands, and is
    /// not recorded again.
    #[test]
    fn a_recorded_marker_answers_true_and_is_not_recorded_again() {
        let run = patched_run(&["v2"], &["task-0", "task-1"]);
        let result = super::execution_result(
            &run,
            answered(vec![
                task_call(0, true),
                patch(1, "v2", true),
                task_call(1, true),
            ]),
        )
        .unwrap();
        assert!(markers(&result).is_empty());

        let wrong = super::execution_result(
            &run,
            answered(vec![task_call(0, true), patch(1, "v2", false)]),
        );
        assert!(wrong.is_err());
    }

    /// A second call with the same id repeats the first answer, even where
    /// the code has since caught up with history.
    #[test]
    fn an_id_asked_again_repeats_its_first_answer() {
        let run = patched_run(&[], &["task-0"]);
        let result = super::execution_result(
            &run,
            answered(vec![
                patch(0, "v2", false),
                task_call(0, true),
                patch(1, "v2", false),
            ]),
        )
        .unwrap();
        assert!(markers(&result).is_empty());

        let changed = super::execution_result(
            &run,
            answered(vec![
                patch(0, "v2", false),
                task_call(0, true),
                patch(1, "v2", true),
            ]),
        );
        assert!(changed.is_err());
    }

    /// A marker in history that the code no longer asks for is allowed:
    /// removing a patch needs no other call.
    #[test]
    fn a_marker_the_code_no_longer_asks_for_is_allowed() {
        let run = patched_run(&["v1"], &["task-0"]);
        let result = super::execution_result(
            &run,
            answered(vec![task_call(0, true), task_call(1, false)]),
        )
        .unwrap();
        assert!(markers(&result).is_empty());
        assert_eq!(result.commands.len(), 1);
    }

    /// The calls a failed activation made are held to the rule too, and a
    /// patch with no id is refused.
    #[test]
    fn calls_before_a_failure_and_unnamed_patches_are_checked() {
        let run = patched_run(&[], &["task-0", "task-1"]);
        let failed = RunActivationResult {
            outcome: Some(run_activation_result::Outcome::WorkflowFailed(
                Failure::default(),
            )),
            calls_before_failure: Some(Commands {
                commands: vec![task_call(0, true), patch(1, "v2", true)],
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(super::execution_result(&run, failed).is_err());
        assert!(super::execution_result(&run, answered(vec![patch(0, "", false)])).is_err());
    }
}
