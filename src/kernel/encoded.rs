//! The kernel's replay tools, on encoded protocol messages: resolving a
//! recorded activation, turning a language's answer into what the worker
//! would send, and checking that answer against the history, without an
//! engine. Every language SDK, Rust's included, replays recorded runs
//! ([`crate::worker::record`]) with these, so a replay test or a conformance
//! kit is the same calls in every language: `orcher-verify` (`verify/` in
//! this repository) judges any runtime's answers with [`check_recorded`] and
//! [`recorded_answer`].

use crate::error::Result;
use crate::proto::host::v1::{ReplayCheck, ReplayViolation};
use crate::protocol::ExecutionResult;
use crate::wire::host as wire;
use crate::worker::record::Recorded;
use crate::worker::WorkflowExecutionTask;
use crate::{DeterminismViolation, Difference, ViolationKind, ViolationSeverity};

/// Resolves a recorded activation (an encoded
/// `orcher.v1.PollWorkflowExecutionResponse`, as `worker::record` reads them)
/// into the encoded `orcher.kernel.v1.RunActivation` the host would hand the
/// language.
///
/// # Errors
///
/// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not a
/// recorded activation.
pub fn resolve_recorded(recorded: &[u8], namespace: &str) -> Result<Vec<u8>> {
    let task = WorkflowExecutionTask::from(wire::recorded_activation(recorded)?);
    Ok(wire::encode(&super::resolve(&task, namespace)))
}

/// Whether a recorded activation (an encoded
/// `orcher.v1.PollWorkflowExecutionResponse`) carries its run's whole
/// journal. One sent to a worker that held the run's earlier entries carries
/// only the entries after them (`history_after_entry_id`), and is not a
/// history a replay can start from: a replay tool passes it over.
///
/// # Errors
///
/// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not a
/// recorded activation.
pub fn carries_whole_journal(recorded: &[u8]) -> Result<bool> {
    Ok(wire::recorded_activation(recorded)?.history_after_entry_id == 0)
}

/// Checks the language's answer to a recorded activation (an encoded
/// `orcher.kernel.v1.RunActivationResult`) against the history the
/// activation carried: the checks the worker runs before it sends an answer
/// to the engine. Empty when the answer replays its history.
///
/// The answer's commands are compared with the steps the history recorded.
/// When the answer also reports the steps the code reached, a recorded step
/// it did not reach, in an answer that issues new work or ends the workflow,
/// is reported too: the code no longer does what it did when the history was
/// written.
///
/// # Errors
///
/// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not the
/// messages, and the errors of [`execution_result`] and of an answer the
/// worker would refuse to send.
pub fn check_recorded(recorded: &[u8], answer: &[u8]) -> Result<Vec<DeterminismViolation>> {
    let task = WorkflowExecutionTask::from(wire::recorded_activation(recorded)?);
    let result = super::execution_result(
        &super::RunBinding::of(&task),
        wire::activation_result(answer)?,
    )?;
    crate::protocol::validate_execution_result(&result)?;
    Ok(super::check_activation(&task, &result))
}

/// [`check_recorded`], answered as an encoded `orcher.host.v1.ReplayCheck`,
/// for a language that reads messages rather than Rust values: no
/// violations when the answer replays its history.
///
/// A violation's `kind` names what differed (`step_kind`, `step_id`,
/// `task_type`, `workflow_type`, `duration`, `order`, `unreached`, `ended`),
/// or `journal` for a malformed journal and `non_determinism` for a
/// difference with no more detail. Its `severity` is `warning`, `error` or
/// `critical`. Both are text, so a value added later reaches an older
/// language SDK as it is.
///
/// # Errors
///
/// Those of [`check_recorded`].
pub fn replay_check(recorded: &[u8], answer: &[u8]) -> Result<Vec<u8>> {
    let violations = check_recorded(recorded, answer)?
        .iter()
        .map(replay_violation)
        .collect();
    Ok(wire::encode(&ReplayCheck { violations }))
}

fn replay_violation(violation: &DeterminismViolation) -> ReplayViolation {
    let kind = match violation.difference {
        Some(Difference::Kind) => "step_kind",
        Some(Difference::StepId) => "step_id",
        Some(Difference::TaskType) => "task_type",
        Some(Difference::WorkflowType) => "workflow_type",
        Some(Difference::Duration) => "duration",
        Some(Difference::Order) => "order",
        Some(Difference::Unreached) => "unreached",
        Some(Difference::Ended) => "ended",
        None => match violation.kind {
            ViolationKind::Journal => "journal",
            ViolationKind::NonDeterminism => "non_determinism",
        },
    };
    let severity = match violation.severity {
        ViolationSeverity::Warning => "warning",
        ViolationSeverity::Error => "error",
        ViolationSeverity::Critical => "critical",
    };
    ReplayViolation {
        kind: kind.into(),
        severity: severity.into(),
        event_id: violation.event_id,
        step_id: violation.step_id.clone().unwrap_or_default(),
        description: violation.description.clone(),
        expected: violation.expected.clone().unwrap_or_default(),
        actual: violation.actual.clone().unwrap_or_default(),
    }
}

/// What the worker would send for the language's answer to an activation,
/// an encoded `orcher.kernel.v1.RunActivationResult`.
///
/// # Errors
///
/// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not a
/// `RunActivationResult`, and an answer the kernel cannot carry: one with
/// no outcome, or a command it cannot express.
pub fn execution_result(run_id: &str, answer: &[u8]) -> Result<ExecutionResult> {
    super::execution_result(
        &super::RunBinding::sdk_ids(run_id),
        wire::activation_result(answer)?,
    )
}

/// What the worker would send the engine for the language's answer to a
/// recorded activation (an encoded `orcher.kernel.v1.RunActivationResult`),
/// as [`crate::worker::record`] records it: a
/// [`Recorded::Completion`] carrying the answer's commands, query answers and
/// update answers, or a [`Recorded::Failure`] for a workflow its code failed.
/// An answer that replays the recorded run gives the message recorded after
/// the activation, but for the fields that are the worker's own (its
/// identity, its protocol version), which are left empty.
///
/// `namespace` is the worker's: a child workflow is started in it.
///
/// # Errors
///
/// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not the
/// messages, [`Error::DeterminismViolation`](crate::Error::DeterminismViolation)
/// for an answer reporting that the code no longer replays its history (the
/// worker sends nothing for it), and the errors of [`check_recorded`] for an
/// answer the worker would refuse to send.
pub fn recorded_answer(recorded: &[u8], answer: &[u8], namespace: &str) -> Result<Recorded> {
    let task = WorkflowExecutionTask::from(wire::recorded_activation(recorded)?);
    let result = super::execution_result(
        &super::RunBinding::of(&task),
        wire::activation_result(answer)?,
    )?;
    crate::protocol::validate_execution_result(&result)?;
    crate::wire::engine::recorded_answer(&task, result, namespace)
}
