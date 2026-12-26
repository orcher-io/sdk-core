//! The kernel and host protocol messages in their encoded form: what a
//! language binding exchanges with the host.

use crate::error::{Error, Result};
use crate::proto::host::v1::{
    ActorResult, ReplayCheck, ReplayViolation, TaskHeartbeat, TaskOutcome,
};
use crate::proto::kernel::v1::{Pressure, RunActivationResult};
use crate::proto::prost::Message;
use crate::{DeterminismViolation, Difference, ViolationKind, ViolationSeverity};
use orcher_proto::orcher::v1::PollWorkflowExecutionResponse;

/// A message, encoded.
pub(crate) fn encode(message: &impl Message) -> Vec<u8> {
    message.encode_to_vec()
}

fn decode<M: Message + Default>(bytes: &[u8], what: &str) -> Result<M> {
    M::decode(bytes).map_err(|e| Error::Protocol(format!("not an encoded {what}: {e}")))
}

/// An encoded `orcher.kernel.v1.RunActivationResult`.
pub(crate) fn activation_result(bytes: &[u8]) -> Result<RunActivationResult> {
    decode(bytes, "RunActivationResult")
}

/// An encoded `orcher.host.v1.TaskOutcome`.
pub(crate) fn task_outcome(bytes: &[u8]) -> Result<TaskOutcome> {
    decode(bytes, "TaskOutcome")
}

/// An encoded `orcher.host.v1.StreamAppend`.
pub(crate) fn stream_append(bytes: &[u8]) -> Result<crate::proto::host::v1::StreamAppend> {
    decode(bytes, "StreamAppend")
}

/// An encoded `orcher.host.v1.TaskHeartbeat`.
pub(crate) fn task_heartbeat(bytes: &[u8]) -> Result<TaskHeartbeat> {
    decode(bytes, "TaskHeartbeat")
}

/// An encoded `orcher.kernel.v1.Pressure`, as the language reports it.
pub(crate) fn pressure(bytes: &[u8]) -> Result<crate::LanguagePressure> {
    let pressure: Pressure = decode(bytes, "Pressure")?;
    Ok(crate::LanguagePressure::new(
        std::time::Duration::from_millis(u64::from(pressure.loop_delay_ms)),
        pressure.queue_depth,
    ))
}

/// An encoded `orcher.host.v1.ActorResult`.
pub(crate) fn actor_result(bytes: &[u8]) -> Result<ActorResult> {
    decode(bytes, "ActorResult")
}

/// A recorded activation: an encoded `orcher.v1.PollWorkflowExecutionResponse`.
pub(crate) fn recorded_activation(bytes: &[u8]) -> Result<PollWorkflowExecutionResponse> {
    decode(bytes, "PollWorkflowExecutionResponse")
}

/// An encoded `orcher.host.v1.ReplayCheck` of `violations`; see
/// [`crate::kernel::encoded::replay_check`] for the text of each.
pub(crate) fn replay_check(violations: &[DeterminismViolation]) -> Vec<u8> {
    encode(&ReplayCheck {
        violations: violations.iter().map(replay_violation).collect(),
        ..Default::default()
    })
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
        ..Default::default()
    }
}
