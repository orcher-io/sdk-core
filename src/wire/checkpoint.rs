//! `CheckpointWorkflowExecution`: renewing the claims of the activations a
//! worker is running (see [`crate::worker::claim_renewal`]), and the claim
//! term a poll carries for them.

use std::time::Duration;

use tonic::Code;

use crate::log_text::LogText;
use crate::transport::channel::{Breaker, ChannelManager};
use crate::worker::claim_renewal::Checkpoint;
use crate::worker::poll::completion::{note_connection_failure, Caller};
use orcher_proto::orcher::v1::{
    execution_service_client::ExecutionServiceClient, ActivationCheckpoint,
    CheckpointWorkflowExecutionRequest, Command, PollWorkflowExecutionResponse,
};

/// The term of the claim on the activation `response` carries, when the
/// engine sent one: `None` from an engine that does not renew claims.
pub(crate) fn claim_term(response: &PollWorkflowExecutionResponse) -> Option<Duration> {
    let term = response.claim_term.as_ref()?;
    if term.seconds < 0 || term.nanos < 0 {
        return None;
    }
    let term = Duration::new(term.seconds as u64, term.nanos as u32);
    (!term.is_zero()).then_some(term)
}

/// Send `batch` in one call as `caller`, from the worker process
/// `worker_instance_id`, and answer each checkpoint with the
/// code it was refused with (`Code::Ok` when its claim was renewed), in the
/// batch's order; `Err` with the code the whole call failed with.
pub(crate) async fn send(
    caller: &Caller,
    worker_instance_id: &str,
    channel_manager: &ChannelManager,
    session: Option<&crate::worker::session::Session>,
    batch: Vec<Checkpoint>,
    timeout: Duration,
) -> std::result::Result<Vec<Code>, Code> {
    let sent = batch.len();
    let body = CheckpointWorkflowExecutionRequest {
        namespace: caller.namespace.clone(),
        identity: caller.identity.clone(),
        worker_instance_id: worker_instance_id.to_string(),
        checkpoints: batch
            .into_iter()
            .map(|checkpoint| ActivationCheckpoint {
                commands: step_results(caller, &checkpoint.workflow_id, checkpoint.commands),
                workflow_id: checkpoint.workflow_id,
                execution_id: checkpoint.run_id,
                stream_entry_id: checkpoint.stream_entry_id,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let on_session = match session {
        Some(session) => {
            session
                .call(
                    &caller.namespace,
                    &caller.identity,
                    || body.clone(),
                    timeout,
                )
                .await
        }
        None => crate::worker::session::Sent::Unary,
    };
    let (answered, generation) = match on_session {
        crate::worker::session::Sent::Answered(response) => (Ok(response), None),
        crate::worker::session::Sent::Failed(status) => (Err(status), None),
        crate::worker::session::Sent::Unary => {
            let (channel, generation) = channel_manager
                .connection(Breaker::Respect)
                .await
                .map_err(|_| Code::Unavailable)?;
            let mut request = crate::transport::credentials::credentialed_request(
                body,
                caller.api_key.as_deref(),
                caller.organization_id.as_deref(),
            );
            request.set_timeout(timeout);
            let answered = crate::transport::limits::sized!(
                ExecutionServiceClient::new(channel),
                channel_manager.max_message_bytes()
            )
            .checkpoint_workflow_execution(request)
            .await
            .map(tonic::Response::into_inner);
            (answered, Some(generation))
        }
    };
    match answered {
        Ok(response) => Ok(response
            .answers
            .into_iter()
            .map(|answer| {
                let code = Code::from(answer.refused_code);
                if code != Code::Ok {
                    tracing::debug!(
                        workflow_id = %LogText(&answer.workflow_id),
                        run_id = %LogText(&answer.execution_id),
                        code = ?code,
                        error = %LogText(&answer.refused_message),
                        "Checkpoint refused"
                    );
                }
                code
            })
            .collect()),
        Err(status) => {
            let status = crate::transport::clarify(status);
            if status.code() != Code::Unimplemented {
                if let Some(generation) = generation {
                    note_connection_failure(channel_manager, &status, generation);
                }
                tracing::debug!(
                    checkpoints = sent,
                    code = ?status.code(),
                    error = %LogText(&status.message()),
                    "Checkpoint call failed"
                );
            }
            Err(status.code())
        }
    }
}

/// A checkpoint's step results as the engine takes them, their payloads
/// sealed as the completion's are. None when they cannot be converted or
/// sealed: never sent unsealed, they go with the completion, which reports
/// the failure.
fn step_results(
    caller: &Caller,
    workflow_id: &str,
    steps: Vec<crate::protocol::Command>,
) -> Vec<Command> {
    if steps.is_empty() {
        return Vec::new();
    }
    // A step result names no task queue: none is needed to convert one.
    let converted =
        crate::wire::engine::commands(steps, "", &caller.namespace).and_then(|mut commands| {
            crate::wire::seal::seal_commands(caller.payload_seal.as_ref(), &mut commands)
                .map(|()| commands)
        });
    match converted {
        Ok(commands) => commands,
        Err(error) => {
            tracing::debug!(
                workflow_id = %LogText(&workflow_id),
                error = %LogText(&error),
                "Step results not sent ahead: they could not be converted or sealed"
            );
            Vec::new()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_term(term: Option<prost_types::Duration>) -> PollWorkflowExecutionResponse {
        PollWorkflowExecutionResponse {
            claim_term: term,
            ..Default::default()
        }
    }

    #[test]
    fn a_poll_without_a_claim_term_is_not_renewed() {
        assert_eq!(claim_term(&with_term(None)), None);
        assert_eq!(
            claim_term(&with_term(Some(prost_types::Duration::default()))),
            None
        );
        assert_eq!(
            claim_term(&with_term(Some(prost_types::Duration {
                seconds: -1,
                nanos: 0
            }))),
            None
        );
        assert_eq!(
            claim_term(&with_term(Some(prost_types::Duration {
                seconds: 5,
                nanos: 0
            }))),
            Some(Duration::from_secs(5))
        );
    }
}
