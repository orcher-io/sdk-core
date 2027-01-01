//! What the engine noticed about the worker's actor handlers and accepted
//! all the same: logged at warning level, whichever way they were
//! registered.

use orcher_proto::orcher::v1 as proto;

use crate::log_text::LogText;

/// Log each warning with its actor, code and message, and the other service
/// when the engine names it. An unknown code is logged the same way.
pub(crate) fn log(warnings: &[proto::RegistrationWarning]) {
    for warning in warnings {
        tracing::warn!(
            actor = %LogText(&warning.actor_name),
            code = %LogText(&warning.code),
            other_service = %LogText(&warning.other_service_id),
            "{}",
            crate::log_text::one_line(&warning.message)
        );
    }
}

/// How the engine marks its refusal of the worker's actor handlers, on a
/// registration and on a session's hello: metadata `x-orcher-refused:
/// actor-handlers`. The engine answers FAILED_PRECONDITION for other things
/// too, such as a session version it does not speak, which stay errors to
/// try again or fall back from.
const REFUSED_METADATA: &str = "x-orcher-refused";
const ACTOR_HANDLERS: &str = "actor-handlers";

/// The refusal of handlers that give an operation another mode than a live
/// registration of its actor does: a mistake in the worker's handlers,
/// which trying again does not mend.
pub(crate) fn refused(status: &tonic::Status) -> Option<crate::Error> {
    let marked = status
        .metadata()
        .get(REFUSED_METADATA)
        .and_then(|value| value.to_str().ok())
        == Some(ACTOR_HANDLERS);
    (status.code() == tonic::Code::FailedPrecondition && marked).then(|| {
        crate::Error::Configuration(format!(
            "the engine refused the worker's actor handlers: {}",
            status.message()
        ))
    })
}
