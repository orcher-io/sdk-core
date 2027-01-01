//! What the engine noticed about the worker's actor handlers and accepted
//! all the same: logged at warning level, whichever way they were
//! registered.

use orcher_proto::orcher::v1 as proto;

/// Log each warning with its actor, code and message, and the other service
/// when the engine names it. An unknown code is logged the same way.
pub(crate) fn log(warnings: &[proto::RegistrationWarning]) {
    for warning in warnings {
        tracing::warn!(
            actor = %warning.actor_name,
            code = %warning.code,
            other_service = %warning.other_service_id,
            "{}",
            warning.message
        );
    }
}

/// The refusal of a registration that gives an operation another mode than
/// a live registration of its actor does: a mistake in the worker's
/// handlers, which trying again does not mend.
pub(crate) fn refused(status: &tonic::Status) -> Option<crate::Error> {
    (status.code() == tonic::Code::FailedPrecondition).then(|| {
        crate::Error::Configuration(format!(
            "the engine refused the worker's actor handlers: {}",
            status.message()
        ))
    })
}
