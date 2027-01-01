//! Actors: the worker's handlers registered with the actor service, their
//! operations handed to the language by pull, and the actors' state read and
//! written on the worker's own connection.
//!
//! Every call to the actor service (registration, state, and the driver's
//! polls, completions and heartbeats) carries the worker's TLS, API key and
//! organization, over one connection for the host's calls. When the actor
//! service asks for the handlers again, the host registers them again and
//! the driver's heartbeats name the new registration.

use std::collections::HashMap;
use std::sync::Mutex;

use crate::proto::host::v1::{actor_result, ActorMode, ActorOperation, ActorResult};
use crate::proto::kernel::v1::Payload;
use crate::transport::credentialed_request;
use crate::worker::{ActorWork, ActorWorkResult, RegistrationHandle};
use crate::{Error, Result, TaskFailure};
use orcher_proto::orcher::v1::actor_service_client::ActorServiceClient;
use orcher_proto::orcher::v1::{
    self as engine, DeleteStateRequest, GetStateRequest, ListStateKeysRequest,
    RegisterHandlersRequest, SetStateRequest,
};
use tokio::sync::mpsc;

use crate::log_text::LogText;
use crate::worker::host::HostConfig;

/// One operation a worker runs for an actor type.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ActorHandler {
    /// The actor type, for example `Cart`.
    pub actor_name: String,
    /// The operation, for example `add_item`.
    pub operation: String,
    /// Whether the operation may run alongside others on the same actor (a
    /// read), rather than alone (a write).
    pub shared: bool,
}

impl ActorHandler {
    /// An operation that runs alone on its actor.
    pub fn exclusive(actor_name: impl Into<String>, operation: impl Into<String>) -> Self {
        Self {
            actor_name: actor_name.into(),
            operation: operation.into(),
            shared: false,
        }
    }

    /// An operation that may run alongside other shared operations on its
    /// actor.
    pub fn shared(actor_name: impl Into<String>, operation: impl Into<String>) -> Self {
        Self {
            shared: true,
            ..Self::exclusive(actor_name, operation)
        }
    }
}

/// A value of an actor's state, with the version it was written at.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StateValue {
    /// The stored bytes.
    pub value: Vec<u8>,
    /// The version, for a conditional write.
    pub version: String,
}

/// Which actor's state, and on behalf of which operation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StateScope {
    /// The actor type.
    pub actor_name: String,
    /// The actor instance.
    pub key: String,
    /// The operation the access is part of.
    pub execution_id: String,
    /// The `operation_id` of the operation making the access, as the host
    /// handed it out; empty for an access made outside an operation. A write
    /// naming its operation is refused once that operation is no longer the
    /// one the engine owning the instance is running, as when the instance
    /// moved to another engine while it ran.
    pub operation_id: String,
}

impl StateScope {
    /// The state of actor `actor_name` / `key`, for the operation run as
    /// `execution_id`.
    pub fn new(
        actor_name: impl Into<String>,
        key: impl Into<String>,
        execution_id: impl Into<String>,
    ) -> Self {
        Self {
            actor_name: actor_name.into(),
            key: key.into(),
            execution_id: execution_id.into(),
            operation_id: String::new(),
        }
    }

    /// The same scope, for writes made by operation `operation_id`.
    #[must_use]
    pub fn with_operation_id(mut self, operation_id: impl Into<String>) -> Self {
        self.operation_id = operation_id.into();
        self
    }
}

/// The host's calls to the actor service, with the worker's credentials.
#[derive(Clone)]
pub(crate) struct ActorService {
    client: ActorServiceClient<crate::transport::instrument::WireChannel>,
    api_key: Option<String>,
    organization_id: Option<String>,
    /// The worker's namespace, named on every call: actors, their state and
    /// their registrations are the namespace's own.
    namespace: String,
    /// Applied to state values written and removed from those read.
    seal: Option<crate::payload::PayloadSeal>,
    /// The worker's identity, which the session speaks for.
    identity: String,
    /// The worker session, on the stream transport: state calls go on it
    /// while it is open.
    session: Option<std::sync::Arc<crate::worker::session::Session>>,
    /// How often the actor driver heartbeats, told to the actor service
    /// with each registration so it waits for the beats this worker sends.
    heartbeat_interval: std::time::Duration,
}

/// How long a state call made on the session waits for its answer.
const SESSION_ANSWER: std::time::Duration = std::time::Duration::from_secs(30);

impl ActorService {
    pub(crate) async fn connect(
        config: &HostConfig,
        wire: &std::sync::Arc<crate::observability::WireMetrics>,
        session: Option<std::sync::Arc<crate::worker::session::Session>>,
    ) -> Result<Self> {
        let channel = crate::transport::channel::connect_channel(
            &config.connection.url,
            config.connection.tls.as_ref(),
            config.connection.connect_timeout,
            wire,
        )
        .await?;
        let max = config.connection.max_message_bytes;
        Ok(Self {
            client: ActorServiceClient::new(channel)
                .max_decoding_message_size(max)
                .max_encoding_message_size(max),
            api_key: config.connection.api_key.clone(),
            organization_id: config.connection.organization_id.clone(),
            namespace: config.connection.namespace.clone(),
            seal: config.connection.payload_seal.clone(),
            identity: config.identity.clone(),
            session,
            heartbeat_interval: config.heartbeat_interval,
        })
    }

    /// `request` on the session while it is open and takes it, otherwise
    /// as the unary call `unary` makes.
    async fn call<R, F, Fut>(&self, request: R, unary: F) -> Result<R::Answer>
    where
        R: crate::wire::session::OnSession + Clone,
        F: FnOnce(
            ActorServiceClient<crate::transport::instrument::WireChannel>,
            tonic::Request<R>,
        ) -> Fut,
        Fut: std::future::Future<
            Output = std::result::Result<tonic::Response<R::Answer>, tonic::Status>,
        >,
    {
        if let Some(session) = &self.session {
            let sent = session
                .call(
                    &self.namespace,
                    &self.identity,
                    || request.clone(),
                    SESSION_ANSWER,
                )
                .await;
            match sent {
                crate::worker::session::Sent::Answered(answer) => return Ok(answer),
                crate::worker::session::Sent::Failed(status) => {
                    return Err(crate::wire::status::error(status))
                }
                crate::worker::session::Sent::Unary => {}
            }
        }
        unary(self.client.clone(), self.request(request))
            .await
            .map(tonic::Response::into_inner)
            .map_err(crate::wire::status::error)
    }

    fn request<T>(&self, body: T) -> tonic::Request<T> {
        credentialed_request(
            body,
            self.api_key.as_deref(),
            self.organization_id.as_deref(),
        )
    }

    /// Ends `registration_id`, so the actor service routes the handlers'
    /// operations to it no more.
    pub(crate) async fn deregister(&self, service_id: &str, registration_id: &str) -> Result<()> {
        let request = engine::DeregisterHandlersRequest {
            service_id: service_id.to_string(),
            namespace: self.namespace.clone(),
            registration_id: registration_id.to_string(),
            ..Default::default()
        };
        self.client
            .clone()
            .deregister_handlers(self.request(request))
            .await
            .map_err(crate::wire::status::error)?;
        Ok(())
    }

    /// Registers the worker's handlers; returns the registration.
    pub(crate) async fn register(
        &self,
        service_id: &str,
        handlers: &[ActorHandler],
        metadata: &HashMap<String, String>,
    ) -> Result<String> {
        let request = RegisterHandlersRequest {
            service_id: service_id.to_string(),
            namespace: self.namespace.clone(),
            handlers: handlers
                .iter()
                .map(|handler| engine::ActorHandler {
                    actor_name: handler.actor_name.clone(),
                    operation: handler.operation.clone(),
                    mode: if handler.shared {
                        engine::OperationMode::Shared
                    } else {
                        engine::OperationMode::Exclusive
                    } as i32,
                    ..Default::default()
                })
                .collect(),
            metadata: metadata.clone(),
            heartbeat_interval: Some(orcher_proto::prost_types::Duration {
                seconds: i64::try_from(self.heartbeat_interval.as_secs()).unwrap_or(i64::MAX),
                nanos: self.heartbeat_interval.subsec_nanos() as i32,
            }),
            ..Default::default()
        };
        let response = self
            .client
            .clone()
            .register_handlers(self.request(request))
            .await
            .map_err(|status| match crate::wire::registration_warnings::refused(&status) {
                // Logged here too, so the reason is found also when the
                // refusal comes on a registration after the start, such as
                // after an engine upgrade.
                Some(refusal) => {
                    tracing::error!(error = %LogText(&refusal), "The engine refused the worker's actor handlers");
                    refusal
                }
                None => crate::wire::status::error(status),
            })?
            .into_inner();
        crate::wire::registration_warnings::log(&response.warnings);
        if !response.success {
            return Err(Error::Configuration(format!(
                "the actor service refused the worker's handlers: {}",
                response.error_message
            )));
        }
        Ok(response.registration_id)
    }

    pub(crate) async fn get(
        &self,
        scope: &StateScope,
        state_key: &str,
    ) -> Result<Option<StateValue>> {
        let mut response = self
            .call(
                GetStateRequest {
                    namespace: self.namespace.clone(),
                    actor_name: scope.actor_name.clone(),
                    key: scope.key.clone(),
                    state_key: state_key.to_string(),
                    execution_id: scope.execution_id.clone(),
                    ..Default::default()
                },
                |mut client, request| async move { client.get_state(request).await },
            )
            .await?;
        crate::wire::seal::open_state(self.seal.as_ref(), &mut response)?;
        Ok(response.exists.then_some(StateValue {
            value: response.value,
            version: response.version,
        }))
    }

    pub(crate) async fn set(
        &self,
        scope: &StateScope,
        state_key: &str,
        value: Vec<u8>,
        expected_version: Option<&str>,
    ) -> Result<String> {
        let mut request = SetStateRequest {
            namespace: self.namespace.clone(),
            actor_name: scope.actor_name.clone(),
            key: scope.key.clone(),
            state_key: state_key.to_string(),
            value,
            execution_id: scope.execution_id.clone(),
            expected_version: expected_version.unwrap_or_default().to_string(),
            operation_id: scope.operation_id.clone(),
            ..Default::default()
        };
        crate::wire::seal::seal_state(self.seal.as_ref(), &mut request)?;
        let response = self
            .call(request, |mut client, request| async move {
                client.set_state(request).await
            })
            .await?;
        if !response.success {
            return Err(Error::WorkerError(format!(
                "the actor service did not write {state_key}: {}",
                response.error_message
            )));
        }
        Ok(response.version)
    }

    pub(crate) async fn delete(&self, scope: &StateScope, state_key: &str) -> Result<bool> {
        let response = self
            .call(
                DeleteStateRequest {
                    namespace: self.namespace.clone(),
                    actor_name: scope.actor_name.clone(),
                    key: scope.key.clone(),
                    state_key: state_key.to_string(),
                    execution_id: scope.execution_id.clone(),
                    operation_id: scope.operation_id.clone(),
                    ..Default::default()
                },
                |mut client, request| async move { client.delete_state(request).await },
            )
            .await?;
        Ok(response.existed)
    }

    pub(crate) async fn keys(&self, scope: &StateScope, prefix: &str) -> Result<Vec<String>> {
        let response = self
            .call(
                ListStateKeysRequest {
                    namespace: self.namespace.clone(),
                    actor_name: scope.actor_name.clone(),
                    key: scope.key.clone(),
                    execution_id: scope.execution_id.clone(),
                    prefix: prefix.to_string(),
                    ..Default::default()
                },
                |mut client, request| async move { client.list_state_keys(request).await },
            )
            .await?;
        Ok(response.keys)
    }
}

/// What the actor service is told about the worker when it registers.
pub(crate) fn registration_metadata(config: &HostConfig) -> HashMap<String, String> {
    let mut metadata = HashMap::from([
        ("namespace".to_string(), config.connection.namespace.clone()),
        ("task_queue".to_string(), config.task_queue.clone()),
        (
            "host_version".to_string(),
            env!("CARGO_PKG_VERSION").to_string(),
        ),
    ]);
    if !config.sdk_name.is_empty() {
        metadata.insert("sdk".to_string(), config.sdk_name.clone());
    }
    if !config.sdk_version.is_empty() {
        metadata.insert("sdk_version".to_string(), config.sdk_version.clone());
    }
    metadata
}

/// Registers the handlers again each time the driver says the actor service
/// asks for them, and points the driver's heartbeats at the new
/// registration. Ends when the driver does.
pub(crate) fn follow_re_registration(
    service: ActorService,
    service_id: String,
    handlers: Vec<ActorHandler>,
    metadata: HashMap<String, String>,
    registration: RegistrationHandle,
    mut events: mpsc::Receiver<crate::worker::ActorDriverEvent>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while events.recv().await.is_some() {
            match service.register(&service_id, &handlers, &metadata).await {
                Ok(registration_id) => {
                    tracing::info!(registration_id = %LogText(&registration_id), "Actor handlers registered again");
                    registration.set(registration_id);
                }
                Err(error) => tracing::warn!(
                    error = %LogText(&error),
                    "Registering the actor handlers again failed; the next heartbeat asks again"
                ),
            }
        }
    })
}

/// On the session, the hello registers the actor handlers. Each time the
/// worker polls instead, registers them with the actor service and points
/// the driver's polls and heartbeats at that registration; once it is on a
/// stream again, ends that registration, so operations go to the session.
pub(crate) fn register_on_fallback(
    session: std::sync::Arc<crate::worker::session::Session>,
    service: ActorService,
    service_id: String,
    handlers: Vec<ActorHandler>,
    metadata: HashMap<String, String>,
    registration: RegistrationHandle,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            session.fell_back().await;
            let mut wait = std::time::Duration::from_millis(500);
            let registered = loop {
                let attempt = tokio::select! {
                    attempt = service.register(&service_id, &handlers, &metadata) => attempt,
                    _ = session.back_on_stream() => break None,
                };
                match attempt {
                    Ok(registration_id) => break Some(registration_id),
                    Err(error) => {
                        tracing::warn!(error = %LogText(&error), "Registering the actor handlers failed; trying again");
                        tokio::select! {
                            _ = tokio::time::sleep(wait) => {}
                            _ = session.back_on_stream() => break None,
                        }
                        wait = (wait * 2).min(std::time::Duration::from_secs(30));
                    }
                }
            };
            if let Some(registration_id) = registered {
                tracing::info!(
                    registration_id = %LogText(&registration_id),
                    "Actor handlers registered: the worker polls for its operations"
                );
                registration.set(registration_id);
            }
            session.back_on_stream().await;
            if let Some(registration_id) = registration.clear() {
                match service.deregister(&service_id, &registration_id).await {
                    Ok(()) => tracing::debug!(
                        registration_id = %LogText(&registration_id),
                        "Actor handlers' polling registration ended: the session carries them"
                    ),
                    Err(error) => tracing::warn!(
                        error = %LogText(&error),
                        registration_id = %LogText(&registration_id),
                        "Ending the actor handlers' polling registration failed; it lapses \
                         without heartbeats"
                    ),
                }
            }
        }
    })
}

/// The host's side of the actor driver.
/// An actor operation the language holds.
struct Held {
    /// Which attempt at the operation this is, from 1.
    attempt: i32,
    /// Whether it runs alone on its actor; only such an operation may write
    /// to the actor's streams.
    exclusive: bool,
    /// Numbers the chunks it writes to its streams.
    sequences: crate::worker::host::tasks::StreamSequences,
}

pub(crate) struct Actors {
    work: tokio::sync::Mutex<mpsc::Receiver<ActorWork>>,
    results: mpsc::Sender<ActorWorkResult>,
    /// The operations the language holds, by operation id.
    held: Mutex<HashMap<String, Held>>,
    pub(crate) service: ActorService,
}

impl Actors {
    pub(crate) fn new(
        work: mpsc::Receiver<ActorWork>,
        results: mpsc::Sender<ActorWorkResult>,
        service: ActorService,
    ) -> Self {
        Self {
            work: tokio::sync::Mutex::new(work),
            results,
            held: Mutex::new(HashMap::new()),
            service,
        }
    }

    /// The next operation, once there is one; `None` once the driver has
    /// stopped.
    pub(crate) async fn next(&self) -> Option<ActorOperation> {
        let operation = self.work.lock().await.recv().await?.operation;
        self.held_operations().insert(
            operation.operation_id.clone(),
            Held {
                attempt: operation.attempt,
                exclusive: engine::OperationMode::try_from(operation.mode)
                    != Ok(engine::OperationMode::Shared),
                sequences: Default::default(),
            },
        );
        Some(ActorOperation {
            operation_id: operation.operation_id,
            execution_id: operation.execution_id,
            actor_name: operation.actor_name,
            key: operation.key,
            operation: operation.operation,
            payload: (!operation.payload.is_empty()).then(|| Payload {
                data: operation.payload,
                metadata: [("encoding".to_string(), b"json".to_vec())].into(),
                ..Default::default()
            }),
            mode: match engine::OperationMode::try_from(operation.mode) {
                Ok(engine::OperationMode::Shared) => ActorMode::Shared,
                Ok(engine::OperationMode::Exclusive) => ActorMode::Exclusive,
                _ => ActorMode::Unspecified,
            } as i32,
            metadata: operation.metadata,
            ..Default::default()
        })
    }

    /// Reports an operation's result. A failure goes to the engine with the
    /// type the language gave it.
    pub(crate) async fn complete(&self, result: ActorResult) -> Result<()> {
        let outcome = match result.result {
            Some(actor_result::Result::Value(value)) => Ok(value.data),
            Some(actor_result::Result::Failure(failure)) => {
                let mut reported =
                    TaskFailure::new(failure.message).with_non_retryable(failure.non_retryable);
                if !failure.error_type.is_empty() {
                    reported = reported.with_type(failure.error_type);
                }
                Err(reported.into())
            }
            None => {
                return Err(Error::Configuration(
                    "an actor result must carry a value or a failure".to_string(),
                ))
            }
        };
        if self
            .held_operations()
            .remove(&result.operation_id)
            .is_none()
        {
            return Err(Error::Protocol(
                "no actor operation with this id is held: it was already answered, or the \
                 worker stopped"
                    .to_string(),
            ));
        }
        self.results
            .send(ActorWorkResult {
                operation_id: result.operation_id,
                execution_id: result.execution_id,
                result: outcome,
            })
            .await
            .map_err(|_| Error::WorkerError("the actor driver has stopped".to_string()))
    }

    /// How many operations the language holds.
    pub(crate) fn held(&self) -> usize {
        self.held_operations().len()
    }

    /// Lets go of the operations the language still holds, when the worker
    /// stops: the engine cannot take them back, so they wait out their
    /// timeouts.
    pub(crate) fn abandon_held(&self) {
        let held = std::mem::take(&mut *self.held_operations());
        if !held.is_empty() {
            tracing::warn!(
                count = held.len(),
                "Actor operations unanswered at shutdown; left to time out"
            );
        }
    }

    /// Numbers the chunks operation `operation_id` writes to `streams`,
    /// and gives its attempt.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`] for an operation the host does not hold, and for
    /// a shared one, which may not write.
    pub(crate) fn stream_sequences<'a>(
        &self,
        operation_id: &str,
        streams: impl IntoIterator<Item = &'a str>,
    ) -> Result<(i32, Vec<u64>)> {
        let mut held = self.held_operations();
        let operation = held.get_mut(operation_id).ok_or_else(|| {
            Error::Protocol(
                "no actor operation with this id is held: it was already answered, or the \
                 worker stopped"
                    .to_string(),
            )
        })?;
        if !operation.exclusive {
            return Err(Error::Protocol(
                "a shared actor operation may not write to its actor's streams".to_string(),
            ));
        }
        Ok((operation.attempt.max(1), operation.sequences.take(streams)))
    }

    fn held_operations(&self) -> std::sync::MutexGuard<'_, HashMap<String, Held>> {
        self.held
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}
