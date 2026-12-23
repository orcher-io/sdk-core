//! gRPC client for invoking operations on virtual actors through the Orcher
//! server.

use crate::client::connection::{ClientChannel, Connection};
use std::collections::HashMap;

use crate::error::{Error, Result};
use orcher_proto::orcher::v1::{
    actor_service_client::ActorServiceClient, ExecutionStatus, InvokeOperationRequest,
    ReadActorStreamRequest,
};

/// Low-level gRPC client for actor operations.
///
/// Payloads and results are raw bytes. Language SDKs build their typed actor
/// clients (such as `ActorInvocationClient`) on top of this one and handle
/// serialization themselves.
#[derive(Clone)]
pub struct ActorClient {
    client: ActorServiceClient<ClientChannel>,
    /// Applied to what is sent and removed from what is received.
    seal: Option<crate::payload::PayloadSeal>,
    /// The connection's namespace, named on every call: an actor belongs to
    /// one namespace.
    namespace: String,
}

impl ActorClient {
    /// A client on `connection`.
    pub(crate) fn new(connection: &Connection) -> Self {
        Self {
            // Operation payloads and results up to the connection's message
            // limit, not tonic's 4 MiB default.
            client: crate::transport::limits::sized!(
                ActorServiceClient::new(connection.authenticated()),
                connection.options().max_message_bytes
            ),
            seal: connection.options().payload_seal.clone(),
            namespace: connection.options().namespace.clone(),
        }
    }

    /// Invokes an actor operation and waits for its result.
    ///
    /// The server queues the operation for a worker to execute and replies
    /// once it has finished.
    ///
    /// # Arguments
    ///
    /// * `actor_name` - Actor type name (e.g., "Counter")
    /// * `key` - Actor instance key (e.g., "user-123")
    /// * `operation` - Operation name (e.g., "increment")
    /// * `payload` - Serialized operation payload (JSON bytes)
    /// * `timeout_ms` - Optional timeout in milliseconds
    /// * `idempotency_key` - Optional idempotency key for deduplication
    ///
    /// # Returns
    ///
    /// The serialized result bytes on success.
    ///
    /// # Errors
    ///
    /// Returns the transport error if the RPC fails, and
    /// [`Error::WorkflowExecutionFailed`] if the operation failed, timed out,
    /// was cancelled, or came back with an unknown status.
    pub async fn invoke_operation(
        &self,
        actor_name: String,
        key: String,
        operation: String,
        payload: Vec<u8>,
        timeout_ms: Option<u64>,
        idempotency_key: Option<String>,
    ) -> Result<Vec<u8>> {
        self.invoke_operation_with_priority(
            actor_name,
            key,
            operation,
            payload,
            timeout_ms,
            idempotency_key,
            0,
        )
        .await
    }

    /// Reads a stream an actor instance's operations write, from
    /// `opts.offset`. With `operation_id`, only the chunks that operation
    /// wrote, and `closed` once it has finished.
    ///
    /// The actor protocol has no per-call timeout of its own, so the read
    /// waits as long as `opts.wait` says, plus the transport's limits.
    ///
    /// # Errors
    ///
    /// Returns the engine's error, or a codec error when a chunk cannot be
    /// opened.
    pub async fn read_actor_stream(
        &self,
        actor_name: impl Into<String>,
        key: impl Into<String>,
        operation_id: Option<String>,
        opts: crate::client::StreamReadOpts,
    ) -> Result<crate::client::StreamRead> {
        let request = ReadActorStreamRequest {
            namespace: self.namespace.clone(),
            actor_name: actor_name.into(),
            key: key.into(),
            stream: opts.stream,
            offset: opts.offset,
            max_chunks: opts.max_chunks,
            wait: crate::wire::stream::wait(opts.wait),
            operation_id: operation_id.unwrap_or_default(),
            ..Default::default()
        };
        let read = self
            .client
            .clone()
            .read_actor_stream(request)
            .await
            .map_err(crate::wire::status::error)?
            .into_inner();
        Ok(crate::client::StreamRead {
            chunks: crate::wire::stream::chunks(self.seal.as_ref(), read.chunks)?,
            next_offset: read.next_offset,
            closed: read.operation_closed,
            first_available_offset: read.first_available_offset,
            ..Default::default()
        })
    }

    /// As [`ActorClient::invoke_operation`], at a dispatch priority: among
    /// the operations waiting for the actor's workers, higher first. An
    /// engine that does not order by priority ignores it.
    ///
    /// # Errors
    ///
    /// As [`ActorClient::invoke_operation`].
    #[allow(clippy::too_many_arguments)]
    pub async fn invoke_operation_with_priority(
        &self,
        actor_name: String,
        key: String,
        operation: String,
        payload: Vec<u8>,
        timeout_ms: Option<u64>,
        idempotency_key: Option<String>,
        priority: u32,
    ) -> Result<Vec<u8>> {
        let mut payload = payload;
        crate::payload::seal::seal(self.seal.as_ref(), &mut payload)?;
        let request = InvokeOperationRequest {
            namespace: self.namespace.clone(),
            actor_name: actor_name.clone(),
            key: key.clone(),
            operation: operation.clone(),
            payload,
            timeout_ms: timeout_ms.unwrap_or(0),
            idempotency_key: idempotency_key.unwrap_or_default(),
            metadata: HashMap::new(),
            priority,
            ..Default::default()
        };

        let response = self
            .client
            .clone()
            .invoke_operation(request)
            .await
            .map_err(crate::wire::status::error)?
            .into_inner();

        match ExecutionStatus::try_from(response.status) {
            Ok(ExecutionStatus::Success) => {
                let mut result = response.result;
                crate::payload::seal::open(self.seal.as_ref(), &mut result)?;
                Ok(result)
            }
            Ok(ExecutionStatus::Error) => Err(Error::WorkflowExecutionFailed {
                message: format!(
                    "Actor operation {}.{} on key '{}' failed: {} (code: {})",
                    actor_name, operation, key, response.error_message, response.error_code
                ),
                status: crate::types::WorkflowStatus::Failed,
            }),
            Ok(ExecutionStatus::Timeout) => Err(Error::WorkflowExecutionFailed {
                message: format!(
                    "Actor operation {}.{} on key '{}' timed out",
                    actor_name, operation, key
                ),
                status: crate::types::WorkflowStatus::TimedOut,
            }),
            Ok(ExecutionStatus::Cancelled) => Err(Error::WorkflowExecutionFailed {
                message: format!(
                    "Actor operation {}.{} on key '{}' was cancelled",
                    actor_name, operation, key
                ),
                status: crate::types::WorkflowStatus::Cancelled,
            }),
            _ => Err(Error::WorkflowExecutionFailed {
                message: format!(
                    "Actor operation {}.{} on key '{}' returned unknown status: {}",
                    actor_name, operation, key, response.status
                ),
                status: crate::types::WorkflowStatus::Failed,
            }),
        }
    }

    /// Invokes an actor operation and discards its result.
    ///
    /// This makes the same RPC as [`ActorClient::invoke_operation`], so it
    /// still waits for the operation to finish and still returns its errors.
    /// The server has no dispatch-only mode.
    pub async fn invoke_operation_no_wait(
        &self,
        actor_name: String,
        key: String,
        operation: String,
        payload: Vec<u8>,
    ) -> Result<()> {
        let _ = self
            .invoke_operation(actor_name, key, operation, payload, None, None)
            .await?;
        Ok(())
    }
}
