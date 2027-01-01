# Upgrading

What a language SDK, or any other user of this crate, changes when it moves to
a new minor release. Every breaking change is also listed in
[CHANGELOG.md](CHANGELOG.md).

## 0.30 to 0.31

A failed update and an actor operation whose handler failed each have an
error of their own, so a caller can tell them from the engine's own failures.

| Before | Now |
| --- | --- |
| a failed update: `Error::Internal("Update rejected: ...")`, client protocol code `UNKNOWN` | `Error::UpdateFailed { message, error_type }`, code `ERROR_CODE_UPDATE_FAILED`; `Error::UpdateRejected` and `ERROR_CODE_UPDATE_REJECTED` once the engine says the workflow refused it before applying it |
| an actor operation whose handler failed: `Error::WorkflowExecutionFailed`, code `UNKNOWN` | `Error::ActorOperationFailed(failure)`, code `ERROR_CODE_ACTOR_OPERATION_FAILED`; `failure` names the actor, key, operation, message and code |
| `ClientError.message` for these: core's sentence around the handler's message | the handler's own message, with nothing in front; `ClientError.error_type` is the type of error it raised, empty from an engine that does not pass it on |

| `protocol::UpdateResult::Rejected { message }`, `Failed { message, details }` | each has `error_type: Option<String>`, the type of error the workflow raised, from the kernel's `Failure.error_type`; add `..` to a pattern that names every field |
| an actor operation failed with a `TaskFailure`: its `error_message` was core's sentence | the failure's own message, and its type in `CompleteActorOperationRequest.error_type` as well as `error_code` |

An actor operation that timed out or was cancelled keeps
`Error::WorkflowExecutionFailed`, as before. `Error::error_type()` and
`Error::application_message()` read the new fields, under context too.

## 0.26 to 0.27

0.27 marks the structs and enums in `orcher_sdk_core::protocol` (the commands
in an `ExecutionResult`, and its query and update answers and errors)
`#[non_exhaustive]`, so adding a field or a variant to one is no longer a
breaking change and no longer forces a minor release (#232). Reading them is
unchanged. Code outside this crate that builds or matches them changes:

| Before | Now |
| --- | --- |
| `ScheduleTaskCommand { sequence, task_id, task_type, task_queue, timeout, ..Default::default() }` (and every other command) | `ScheduleTaskCommand::new(sequence, task_id, task_type, task_queue).with_timeout(timeout)`: each struct has `new`, taking the fields that say what it is, and a `with_*` setter for each other field |
| `TaskRetryPolicy { max_attempts, ..Default::default() }` | `TaskRetryPolicy::new().with_max_attempts(max_attempts)` |
| `QueryResponse { .. }`, `UpdateResponse { .. }`, `ExecutionError { .. }`, `RestartFreshRequest { .. }` | `QueryResponse::new`, `UpdateResponse::new`, `ExecutionError::new` (or its named constructors), `RestartFreshRequest::new` |
| `let StartTimerCommand { timer_id, duration, sequence } = cmd;` | add `..` to the pattern, or read the fields |
| a `match` on `Command`, `OrphanPolicy`, `QueryResult`, `UpdateResult` or `ExecutionErrorType` that names every variant | add a `_` arm |

The Python, TypeScript and Rust SDKs build none of these and need no change.

## 0.22 to 0.23

0.23 takes the last generated protocol types out of the public API. A
language SDK exchanges the kernel and host protocols with core as encoded
messages and decodes them with generated code of its own, at the protocol
version it implements, as the Python and TypeScript SDKs already did. From
here, core moving to a newer `orcher-proto` changes nothing an SDK compiles
against, so a proto release no longer makes every SDK release.

| Before | Now |
| --- | --- |
| `orcher_sdk_core::proto::{kernel, host, client, prost, prost_types}` | depend on `orcher-proto` yourself, at the protocol version you implement |
| `Host::{next_activation, complete_activation, next_task, heartbeat, complete_task, next_actor_operation, complete_actor_operation}` with generated types | the same calls on `host.encoded()` (`EncodedHost`), with encoded messages; `Host::task_cancelled` is unchanged |
| `StateScope::of(&operation)` | `StateScope::new(operation.actor_name, operation.key, operation.execution_id)` |
| `kernel::step_ids::step_id(&command::What, seq)` | map your call to a `StepKind` and use `kernel::step_ids::id_for(kind, seq)` |

A runtime built against a newer protocol than core's is handled the way
protobuf handles it: a field core does not know is ignored, and a command of a
kind core does not know is refused as a protocol error, never dropped.

## 0.19 to 0.20

0.20 runs the worker host from core and takes the engine's own protocol
(`orcher.v1`) and tonic out of the public API: a change to either no longer
changes this crate's API. A language SDK speaks the kernel and host protocols
with core, and core speaks to the engine on its behalf.

### Worker

| Before | Now |
| --- | --- |
| the `orcher-sdk-host` crate | `orcher_sdk_core::{Host, HostConfig, Registrations, ActorHandler, StateScope, StateValue}` |
| `HostConfig.{server_url, namespace, api_key, organization_id, tls}` | `HostConfig.connection: ConnectOptions` (`HostConfig::new` takes an address or a `ConnectOptions`; the `with_*` setters are unchanged) |
| prost encoding in a language binding | `Host::encoded()` hands out and takes encoded kernel and host messages |
| drivers, pollers, `WorkflowCache`, the request types, the old module paths | private or removed: run the worker on `Host` |

### Clients

| Before | Now |
| --- | --- |
| `WorkflowClient::connect(url)`, `WorkflowClient::from_channel(channel)` | `Connection::connect(ConnectOptions::new(url))` (or `Connection::lazy`), then `connection.workflow_client()` |
| `NamespaceClient::{connect, from_channel, with_auth}` | `connection.namespace_client()` |
| `CoreActorClient::{new, with_auth}` | `connection.actor_client()` (`ActorClient`) |
| `WorkflowClient::{with_api_key, with_organization_id, with_max_message_bytes, auth}`, `AuthInterceptor` | `ConnectOptions::{with_api_key, with_organization_id, with_max_message_bytes}`: every client on the connection carries them |
| a tonic `Channel` built by the SDK for TLS | `ConnectOptions::with_tls(TlsConfig)`, `with_connect_timeout` |
| `StartWorkflowOpts.retry_policy: orcher.v1::RetryPolicy` | `WorkflowRetryPolicy` (the one used for children and restart-fresh too) |
| `StartWorkflowOpts.id_reuse_policy: orcher.v1::WorkflowIdReusePolicy` | `WorkflowIdReusePolicy` |
| `start_workflow_request(StartWorkflowRequest)` | `start_workflow_with_options(StartWorkflowOpts)` |
| `batch_start_workflows(Vec<StartWorkflowRequest>)` | `batch_start_workflows(Vec<StartWorkflowOpts>)` |
| namespace calls return `orcher.v1::NamespaceInfo`; a refusal is `Error::Internal` | they return `Namespace`; a refusal is `Error::Status` with its code |

A connection measures every client's calls: `Connection::wire_metrics`.

### Errors

| Before | Now |
| --- | --- |
| `Error::GrpcStatus(tonic::Status)` | `Error::Status(Status)`: `status.code()` is core's `Code`, `status.message()` the message |
| `Error::Transport(tonic::transport::Error)` | removed: never produced; a failed connection is `Error::Connection` |
| `From<tonic::Status> for Error`, `Error::from_status_for_workflow` | removed |

### Protocol types and replay

| Before | Now |
| --- | --- |
| `orcher_sdk_core::proto` (all of orcher-proto) | `proto::{kernel, host, prost, prost_types}` only; depend on `orcher-proto` directly for engine messages (a fake engine in tests, for one) |
| `worker::record::Recorded::Activation(PollWorkflowExecutionResponse)` and the other variants | the same variants holding the encoded message bytes |
| `kernel::resolve(&WorkflowExecutionTask, ns)`, `Replayer::check_activation` / `kernel::check_activation` | `kernel::encoded::resolve_recorded(bytes, ns)` and `kernel::encoded::check_recorded(recorded, answer)` |
| `kernel::execution_result(run_id, RunActivationResult)` | `kernel::encoded::execution_result(run_id, bytes)` |
| `WorkflowExecutionTask`, `TaskExecutionTask` | private: a language receives activations and tasks from `Host` |

### Shared types

`types::{Failure, Header, Annotations, OrganizationContext}` are removed
(nothing used them). A described workflow's retry policy
(`WorkflowExecutionConfig.retry_policy`) is written in camelCase in JSON, like
the description around it.
