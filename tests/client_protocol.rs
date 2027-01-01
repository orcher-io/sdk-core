//! The client protocol, end to end: encoded calls through a
//! `ProtocolClient` reach a fake engine as the calls they name, and come back
//! as encoded answers, a refusal as a typed `ClientError`.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use orcher_proto::client::v1 as client;
use orcher_proto::client::v1::client_answer::Answer;
use orcher_proto::client::v1::client_call::Call;
use orcher_proto::orcher::v1::workflow_service_server::{WorkflowService, WorkflowServiceServer};
use orcher_proto::orcher::v1::*;
use orcher_proto::prost::Message;
use orcher_sdk_core::{ConnectOptions, Connection, ProtocolClient};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

/// Records the starts it is sent. Starts `workflow_id` "taken" is refused as
/// in use by run "run-0"; a query answers with its own arguments; everything
/// else is unimplemented.
#[derive(Clone, Default)]
struct Engine {
    starts: Arc<Mutex<Vec<StartWorkflowRequest>>>,
    reads: Arc<Mutex<Vec<ReadRunStreamRequest>>>,
    /// The queries and updates it was sent. The first query named
    /// "after-stop", and the first update of any name, is answered as an
    /// engine that is stopping answers: UNAVAILABLE, marked as taken back
    /// undelivered. The first query named "unreachable" is answered a bare
    /// UNAVAILABLE, as a broken connection or relay is.
    queries: Arc<Mutex<Vec<QueryWorkflowRequest>>>,
    updates: Arc<Mutex<Vec<UpdateWorkflowRequest>>>,
}

fn stopping() -> Status {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("x-orcher-retry", "not-delivered".parse().unwrap());
    Status::with_metadata(
        tonic::Code::Unavailable,
        "this engine is stopping; ask again",
        metadata,
    )
}

#[tonic::async_trait]
impl WorkflowService for Engine {
    async fn read_run_stream(
        &self,
        request: Request<ReadRunStreamRequest>,
    ) -> Result<Response<ReadRunStreamResponse>, Status> {
        // Two chunks of the "tokens" stream, the run closed and replaced.
        let request = request.into_inner();
        self.reads.lock().unwrap().push(request.clone());
        let chunk = |offset: u64, text: &str| RunStreamChunk {
            offset,
            data: Some(Payload {
                data: text.as_bytes().to_vec(),
                ..Default::default()
            }),
            task_id: "ask_0".into(),
            attempt: 2,
            appended_at: Some(orcher_proto::prost_types::Timestamp {
                seconds: 1_766_000_000,
                nanos: 0,
            }),
            ..Default::default()
        };
        Ok(Response::new(ReadRunStreamResponse {
            chunks: vec![
                chunk(request.offset, "Good"),
                chunk(request.offset + 1, "lo"),
            ],
            next_offset: request.offset + 2,
            closed: true,
            execution_id: "run-1".into(),
            successor_execution_id: "run-2".into(),
            ..Default::default()
        }))
    }
    async fn start_workflow(
        &self,
        request: Request<StartWorkflowRequest>,
    ) -> Result<Response<StartWorkflowResponse>, Status> {
        let request = request.into_inner();
        if request.workflow_id == "taken" {
            let mut metadata = tonic::metadata::MetadataMap::new();
            metadata.insert("x-orcher-execution-id", "run-0".parse().unwrap());
            return Err(Status::with_metadata(
                tonic::Code::AlreadyExists,
                "in use",
                metadata,
            ));
        }
        self.starts.lock().unwrap().push(request.clone());
        Ok(Response::new(StartWorkflowResponse {
            workflow_id: request.workflow_id,
            execution_id: "run-1".into(),
            ..Default::default()
        }))
    }

    async fn query_workflow(
        &self,
        request: Request<QueryWorkflowRequest>,
    ) -> Result<Response<QueryWorkflowResponse>, Status> {
        let request = request.into_inner();
        let first = {
            let mut queries = self.queries.lock().unwrap();
            queries.push(request.clone());
            queries.len() == 1
        };
        match request.query_type.as_str() {
            "after-stop" if first => return Err(stopping()),
            "unreachable" if first => return Err(Status::unavailable("connection reset")),
            _ => {}
        }
        Ok(Response::new(QueryWorkflowResponse {
            result: request.query_args,
            ..Default::default()
        }))
    }

    async fn send_event(
        &self,
        _: Request<SendEventRequest>,
    ) -> Result<Response<SendEventResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn send_event_with_start_workflow(
        &self,
        _: Request<SendEventWithStartWorkflowRequest>,
    ) -> Result<Response<SendEventWithStartWorkflowResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn cancel_workflow(
        &self,
        _: Request<CancelWorkflowRequest>,
    ) -> Result<Response<CancelWorkflowResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn terminate_workflow(
        &self,
        _: Request<TerminateWorkflowRequest>,
    ) -> Result<Response<TerminateWorkflowResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn reset_workflow(
        &self,
        _: Request<ResetWorkflowRequest>,
    ) -> Result<Response<ResetWorkflowResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn get_workflow_status(
        &self,
        _: Request<GetWorkflowStatusRequest>,
    ) -> Result<Response<GetWorkflowStatusResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn get_workflow_result(
        &self,
        _: Request<GetWorkflowResultRequest>,
    ) -> Result<Response<GetWorkflowResultResponse>, Status> {
        Err(Status::not_found("no such workflow"))
    }

    async fn update_workflow(
        &self,
        request: Request<UpdateWorkflowRequest>,
    ) -> Result<Response<UpdateWorkflowResponse>, Status> {
        let request = request.into_inner();
        let first = {
            let mut updates = self.updates.lock().unwrap();
            updates.push(request.clone());
            updates.len() == 1
        };
        match request.update_type.as_str() {
            _ if first => Err(stopping()),
            "refused" => Err(Status::failed_precondition("the run has ended")),
            "turned-away" => Ok(Response::new(UpdateWorkflowResponse {
                outcome: Some(update_workflow_response::Outcome::Failure(Failure {
                    message: "the order has shipped".into(),
                    ..Default::default()
                })),
                rejected: true,
                ..Default::default()
            })),
            "rejected" => Ok(Response::new(UpdateWorkflowResponse {
                outcome: Some(update_workflow_response::Outcome::Failure(Failure {
                    message: "quantity must be positive".into(),
                    failure_type: "ValueError".into(),
                    ..Default::default()
                })),
                ..Default::default()
            })),
            _ => Ok(Response::new(UpdateWorkflowResponse {
                outcome: Some(update_workflow_response::Outcome::Result(request.args)),
                ..Default::default()
            })),
        }
    }

    async fn batch_cancel_workflow(
        &self,
        _: Request<BatchCancelWorkflowRequest>,
    ) -> Result<Response<BatchCancelWorkflowResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn batch_terminate_workflow(
        &self,
        _: Request<BatchTerminateWorkflowRequest>,
    ) -> Result<Response<BatchTerminateWorkflowResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn batch_send_event(
        &self,
        _: Request<BatchSendEventRequest>,
    ) -> Result<Response<BatchSendEventResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn batch_start_workflow(
        &self,
        _: Request<BatchStartWorkflowRequest>,
    ) -> Result<Response<BatchStartWorkflowResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }
}

async fn serve(engine: Engine) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(WorkflowServiceServer::new(engine))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    addr
}

async fn protocol_client(engine: Engine) -> ProtocolClient {
    let addr = serve(engine).await;
    Connection::lazy(ConnectOptions::new(format!("http://{addr}")).with_namespace("default"))
        .unwrap()
        .protocol_client()
}

async fn call(client: &ProtocolClient, call: client::ClientCall) -> Answer {
    let bytes = client.call(&call.encode_to_vec()).await;
    client::ClientAnswer::decode(bytes.as_slice())
        .expect("a ClientAnswer")
        .answer
        .expect("an answer")
}

fn on(call: Call) -> client::ClientCall {
    client::ClientCall {
        call: Some(call),
        ..Default::default()
    }
}

fn error(answer: Answer) -> client::ClientError {
    match answer {
        Answer::Error(error) => error,
        other => panic!("expected an error, got {other:?}"),
    }
}

/// A start reaches the engine with every option it was given, in the
/// namespace the call names, and answers with the run it began.
#[tokio::test]
async fn a_start_reaches_the_engine_with_its_options() {
    let engine = Engine::default();
    let client = protocol_client(engine.clone()).await;

    let answer = call(
        &client,
        client::ClientCall {
            call: Some(Call::StartWorkflow(client::StartWorkflow {
                workflow_id: "order-7".into(),
                workflow_type: "checkout".into(),
                task_queue: "orders".into(),
                input: br#"{"n":1}"#.to_vec(),
                cron_schedule: "0 * * * * *".into(),
                retry_policy: Some(client::RetryPolicy {
                    max_attempts: 4,
                    ..Default::default()
                }),
                id_reuse_policy: client::IdReusePolicy::RejectDuplicate as i32,
                ..Default::default()
            })),
            namespace: "payments".into(),
            ..Default::default()
        },
    )
    .await;

    let Answer::Started(started) = answer else {
        panic!("{answer:?}");
    };
    let workflow = started.workflow.unwrap();
    assert_eq!(
        (workflow.workflow_id.as_str(), workflow.run_id.as_str()),
        ("order-7", "run-1")
    );
    let sent = engine.starts.lock().unwrap()[0].clone();
    assert_eq!(sent.namespace, "payments");
    assert_eq!(sent.workflow_type, "checkout");
    assert_eq!(sent.task_queue, "orders");
    assert_eq!(sent.input, br#"{"n":1}"#);
    assert_eq!(sent.cron_schedule, "0 * * * * *");
    assert_eq!(sent.retry_policy.unwrap().maximum_attempts, 4);
    assert_eq!(
        sent.workflow_id_reuse_policy,
        WorkflowIdReusePolicy::RejectDuplicate as i32
    );
}

/// An id in use is answered with its own code, naming the run holding it,
/// and as not worth retrying.
#[tokio::test]
async fn an_id_in_use_is_a_typed_error_naming_the_run() {
    let client = protocol_client(Engine::default()).await;
    let refused = error(
        call(
            &client,
            on(Call::StartWorkflow(client::StartWorkflow {
                workflow_id: "taken".into(),
                workflow_type: "checkout".into(),
                ..Default::default()
            })),
        )
        .await,
    );
    assert_eq!(
        refused.code,
        client::ErrorCode::WorkflowAlreadyExists as i32
    );
    assert_eq!(refused.run_id, "run-0");
    assert!(!refused.retryable);
}

/// A query's arguments and answer cross as the bytes they are.
#[tokio::test]
async fn a_query_crosses_as_bytes() {
    let client = protocol_client(Engine::default()).await;
    let answer = call(
        &client,
        on(Call::Query(client::Query {
            workflow: Some(client::WorkflowRef {
                workflow_id: "order-7".into(),
                ..Default::default()
            }),
            query_name: "status".into(),
            args: b"[1,2]".to_vec(),
            ..Default::default()
        })),
    )
    .await;
    assert_eq!(answer, Answer::Value(b"[1,2]".to_vec()));
}

fn order_7() -> Option<client::WorkflowRef> {
    Some(client::WorkflowRef {
        workflow_id: "order-7".into(),
        ..Default::default()
    })
}

/// A query an engine that is stopping could not take is sent again and
/// answered: a query changes nothing.
#[tokio::test]
async fn a_query_an_engine_could_not_take_is_sent_again() {
    let engine = Engine::default();
    let client = protocol_client(engine.clone()).await;
    let answer = call(
        &client,
        on(Call::Query(client::Query {
            workflow: order_7(),
            query_name: "after-stop".into(),
            args: b"[1]".to_vec(),
            ..Default::default()
        })),
    )
    .await;
    assert_eq!(answer, Answer::Value(b"[1]".to_vec()));
    assert_eq!(engine.queries.lock().unwrap().len(), 2);
}

/// An update an engine that is stopping could not take is sent again under
/// the same update id, so it is one update, never two; a different update
/// gets an id of its own.
#[tokio::test]
async fn an_update_is_sent_again_under_the_same_update_id() {
    let engine = Engine::default();
    let client = protocol_client(engine.clone()).await;
    let update = |name: &str| {
        on(Call::Update(client::Update {
            workflow: order_7(),
            update_name: name.into(),
            args: b"{\"qty\":2}".to_vec(),
            ..Default::default()
        }))
    };
    let answer = call(&client, update("add_item")).await;
    assert_eq!(answer, Answer::Value(b"{\"qty\":2}".to_vec()));
    call(&client, update("add_item")).await;

    let ids: Vec<String> = engine
        .updates
        .lock()
        .unwrap()
        .iter()
        .map(|sent| sent.update_id.clone())
        .collect();
    assert_eq!(ids.len(), 3, "{ids:?}");
    assert!(!ids[0].is_empty());
    assert_eq!(ids[0], ids[1], "the second attempt is the same update");
    assert_ne!(ids[1], ids[2], "another update has an id of its own");
}

/// An update the caller names is sent under the caller's id, on every
/// attempt.
#[tokio::test]
async fn an_update_keeps_the_id_its_caller_gave_it() {
    let engine = Engine::default();
    let client = protocol_client(engine.clone()).await;
    let answer = call(
        &client,
        on(Call::Update(client::Update {
            workflow: order_7(),
            update_name: "add_item".into(),
            update_id: "order-7-add-1".into(),
            ..Default::default()
        })),
    )
    .await;
    assert!(matches!(answer, Answer::Value(_)), "{answer:?}");
    let ids: Vec<String> = engine
        .updates
        .lock()
        .unwrap()
        .iter()
        .map(|sent| sent.update_id.clone())
        .collect();
    assert_eq!(ids, ["order-7-add-1", "order-7-add-1"]);
}

/// An UNAVAILABLE the engine did not mark as taken back undelivered (a
/// broken connection or relay, an engine that is down or older) is the
/// caller's at once: the call may have reached a worker.
#[tokio::test]
async fn a_bare_unavailable_is_not_sent_again() {
    let engine = Engine::default();
    let client = protocol_client(engine.clone()).await;
    let refused = error(
        call(
            &client,
            on(Call::Query(client::Query {
                workflow: order_7(),
                query_name: "unreachable".into(),
                ..Default::default()
            })),
        )
        .await,
    );
    assert!(refused.retryable, "{refused:?}");
    assert_eq!(engine.queries.lock().unwrap().len(), 1);
}

/// Only a call the engine took back undelivered is sent again: an engine's
/// answer about the workflow, such as a refusal, is the caller's at once.
#[tokio::test]
async fn an_update_refused_is_not_sent_again() {
    let engine = Engine::default();
    let client = protocol_client(engine.clone()).await;
    let update = || {
        on(Call::Update(client::Update {
            workflow: order_7(),
            update_name: "refused".into(),
            ..Default::default()
        }))
    };
    // The first is answered UNAVAILABLE, then refused.
    error(call(&client, update()).await);
    error(call(&client, update()).await);
    assert_eq!(engine.updates.lock().unwrap().len(), 3);
}

/// An update the workflow failed is its own error, with the workflow's own
/// message and the type of error it raised, never an internal one. An engine
/// that does not tell a refusal apart gets UPDATE_FAILED.
#[tokio::test]
async fn an_update_the_workflow_failed_is_named_with_its_error_type() {
    let client = protocol_client(Engine::default()).await;
    let update = || {
        on(Call::Update(client::Update {
            workflow: order_7(),
            update_name: "rejected".into(),
            ..Default::default()
        }))
    };
    // The first is answered UNAVAILABLE, then failed by the workflow.
    let failed = error(call(&client, update()).await);
    assert_eq!(failed.code, client::ErrorCode::UpdateFailed as i32);
    assert_eq!(failed.error_type, "ValueError");
    assert_eq!(failed.message, "quantity must be positive");
    assert!(!failed.retryable);

    // An engine that says the workflow refused it before applying it.
    let turned_away = error(
        call(
            &client,
            on(Call::Update(client::Update {
                workflow: order_7(),
                update_name: "turned-away".into(),
                ..Default::default()
            })),
        )
        .await,
    );
    assert_eq!(turned_away.code, client::ErrorCode::UpdateRejected as i32);
    assert_eq!(turned_away.error_type, "");
    assert_eq!(turned_away.message, "the order has shipped");
}

/// A refusal keeps the engine's status code; a call that cannot be decoded,
/// names no operation or no workflow is the caller's mistake.
#[tokio::test]
async fn refusals_and_malformed_calls_are_typed_errors() {
    let client = protocol_client(Engine::default()).await;

    let refused = error(
        call(
            &client,
            on(Call::Terminate(client::Terminate {
                workflow: Some(client::WorkflowRef {
                    workflow_id: "order-7".into(),
                    ..Default::default()
                }),
                reason: "done".into(),
                ..Default::default()
            })),
        )
        .await,
    );
    assert_eq!(refused.code, client::ErrorCode::Unimplemented as i32);

    let undecodable = client.call(&[0xff, 0xff, 0xff]).await;
    let undecodable = error(
        client::ClientAnswer::decode(undecodable.as_slice())
            .unwrap()
            .answer
            .unwrap(),
    );
    assert_eq!(undecodable.code, client::ErrorCode::InvalidArgument as i32);

    let empty = error(call(&client, client::ClientCall::default()).await);
    assert_eq!(empty.code, client::ErrorCode::InvalidArgument as i32);

    let nameless = error(call(&client, on(Call::GetStatus(client::GetStatus::default()))).await);
    assert_eq!(nameless.code, client::ErrorCode::InvalidArgument as i32);
}

/// Waiting for the result of a workflow the engine does not know is a
/// missing workflow, with the code every SDK reads for it.
#[tokio::test]
async fn waiting_on_a_missing_workflow_is_workflow_not_found() {
    let client = protocol_client(Engine::default()).await;
    let missing = error(
        call(
            &client,
            on(Call::WaitForResult(client::WaitForResult {
                workflow: Some(client::WorkflowRef {
                    workflow_id: "order-7".into(),
                    ..Default::default()
                }),
                ..Default::default()
            })),
        )
        .await,
    );
    assert_eq!(missing.code, client::ErrorCode::WorkflowNotFound as i32);
}

/// No run is listed as unknown, so a list filtered by unknown alone answers
/// an empty page, without asking the engine (which would list every run).
#[tokio::test]
async fn a_list_by_unknown_alone_lists_no_run() {
    let client = protocol_client(Engine::default()).await;
    let answer = call(
        &client,
        on(Call::ListWorkflows(client::ListWorkflows {
            statuses: vec![client::WorkflowStatus::Unknown as i32],
            ..Default::default()
        })),
    )
    .await;
    match answer {
        Answer::Page(page) => {
            assert!(page.workflows.is_empty());
            assert!(page.next_page_token.is_empty());
        }
        other => panic!("expected an empty page, got {other:?}"),
    }
}

/// A run stream read reaches the engine with where to start and how long to
/// wait, and answers with the chunks, where to read next, and the run that
/// replaced a closed one.
#[tokio::test]
async fn a_run_stream_read_crosses_both_ways() {
    let engine = Engine::default();
    let client = protocol_client(engine.clone()).await;

    let answer = call(
        &client,
        on(Call::ReadStream(client::ReadStream {
            owner: Some(client::read_stream::Owner::Workflow(client::WorkflowRef {
                workflow_id: "chat-1".into(),
                ..Default::default()
            })),
            stream: "tokens".into(),
            offset: 4,
            max_chunks: 50,
            wait: Some(orcher_proto::prost_types::Duration {
                seconds: 30,
                nanos: 0,
            }),
            ..Default::default()
        })),
    )
    .await;
    let Answer::StreamChunks(read) = answer else {
        panic!("expected chunks, got {answer:?}");
    };
    let text: Vec<_> = read
        .chunks
        .iter()
        .map(|chunk| String::from_utf8_lossy(&chunk.data).into_owned())
        .collect();
    assert_eq!(text, ["Good", "lo"]);
    assert_eq!(
        (
            read.chunks[0].offset,
            read.chunks[0].attempt,
            read.chunks[0].task_id.as_str()
        ),
        (4, 2, "ask_0")
    );
    assert!(read.chunks[0].written_at.is_some());
    assert_eq!(read.next_offset, 6);
    assert!(read.closed);
    assert_eq!(
        (read.run_id.as_str(), read.successor_run_id.as_str()),
        ("run-1", "run-2")
    );

    let sent = engine.reads.lock().unwrap()[0].clone();
    assert_eq!(
        (
            sent.workflow_id.as_str(),
            sent.execution_id.as_str(),
            sent.stream.as_str(),
            sent.offset,
            sent.max_chunks,
            sent.wait.map(|w| w.seconds),
        ),
        ("chat-1", "", "tokens", 4, 50, Some(30))
    );
}

/// A read that names no owner, or an actor with no key, is refused.
#[tokio::test]
async fn a_stream_read_without_an_owner_is_refused() {
    let client = protocol_client(Engine::default()).await;
    let ownerless = error(call(&client, on(Call::ReadStream(client::ReadStream::default()))).await);
    assert_eq!(ownerless.code, client::ErrorCode::InvalidArgument as i32);
    let keyless = error(
        call(
            &client,
            on(Call::ReadStream(client::ReadStream {
                owner: Some(client::read_stream::Owner::Actor(client::ActorRef {
                    actor_name: "chat".into(),
                    ..Default::default()
                })),
                ..Default::default()
            })),
        )
        .await,
    );
    assert_eq!(keyless.code, client::ErrorCode::InvalidArgument as i32);
}
