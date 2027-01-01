//! The warning for a workflow started on a queue no worker polls: the
//! client asks the engine once per namespace and queue, beside the start,
//! and warns only when no workflow worker polled it.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orcher_proto::orcher::v1::workflow_service_server::{WorkflowService, WorkflowServiceServer};
use orcher_proto::orcher::v1::*;
use orcher_sdk_core::{ConnectOptions, Connection};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

/// Starts every workflow. Asked about a queue, answers as `answer` says.
#[derive(Clone)]
struct Engine {
    answer: Answer,
    asked: Arc<Mutex<Vec<DescribeTaskQueueRequest>>>,
}

#[derive(Clone, Copy)]
enum Answer {
    NoPoller,
    WorkflowPoller,
    /// An engine from before the question.
    Unknown,
}

#[tonic::async_trait]
impl WorkflowService for Engine {
    async fn start_workflow(
        &self,
        request: Request<StartWorkflowRequest>,
    ) -> Result<Response<StartWorkflowResponse>, Status> {
        Ok(Response::new(StartWorkflowResponse {
            workflow_id: request.into_inner().workflow_id,
            execution_id: "run-1".into(),
            ..Default::default()
        }))
    }

    async fn describe_task_queue(
        &self,
        request: Request<DescribeTaskQueueRequest>,
    ) -> Result<Response<DescribeTaskQueueResponse>, Status> {
        self.asked.lock().unwrap().push(request.into_inner());
        let pollers = match self.answer {
            Answer::Unknown => return Err(Status::unimplemented("not on this engine")),
            Answer::NoPoller => vec![TaskQueuePoller {
                // A task worker does not serve a start.
                kind: TaskQueuePollerKind::Task as i32,
                ..Default::default()
            }],
            Answer::WorkflowPoller => vec![TaskQueuePoller {
                kind: TaskQueuePollerKind::Workflow as i32,
                ..Default::default()
            }],
        };
        Ok(Response::new(DescribeTaskQueueResponse {
            pollers,
            pollers_seen_within: Some(orcher_proto::prost_types::Duration {
                seconds: 60,
                nanos: 0,
            }),
            ..Default::default()
        }))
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

/// The warnings logged while `run` runs.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        if *event.metadata().level() != tracing::Level::WARN {
            return;
        }
        struct Message<'a>(&'a mut String);
        impl tracing::field::Visit for Message<'_> {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    *self.0 = format!("{value:?}");
                }
            }
        }
        let mut message = String::new();
        event.record(&mut Message(&mut message));
        self.0.lock().unwrap().push(message);
    }
}

/// Starts three workflows on "orders" and one on "invoices", each in its
/// own namespace-less client, and returns what the engine was asked and
/// the warnings logged.
async fn start_some(
    answer: Answer,
    options: impl FnOnce(ConnectOptions) -> ConnectOptions,
) -> (Vec<DescribeTaskQueueRequest>, Vec<String>) {
    use tracing_subscriber::layer::SubscriberExt;
    let warnings = Warnings::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
    let engine = Engine {
        answer,
        asked: Arc::default(),
    };
    let addr = serve(engine.clone()).await;
    let connection = Connection::connect(options(
        ConnectOptions::new(format!("http://{addr}")).with_namespace("payments"),
    ))
    .await
    .unwrap();
    let workflows = connection.workflow_client();
    for (id, queue) in [
        ("order-1", "orders"),
        ("order-2", "orders"),
        ("invoice-1", "invoices"),
    ] {
        workflows
            .start_workflow_raw(id, "Checkout", queue, b"{}".to_vec())
            .await
            .unwrap();
        // The question is asked beside the start: let it settle.
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Another client of the same connection shares what was asked.
    connection
        .workflow_client()
        .start_workflow_raw("order-3", "Checkout", "orders", b"{}".to_vec())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let asked = engine.asked.lock().unwrap().clone();
    let logged = warnings.0.lock().unwrap().clone();
    (asked, logged)
}

fn queues(asked: &[DescribeTaskQueueRequest]) -> Vec<(&str, &str)> {
    asked
        .iter()
        .map(|ask| (ask.namespace.as_str(), ask.task_queue.as_str()))
        .collect()
}

#[tokio::test]
async fn a_queue_no_workflow_worker_polls_is_warned_of_once() {
    let (asked, warnings) = start_some(Answer::NoPoller, |options| options).await;
    assert_eq!(
        queues(&asked),
        [("payments", "orders"), ("payments", "invoices")]
    );
    assert_eq!(
        warnings,
        [
            "No worker has polled queue orders in namespace payments in the last minute. The \
             run will wait until one does. Is the worker on another namespace or queue name?",
            "No worker has polled queue invoices in namespace payments in the last minute. The \
             run will wait until one does. Is the worker on another namespace or queue name?",
        ]
    );
}

#[tokio::test]
async fn a_queue_a_workflow_worker_polls_is_asked_about_once_and_not_warned_of() {
    let (asked, warnings) = start_some(Answer::WorkflowPoller, |options| options).await;
    assert_eq!(
        queues(&asked),
        [("payments", "orders"), ("payments", "invoices")]
    );
    assert!(warnings.is_empty(), "{warnings:?}");
}

#[tokio::test]
async fn an_engine_without_the_question_is_asked_once() {
    let (asked, warnings) = start_some(Answer::Unknown, |options| options).await;
    assert_eq!(queues(&asked), [("payments", "orders")]);
    assert!(warnings.is_empty(), "{warnings:?}");
}

#[tokio::test]
async fn a_check_turned_off_asks_nothing() {
    let (asked, warnings) = start_some(Answer::NoPoller, |options| {
        options.with_task_queue_check(false)
    })
    .await;
    assert!(asked.is_empty());
    assert!(warnings.is_empty(), "{warnings:?}");
}
