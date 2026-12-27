//! An actor operation's call lasts as long as the operation may, so the
//! engine's answer that it timed out arrives before the call is cut; every
//! other client call keeps the usual deadline.

use std::sync::{Arc, Mutex};

use orcher_proto::orcher::v1::actor_service_server::{ActorService, ActorServiceServer};
use orcher_proto::orcher::v1::*;
use orcher_sdk_core::{ConnectOptions, Connection};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

/// A call's method, with the `grpc-timeout` it carried.
type Call = (&'static str, Option<String>);

/// The calls made, in order.
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<Call>>>);

impl Recorder {
    fn record<T>(&self, method: &'static str, request: &Request<T>) {
        let timeout = request
            .metadata()
            .get("grpc-timeout")
            .map(|value| value.to_str().unwrap().to_string());
        self.0.lock().unwrap().push((method, timeout));
    }
}

#[tonic::async_trait]
impl ActorService for Recorder {
    async fn invoke_operation(
        &self,
        request: Request<InvokeOperationRequest>,
    ) -> Result<Response<InvokeOperationResponse>, Status> {
        self.record("invoke", &request);
        Err(Status::unavailable("recorded"))
    }

    async fn read_actor_stream(
        &self,
        request: Request<ReadActorStreamRequest>,
    ) -> Result<Response<ReadActorStreamResponse>, Status> {
        self.record("read_stream", &request);
        Err(Status::unavailable("recorded"))
    }
}

/// Seconds in a `grpc-timeout` value, whatever unit it was sent in.
fn seconds(value: &str) -> f64 {
    let (amount, unit) = value.split_at(value.len() - 1);
    let amount: f64 = amount.parse().unwrap();
    amount
        * match unit {
            "H" => 3600.0,
            "M" => 60.0,
            "S" => 1.0,
            "m" => 1e-3,
            "u" => 1e-6,
            "n" => 1e-9,
            other => panic!("unit {other}"),
        }
}

#[tokio::test]
async fn an_actor_operations_call_outlasts_its_timeout() {
    let recorder = Recorder::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let service = ActorServiceServer::new(recorder.clone());
    tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let client = Connection::lazy(ConnectOptions::new(format!("http://{addr}")))
        .unwrap()
        .actor_client();

    // Ten minutes: past the 180 s a client call is otherwise given.
    let _ = client
        .invoke_operation(
            "Cart".into(),
            "k".into(),
            "op".into(),
            vec![],
            Some(600_000),
            None,
        )
        .await;
    // No timeout: the engine's default applies, and the call gets the usual
    // deadline.
    let _ = client
        .invoke_operation("Cart".into(), "k".into(), "op".into(), vec![], None, None)
        .await;
    let _ = client
        .read_actor_stream("Cart", "k", None, Default::default())
        .await;

    let calls = recorder.0.lock().unwrap().clone();
    let deadlines: Vec<(&str, f64)> = calls
        .iter()
        .map(|(method, timeout)| {
            let timeout = timeout
                .as_deref()
                .unwrap_or_else(|| panic!("{method} has no deadline"));
            (*method, seconds(timeout))
        })
        .collect();
    assert_eq!(deadlines.len(), 3, "{calls:?}");
    // Sent with the time already spent taken off, so a little under.
    let near = |got: f64, want: f64| got <= want && got > want - 5.0;
    assert!(near(deadlines[0].1, 610.0), "{calls:?}");
    assert!(near(deadlines[1].1, 180.0), "{calls:?}");
    assert!(near(deadlines[2].1, 180.0), "{calls:?}");
}
