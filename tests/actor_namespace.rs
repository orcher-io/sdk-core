//! A client's actor calls name the connection's namespace: an actor, its
//! operations and its streams belong to one namespace.

use std::sync::{Arc, Mutex};

use orcher_proto::orcher::v1::actor_service_server::{ActorService, ActorServiceServer};
use orcher_proto::orcher::v1::*;
use orcher_sdk_core::{ConnectOptions, Connection};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

/// The namespace each call named, with its method.
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<(&'static str, String)>>>);

#[tonic::async_trait]
impl ActorService for Recorder {
    async fn invoke_operation(
        &self,
        request: Request<InvokeOperationRequest>,
    ) -> Result<Response<InvokeOperationResponse>, Status> {
        let namespace = request.into_inner().namespace;
        self.0.lock().unwrap().push(("invoke", namespace));
        Err(Status::unavailable("recorded"))
    }

    async fn read_actor_stream(
        &self,
        request: Request<ReadActorStreamRequest>,
    ) -> Result<Response<ReadActorStreamResponse>, Status> {
        let namespace = request.into_inner().namespace;
        self.0.lock().unwrap().push(("read_stream", namespace));
        Err(Status::unavailable("recorded"))
    }
}

#[tokio::test]
async fn a_clients_actor_calls_name_its_namespace() {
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
    let client =
        Connection::lazy(ConnectOptions::new(format!("http://{addr}")).with_namespace("shop"))
            .unwrap()
            .actor_client();

    let _ = client
        .invoke_operation("Cart".into(), "k".into(), "op".into(), vec![], None, None)
        .await;
    let _ = client
        .read_actor_stream("Cart", "k", None, Default::default())
        .await;

    assert_eq!(
        recorder.0.lock().unwrap().as_slice(),
        [
            ("invoke", "shop".to_string()),
            ("read_stream", "shop".to_string())
        ]
    );
}
