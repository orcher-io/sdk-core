//! A namespace's retention period reaches the engine in the field it
//! applies, from the Rust client and from the client protocol alike, also
//! when an SDK sends it only in the deprecated field, and comes back in the
//! namespace's answer.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use orcher_proto::client::v1 as client;
use orcher_proto::client::v1::client_answer::Answer;
use orcher_proto::client::v1::client_call::Call;
use orcher_proto::orcher::v1::namespace_service_server::{
    NamespaceService, NamespaceServiceServer,
};
use orcher_proto::orcher::v1::*;
use orcher_proto::prost::Message;
use orcher_sdk_core::{ConnectOptions, Connection, NamespaceSettings};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

/// Records each creation and update; answers with a namespace that keeps
/// runs 7 days.
#[derive(Clone, Default)]
struct Engine {
    creates: Arc<Mutex<Vec<CreateNamespaceRequest>>>,
    updates: Arc<Mutex<Vec<UpdateNamespaceRequest>>>,
}

fn kept_a_week(name: String) -> Option<NamespaceInfo> {
    Some(NamespaceInfo {
        name,
        retention_period_days: 30,
        retention_days: Some(7),
        ..Default::default()
    })
}

#[tonic::async_trait]
impl NamespaceService for Engine {
    async fn create_namespace(
        &self,
        request: Request<CreateNamespaceRequest>,
    ) -> Result<Response<CreateNamespaceResponse>, Status> {
        let request = request.into_inner();
        let name = request.name.clone();
        self.creates.lock().unwrap().push(request);
        Ok(Response::new(CreateNamespaceResponse {
            namespace: kept_a_week(name),
            ..Default::default()
        }))
    }

    async fn get_namespace(
        &self,
        request: Request<GetNamespaceRequest>,
    ) -> Result<Response<GetNamespaceResponse>, Status> {
        Ok(Response::new(GetNamespaceResponse {
            namespace: kept_a_week(request.into_inner().name),
            ..Default::default()
        }))
    }

    async fn list_namespaces(
        &self,
        _: Request<ListNamespacesRequest>,
    ) -> Result<Response<ListNamespacesResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn update_namespace(
        &self,
        request: Request<UpdateNamespaceRequest>,
    ) -> Result<Response<UpdateNamespaceResponse>, Status> {
        let request = request.into_inner();
        let name = request.name.clone();
        self.updates.lock().unwrap().push(request);
        Ok(Response::new(UpdateNamespaceResponse {
            namespace: kept_a_week(name),
            ..Default::default()
        }))
    }

    async fn deprecate_namespace(
        &self,
        _: Request<DeprecateNamespaceRequest>,
    ) -> Result<Response<DeprecateNamespaceResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn delete_namespace(
        &self,
        _: Request<DeleteNamespaceRequest>,
    ) -> Result<Response<DeleteNamespaceResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }
}

async fn serve(engine: Engine) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(NamespaceServiceServer::new(engine))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    addr
}

#[tokio::test]
async fn the_rust_client_sends_the_retention_period_the_engine_applies() {
    let engine = Engine::default();
    let addr = serve(engine.clone()).await;
    let namespaces = Connection::lazy(ConnectOptions::new(format!("http://{addr}")))
        .unwrap()
        .namespace_client();

    let created = namespaces.create_namespace("shop", 7).await.unwrap();
    assert_eq!(created.retention_days, Some(7));
    assert_eq!(created.retention_period_days, 30);
    namespaces.create_namespace("plain", 0).await.unwrap();
    namespaces
        .create_namespace_with(
            "billing",
            NamespaceSettings::new()
                .with_description("invoices")
                .with_retention_days(90),
        )
        .await
        .unwrap();
    let creates = engine.creates.lock().unwrap().clone();
    assert_eq!(creates[0].retention_days, Some(7));
    assert_eq!(
        creates[1].retention_days, None,
        "0 is the engine's own period"
    );
    assert_eq!(creates[2].retention_days, Some(90));
    assert_eq!(creates[2].description, "invoices");
    assert_eq!(creates[2].retention_period_days, 0);

    namespaces
        .update_namespace("shop", "", "", 14)
        .await
        .unwrap();
    namespaces
        .update_namespace("shop", "new text", "", 0)
        .await
        .unwrap();
    namespaces
        .update_namespace_with("shop", NamespaceSettings::new().with_retention_days(0))
        .await
        .unwrap();
    let updates = engine.updates.lock().unwrap().clone();
    assert_eq!(updates[0].retention_days, Some(14));
    assert_eq!(updates[1].retention_days, None, "0 leaves it as it is");
    assert_eq!(
        updates[2].retention_days,
        Some(0),
        "back to the engine's period"
    );
    assert_eq!(updates[2].description, "");
}

#[tokio::test]
async fn the_client_protocol_carries_both_retention_fields_as_sent() {
    let engine = Engine::default();
    let addr = serve(engine.clone()).await;
    let protocol = Connection::lazy(ConnectOptions::new(format!("http://{addr}")))
        .unwrap()
        .protocol_client();
    let call = |call: Call| {
        let protocol = protocol.clone();
        async move {
            let call = client::ClientCall {
                call: Some(call),
                ..Default::default()
            };
            let bytes = protocol.call(&call.encode_to_vec()).await;
            client::ClientAnswer::decode(bytes.as_slice())
                .unwrap()
                .answer
                .unwrap()
        }
    };

    let answer = call(Call::CreateNamespace(client::CreateNamespace {
        name: "shop".into(),
        retention_period_days: 30,
        retention_days: Some(7),
        ..Default::default()
    }))
    .await;
    let Answer::Namespace(namespace) = answer else {
        panic!("not a namespace: {answer:?}");
    };
    assert_eq!(namespace.retention_days, Some(7));
    assert_eq!(
        namespace.retention_period_days, 7,
        "the old field says the period that applies"
    );
    // Only the old field, as the SDKs released before retention_days send
    // their caller's period: it goes in the field the engine applies too.
    call(Call::CreateNamespace(client::CreateNamespace {
        name: "old".into(),
        retention_period_days: 30,
        ..Default::default()
    }))
    .await;
    let creates = engine.creates.lock().unwrap().clone();
    assert_eq!(
        (creates[0].retention_period_days, creates[0].retention_days),
        (30, Some(7))
    );
    assert_eq!(
        (creates[1].retention_period_days, creates[1].retention_days),
        (30, Some(30))
    );

    call(Call::UpdateNamespace(client::UpdateNamespace {
        name: "shop".into(),
        retention_days: Some(0),
        ..Default::default()
    }))
    .await;
    call(Call::UpdateNamespace(client::UpdateNamespace {
        name: "shop".into(),
        retention_period_days: 14,
        ..Default::default()
    }))
    .await;
    call(Call::UpdateNamespace(client::UpdateNamespace {
        name: "shop".into(),
        description: "new text".into(),
        ..Default::default()
    }))
    .await;
    let updates = engine.updates.lock().unwrap().clone();
    assert_eq!(updates[0].retention_days, Some(0));
    assert_eq!(updates[1].retention_days, Some(14));
    assert_eq!(updates[2].retention_days, None, "no change");

    let answer = call(Call::GetNamespace(client::GetNamespace {
        name: "shop".into(),
        ..Default::default()
    }))
    .await;
    let Answer::Namespace(namespace) = answer else {
        panic!("not a namespace: {answer:?}");
    };
    assert_eq!(namespace.retention_days, Some(7));
}
