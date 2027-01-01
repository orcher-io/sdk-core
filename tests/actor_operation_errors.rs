//! A failed actor operation is an error of its own, naming the actor, the
//! operation and the code and type of error it failed with.

use orcher_proto::orcher::v1::actor_service_server::{ActorService, ActorServiceServer};
use orcher_proto::orcher::v1::*;
use orcher_sdk_core::{ConnectOptions, Connection, Error, ErrorCode};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

/// Fails every operation named "charge", times out "slow".
#[derive(Clone, Default)]
struct Engine;

#[tonic::async_trait]
impl ActorService for Engine {
    async fn invoke_operation(
        &self,
        request: Request<InvokeOperationRequest>,
    ) -> Result<Response<InvokeOperationResponse>, Status> {
        let response = match request.into_inner().operation.as_str() {
            "slow" => InvokeOperationResponse {
                status: ExecutionStatus::Timeout as i32,
                ..Default::default()
            },
            _ => InvokeOperationResponse {
                status: ExecutionStatus::Error as i32,
                error_message: "card declined".into(),
                error_code: "DECLINED".into(),
                error_type: "CardDeclined".into(),
                ..Default::default()
            },
        };
        Ok(Response::new(response))
    }
}

async fn client() -> orcher_sdk_core::client::actor::ActorClient {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        Server::builder()
            .add_service(ActorServiceServer::new(Engine))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    Connection::lazy(ConnectOptions::new(format!("http://{addr}")))
        .unwrap()
        .actor_client()
}

#[tokio::test]
async fn a_failed_operation_names_the_actor_and_its_code() {
    let error = client()
        .await
        .invoke_operation(
            "Wallet".into(),
            "w-7".into(),
            "charge".into(),
            vec![],
            None,
            None,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::ActorOperationFailed);
    assert_eq!(
        error.to_string(),
        "Actor operation Wallet.charge on key 'w-7' failed: card declined (code DECLINED)"
    );
    let Error::ActorOperationFailed(failure) = error else {
        panic!("not an actor failure");
    };
    assert_eq!(
        (
            failure.actor.as_str(),
            failure.error_code.as_str(),
            failure.error_type.as_deref()
        ),
        ("Wallet", "DECLINED", Some("CardDeclined"))
    );
}

/// An operation that timed out keeps the error it had: only a handler's own
/// failure is an actor failure.
#[tokio::test]
async fn an_operation_that_timed_out_keeps_its_error() {
    let error = client()
        .await
        .invoke_operation(
            "Wallet".into(),
            "w-7".into(),
            "slow".into(),
            vec![],
            None,
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::WorkflowExecutionFailed { .. }),
        "{error:?}"
    );
    assert_eq!(
        error.to_string(),
        "Workflow execution failed: Actor operation Wallet.slow on key 'w-7' timed out"
    );
}

/// A language SDK can build these errors for its own tests.
#[test]
fn an_sdk_can_build_the_errors() {
    use orcher_sdk_core::ActorOperationFailure;
    let actor: Error = ActorOperationFailure::new("Wallet", "w-7", "charge", "card declined")
        .with_error_type("CardDeclined")
        .with_error_code("DECLINED")
        .into();
    assert_eq!(actor.code(), ErrorCode::ActorOperationFailed);
    assert_eq!(actor.error_type(), Some("CardDeclined"));
    let rejected = Error::update_rejected("shipped", None);
    assert_eq!(rejected.code(), ErrorCode::UpdateRejected);
    let failed = Error::update_failed("boom", Some("ValueError".into()));
    assert_eq!(failed.code(), ErrorCode::UpdateFailed);
    assert_eq!(failed.application_message(), Some("boom"));
}
