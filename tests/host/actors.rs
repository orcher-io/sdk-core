//! Actors run through the host against a fake engine: handlers registered,
//! operations handed over by pull and reported with their failure types,
//! state read and written, every call with the worker's credentials.

use crate::common::typed::TypedWork;
use std::time::Duration;

use crate::common::Engine;
use orcher_proto::host::v1::{actor_result, ActorMode, ActorResult};
use orcher_proto::kernel::v1::{Failure, Payload};
use orcher_proto::orcher::v1::{ActorOperation, OperationMode};
use orcher_sdk_core::{ActorHandler, Host, HostConfig, Registrations, StateScope};

fn handlers() -> Registrations {
    Registrations::default().with_actor_handlers([
        ActorHandler::exclusive("Cart", "add_item"),
        ActorHandler::shared("Cart", "total"),
    ])
}

async fn actor_worker(engine: &Engine) -> Host {
    let addr = engine.serve().await;
    Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(std::time::Duration::from_millis(300))
            .with_namespace("shop")
            .with_api_key("key-1")
            .with_organization_id("org-1")
            .with_sdk("orcher-sdk-test", "1.2.3"),
        handlers(),
    )
    .await
    .unwrap()
}

async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    for _ in 0..1500 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what} did not happen in time");
}

fn operation(id: &str, mode: OperationMode) -> ActorOperation {
    ActorOperation {
        operation_id: id.into(),
        execution_id: format!("{id}-exec"),
        actor_name: "Cart".into(),
        key: "user-7".into(),
        operation: "add_item".into(),
        payload: br#"{"sku":"A1"}"#.to_vec(),
        mode: mode as i32,
        ..Default::default()
    }
}

/// The worker's handlers are registered, with their modes and what the
/// worker is, before any operation is polled for.
#[tokio::test]
async fn the_handlers_are_registered_with_their_modes() {
    let engine = Engine::default();
    let host = actor_worker(&engine).await;

    let registration = engine.script().handler_registrations[0].clone();
    assert_eq!(registration.service_id, host.config().identity);
    let handlers: Vec<(String, String, i32)> = registration
        .handlers
        .iter()
        .map(|handler| {
            (
                handler.actor_name.clone(),
                handler.operation.clone(),
                handler.mode,
            )
        })
        .collect();
    assert_eq!(
        handlers,
        [
            (
                "Cart".into(),
                "add_item".into(),
                OperationMode::Exclusive as i32
            ),
            ("Cart".into(), "total".into(), OperationMode::Shared as i32),
        ]
    );
    assert_eq!(registration.metadata["namespace"], "shop");
    assert_eq!(registration.metadata["task_queue"], "orders");
    assert_eq!(registration.metadata["sdk"], "orcher-sdk-test");
    host.shutdown().await;
}

/// An operation reaches the language whole, and its value and failures reach
/// the engine; a failure keeps the type the language gave it.
#[tokio::test]
async fn operations_and_their_results_round_trip() {
    let engine = Engine::default();
    engine.script().actor_operations = vec![
        operation("op-1", OperationMode::Shared),
        operation("op-2", OperationMode::Exclusive),
    ];
    let host = actor_worker(&engine).await;

    let first = host
        .typed()
        .next_actor_operation()
        .await
        .expect("an operation");
    let second = host
        .typed()
        .next_actor_operation()
        .await
        .expect("an operation");
    assert_eq!(first.operation_id, "op-1");
    assert_eq!(first.mode, ActorMode::Shared as i32);
    assert_eq!(second.mode, ActorMode::Exclusive as i32);
    assert_eq!(
        (first.actor_name.as_str(), first.key.as_str()),
        ("Cart", "user-7")
    );
    assert_eq!(first.payload.as_ref().unwrap().data, br#"{"sku":"A1"}"#);

    host.typed()
        .complete_actor_operation(ActorResult {
            operation_id: "op-1".into(),
            execution_id: "op-1-exec".into(),
            result: Some(actor_result::Result::Value(Payload {
                data: b"42".to_vec(),
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();
    host.typed()
        .complete_actor_operation(ActorResult {
            operation_id: "op-2".into(),
            execution_id: "op-2-exec".into(),
            result: Some(actor_result::Result::Failure(Failure {
                message: "out of stock".into(),
                error_type: "OutOfStock".into(),
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();

    eventually("both completions", || {
        engine.script().actor_completions.len() == 2
    })
    .await;
    let completions = engine.script().actor_completions.clone();
    let done = |id: &str| {
        completions
            .iter()
            .find(|done| done.operation_id == id)
            .unwrap()
    };
    assert_eq!(done("op-1").result, b"42");
    assert_eq!(done("op-2").error_code, "OutOfStock");
    assert_eq!(done("op-2").error_message, "out of stock");

    // An answer to an operation already answered is refused.
    let again = host
        .typed()
        .complete_actor_operation(ActorResult {
            operation_id: "op-1".into(),
            execution_id: "op-1-exec".into(),
            result: Some(actor_result::Result::Value(Payload::default())),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(again.to_string().contains("no actor operation"), "{again}");
    host.shutdown().await;
}

/// State is read, written conditionally, listed and deleted through the
/// host.
#[tokio::test]
async fn actor_state_round_trips_through_the_host() {
    let engine = Engine::default();
    let host = actor_worker(&engine).await;
    let scope = StateScope::new("Cart", "user-7", "op-1-exec");

    assert_eq!(host.get_actor_state(&scope, "items").await.unwrap(), None);
    let version = host
        .set_actor_state(&scope, "items", b"[1]".to_vec(), None)
        .await
        .unwrap();
    host.set_actor_state(&scope, "item_count", b"1".to_vec(), None)
        .await
        .unwrap();
    let stored = host
        .get_actor_state(&scope, "items")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (stored.value.as_slice(), stored.version.as_str()),
        (&b"[1]"[..], version.as_str())
    );

    // A write expecting a version that is no longer current is refused.
    host.set_actor_state(&scope, "items", b"[1,2]".to_vec(), Some(&version))
        .await
        .unwrap();
    assert!(host
        .set_actor_state(&scope, "items", b"[9]".to_vec(), Some(&version))
        .await
        .is_err());

    assert_eq!(
        host.actor_state_keys(&scope, "item").await.unwrap(),
        ["item_count", "items"]
    );
    assert!(host.delete_actor_state(&scope, "items").await.unwrap());
    assert!(!host.delete_actor_state(&scope, "items").await.unwrap());
    host.shutdown().await;
}

/// A write and a deletion name the operation making them, so the engine
/// owning the instance can refuse them once that operation is no longer the
/// one it runs; a scope without an operation names none.
#[tokio::test]
async fn state_writes_name_the_operation_making_them() {
    let engine = Engine::default();
    let host = actor_worker(&engine).await;
    let scope = StateScope::new("Cart", "user-7", "op-1-exec").with_operation_id("node-a.op-1");

    host.set_actor_state(&scope, "items", b"[1]".to_vec(), None)
        .await
        .unwrap();
    host.delete_actor_state(&scope, "items").await.unwrap();
    let outside = StateScope::new("Cart", "user-7", "");
    host.set_actor_state(&outside, "items", b"[2]".to_vec(), None)
        .await
        .unwrap();

    assert_eq!(
        engine.script().state_write_operations,
        ["node-a.op-1", "node-a.op-1", ""]
    );
    host.shutdown().await;
}

/// With a payload seal, the engine is given a state value sealed, and the
/// host reads it back as it was written.
#[tokio::test]
async fn actor_state_is_stored_sealed_and_read_back_plain() {
    use orcher_sdk_core::payload::codec::{CodecChain, EncryptionPayloadCodec};
    use orcher_sdk_core::payload::PayloadSeal;
    let seal =
        || PayloadSeal::new(CodecChain::new().with_codec(EncryptionPayloadCodec::new(&[7; 32])));

    let engine = Engine::default();
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(
            orcher_sdk_core::ConnectOptions::new(format!("http://{addr}"))
                .with_payload_seal(seal()),
            "orders",
        )
        .with_shutdown_grace(std::time::Duration::from_millis(300)),
        handlers(),
    )
    .await
    .unwrap();
    let scope = StateScope::new("Cart", "user-7", "op-1-exec");
    let value = br#"{"items":["secret-item"]}"#;

    host.set_actor_state(&scope, "items", value.to_vec(), None)
        .await
        .unwrap();
    let stored = engine
        .script()
        .actor_state
        .values()
        .next()
        .map(|(stored, _)| stored.clone())
        .unwrap();
    assert_ne!(stored, value);
    assert!(!String::from_utf8_lossy(&stored).contains("secret-item"));
    assert_eq!(seal().open(&stored).unwrap().as_deref(), Some(&value[..]));

    let read = host
        .get_actor_state(&scope, "items")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.value, value);
    host.shutdown().await;
}

/// Every call to the actor service carries the worker's API key and
/// organization: the registration, the driver's polls and completions, and
/// the state calls.
#[tokio::test]
async fn every_actor_call_carries_the_workers_credentials() {
    let engine = Engine::default();
    engine.script().actor_operations = vec![operation("op-1", OperationMode::Exclusive)];
    let host = actor_worker(&engine).await;
    let scope = StateScope::new("Cart", "user-7", "op-1-exec");

    host.typed().next_actor_operation().await.unwrap();
    host.set_actor_state(&scope, "items", b"[]".to_vec(), None)
        .await
        .unwrap();
    host.get_actor_state(&scope, "items").await.unwrap();
    host.typed()
        .complete_actor_operation(ActorResult {
            operation_id: "op-1".into(),
            execution_id: "op-1-exec".into(),
            result: Some(actor_result::Result::Value(Payload::default())),
            ..Default::default()
        })
        .await
        .unwrap();
    eventually("the completion", || {
        !engine.script().actor_completions.is_empty()
    })
    .await;

    let calls = engine.script().actor_credentials.clone();
    for method in [
        "register_handlers",
        "poll",
        "set_state",
        "get_state",
        "complete",
    ] {
        assert!(
            calls.iter().any(|(called, _, _)| *called == method),
            "no {method} call: {calls:?}"
        );
    }
    for (method, authorization, organization) in &calls {
        assert_eq!(
            authorization, "Bearer key-1",
            "{method} without the API key"
        );
        assert_eq!(organization, "org-1", "{method} without the organization");
    }
    host.shutdown().await;
}

/// An actor type registered with no operation is refused at start.
#[tokio::test]
async fn an_actor_type_with_no_operation_is_refused() {
    let engine = Engine::default();
    let addr = engine.serve().await;
    let error = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(std::time::Duration::from_millis(300)),
        Registrations::new([] as [&str; 0], [] as [&str; 0], ["Cart"]),
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("Cart"), "{error}");
    assert!(engine.script().handler_registrations.is_empty());
}

/// Shut down, the actor driver stops: pulls end.
#[tokio::test]
async fn actor_pulls_end_after_shutdown() {
    let engine = Engine::default();
    let host = actor_worker(&engine).await;
    let pulling = host.clone();
    let pull = tokio::spawn(async move { pulling.typed().next_actor_operation().await });
    tokio::time::sleep(Duration::from_millis(100)).await;

    tokio::time::timeout(Duration::from_secs(15), host.shutdown())
        .await
        .expect("shutdown in time");
    let pulled = tokio::time::timeout(Duration::from_secs(5), pull)
        .await
        .expect("the pull ended")
        .unwrap();
    assert!(pulled.is_none());
}

/// A heartbeat the actor service does not take is sent again about a second
/// later, not a whole interval later: the engine takes a worker that misses
/// its heartbeats after its connections closed for gone.
#[tokio::test]
async fn a_missed_actor_heartbeat_is_sent_again_soon() {
    let engine = Engine::default();
    engine.script().refuse_actor_heartbeats = 1;
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_heartbeat_interval(Duration::from_secs(4))
            .with_namespace("shop"),
        handlers(),
    )
    .await
    .unwrap();

    eventually("a heartbeat taken", || {
        !engine.script().actor_heartbeats.is_empty()
    })
    .await;
    let at = engine.script().actor_heartbeats_at.clone();
    assert_eq!(at.len(), 2, "one refused, one taken");
    let gap = at[1] - at[0];
    assert!(
        gap >= Duration::from_millis(900) && gap < Duration::from_secs(3),
        "sent again after {gap:?}, not the interval"
    );
    host.shutdown().await;
}

/// When the actor service asks for the handlers again, the host registers
/// them again. Waits out one heartbeat interval.
#[tokio::test]
async fn the_handlers_are_registered_again_when_the_actor_service_asks() {
    let engine = Engine::default();
    engine.script().re_register = true;
    let host = actor_worker(&engine).await;

    eventually("the second registration", || {
        engine.script().handler_registrations.len() >= 2
    })
    .await;
    let (heartbeats, registrations) = {
        let script = engine.script();
        (
            script.actor_heartbeats.clone(),
            script.handler_registrations.clone(),
        )
    };
    assert_eq!(heartbeats[0], "reg-1");
    assert_eq!(registrations[1].handlers, registrations[0].handlers);
    host.shutdown().await;
}

/// An exclusive operation's chunks reach the engine as its actor's, naming
/// the worker, the operation and its attempt; a shared one may not write.
#[tokio::test]
async fn an_exclusive_operation_writes_to_its_actors_streams() {
    use orcher_proto::host::v1::{
        stream_append::Writer, ActorOperationRef, StreamAppend, StreamAppended, StreamChunk,
    };
    use orcher_proto::prost::Message;

    let engine = Engine::default();
    let mut exclusive = operation("op-1", OperationMode::Exclusive);
    exclusive.attempt = 2;
    engine.script().actor_operations = vec![exclusive, operation("op-2", OperationMode::Shared)];
    let host = actor_worker(&engine).await;
    let encoded = host.encoded();
    let mut held = Vec::new();
    for _ in 0..2 {
        let bytes = encoded.next_actor_operation().await.expect("an operation");
        held.push(orcher_proto::host::v1::ActorOperation::decode(bytes.as_slice()).unwrap());
    }
    let write = |operation: &orcher_proto::host::v1::ActorOperation| StreamAppend {
        writer: Some(Writer::ActorOperation(ActorOperationRef {
            operation_id: operation.operation_id.clone(),
            execution_id: operation.execution_id.clone(),
            ..Default::default()
        })),
        chunks: vec![StreamChunk {
            stream: "tokens".into(),
            data: Some(Payload {
                data: b"Hi".to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let by_id = |id: &str| held.iter().find(|o| o.operation_id == id).unwrap().clone();

    let bytes = encoded
        .append_stream(&write(&by_id("op-1")).encode_to_vec())
        .await
        .unwrap();
    assert_eq!(
        StreamAppended::decode(bytes.as_slice()).unwrap().offsets,
        [0]
    );
    let call = engine.script().append_calls[0].clone();
    let writer = call.actor.expect("an actor writer");
    assert_eq!(
        (
            writer.service_id.as_str(),
            writer.operation_id.as_str(),
            writer.attempt
        ),
        (host.config().identity.as_str(), "op-1", 2)
    );
    assert!(call.task_token.is_empty());

    let refused = encoded
        .append_stream(&write(&by_id("op-2")).encode_to_vec())
        .await;
    assert!(matches!(refused, Err(orcher_sdk_core::Error::Protocol(_))));
    assert_eq!(engine.script().append_calls.len(), 1);
    host.shutdown().await;
}

/// Answers every actor operation the host hands over, until pulls end.
fn answer_every_operation(host: &Host) -> tokio::task::JoinHandle<()> {
    let language = host.clone();
    tokio::spawn(async move {
        while let Some(operation) = language.typed().next_actor_operation().await {
            let _ = language
                .typed()
                .complete_actor_operation(ActorResult {
                    operation_id: operation.operation_id,
                    execution_id: operation.execution_id,
                    result: Some(actor_result::Result::Value(Payload {
                        data: b"done".to_vec(),
                        ..Default::default()
                    })),
                    ..Default::default()
                })
                .await;
        }
    })
}

/// Every actor poll names the registration it is made under, and a worker
/// that stops ends that registration, so the actor service hands it nothing
/// more.
#[tokio::test]
async fn a_stopping_worker_ends_its_actor_registration() {
    let engine = Engine::default();
    engine.script().ends_actor_registrations = true;
    let host = actor_worker(&engine).await;
    eventually("an actor poll", || {
        !engine.script().actor_poll_registrations.is_empty()
    })
    .await;

    tokio::time::timeout(Duration::from_secs(15), host.shutdown())
        .await
        .expect("shutdown in time");
    let script = engine.script();
    assert!(
        script
            .actor_poll_registrations
            .iter()
            .all(|named| named == "reg-1"),
        "{:?}",
        script.actor_poll_registrations
    );
    assert_eq!(script.handler_deregistrations.len(), 1);
    assert_eq!(script.handler_deregistrations[0].registration_id, "reg-1");
    assert!(!script.handler_deregistrations[0].service_id.is_empty());
}

/// An operation that a poll open at shutdown brings, claimed just as the
/// registration ended, still reaches the language and is answered, rather
/// than being dropped with the driver and left to the engine's timeout.
#[tokio::test]
async fn an_operation_brought_by_a_poll_open_at_shutdown_is_answered() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.ends_actor_registrations = true;
        script.operations_at_deregistration = vec![operation("op-late", OperationMode::Exclusive)];
    }
    let host = actor_worker(&engine).await;
    let language = answer_every_operation(&host);
    eventually("an actor poll", || {
        !engine.script().actor_poll_registrations.is_empty()
    })
    .await;

    tokio::time::timeout(Duration::from_secs(15), host.shutdown())
        .await
        .expect("shutdown in time");
    let completions = engine.script().actor_completions.clone();
    assert_eq!(
        completions
            .iter()
            .map(|done| done.operation_id.as_str())
            .collect::<Vec<_>>(),
        ["op-late"],
        "the operation the open poll brought was not answered"
    );
    language.abort();
}

/// Against an engine that cannot end a registration, a stopping worker
/// stops as before.
#[tokio::test]
async fn a_worker_stops_against_an_engine_that_cannot_end_registrations() {
    let engine = Engine::default();
    let host = actor_worker(&engine).await;
    eventually("an actor poll", || {
        !engine.script().actor_poll_registrations.is_empty()
    })
    .await;
    tokio::time::timeout(Duration::from_secs(15), host.shutdown())
        .await
        .expect("shutdown in time");
    assert!(engine.script().handler_deregistrations.is_empty());
}

/// Actors belong to a namespace: every call the worker makes to the actor
/// service names the worker's, so it registers, is handed operations and
/// keeps state in that namespace only.
#[tokio::test]
async fn every_actor_call_names_the_workers_namespace() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.ends_actor_registrations = true;
        script.actor_operations = vec![operation("op-1", OperationMode::Exclusive)];
    }
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_heartbeat_interval(Duration::from_millis(100))
            .with_namespace("shop"),
        handlers(),
    )
    .await
    .unwrap();
    let scope = StateScope::new("Cart", "user-7", "op-1-exec").with_operation_id("op-1");

    host.typed().next_actor_operation().await.unwrap();
    host.set_actor_state(&scope, "items", b"[]".to_vec(), None)
        .await
        .unwrap();
    host.get_actor_state(&scope, "items").await.unwrap();
    host.actor_state_keys(&scope, "").await.unwrap();
    host.delete_actor_state(&scope, "items").await.unwrap();
    eventually("a heartbeat", || {
        !engine.script().actor_heartbeats.is_empty()
    })
    .await;
    host.typed()
        .complete_actor_operation(ActorResult {
            operation_id: "op-1".into(),
            execution_id: "op-1-exec".into(),
            result: Some(actor_result::Result::Value(Payload::default())),
            ..Default::default()
        })
        .await
        .unwrap();
    host.shutdown().await;

    let calls = engine.script().actor_namespaces.clone();
    for method in [
        "register_handlers",
        "poll",
        "heartbeat",
        "get_state",
        "set_state",
        "delete_state",
        "list_state_keys",
        "deregister_handlers",
    ] {
        assert!(
            calls.iter().any(|(called, _)| *called == method),
            "no {method} call: {calls:?}"
        );
    }
    for (method, namespace) in &calls {
        assert_eq!(namespace, "shop", "{method} named another namespace");
    }
}

/// The actor service is told how often the worker heartbeats, so it waits
/// for the beats this worker sends rather than its own default's.
#[tokio::test]
async fn the_registration_names_the_heartbeat_interval() {
    let engine = Engine::default();
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_namespace("shop")
            .with_heartbeat_interval(Duration::from_millis(2_500)),
        handlers(),
    )
    .await
    .unwrap();

    let registration = engine.script().handler_registrations[0].clone();
    let interval = registration.heartbeat_interval.expect("an interval");
    assert_eq!((interval.seconds, interval.nanos), (2, 500_000_000));
    host.shutdown().await;
}

/// The warning events a worker logged: each one's actor and code, with its
/// message.
#[derive(Clone, Default)]
struct Warnings(std::sync::Arc<std::sync::Mutex<Vec<(String, String, String)>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Warnings {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        #[derive(Default)]
        struct Fields(String, String, String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                let value = format!("{value:?}");
                match field.name() {
                    "actor" => self.0 = value,
                    "code" => self.1 = value,
                    "message" => self.2 = value,
                    _ => {}
                }
            }
        }
        if *event.metadata().level() == tracing::Level::WARN {
            let mut fields = Fields::default();
            event.record(&mut fields);
            if !fields.0.is_empty() {
                self.0.lock().unwrap().push((fields.0, fields.1, fields.2));
            }
        }
    }
}

fn shared_name() -> orcher_proto::orcher::v1::RegistrationWarning {
    orcher_proto::orcher::v1::RegistrationWarning {
        code: "ACTOR_NAME_SHARED".into(),
        message: "another service serves Cart with none of the same operations".into(),
        actor_name: "Cart".into(),
        other_service_id: "billing-1".into(),
        ..Default::default()
    }
}

async fn start(
    engine: &Engine,
    transport: orcher_sdk_core::Transport,
) -> orcher_sdk_core::Result<Host> {
    let addr = engine.serve().await;
    Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_namespace("shop")
            .with_transport(transport),
        handlers(),
    )
    .await
}

/// What the engine noticed about the handlers and accepted is logged at
/// warning level, with the actor and the code, whichever way the handlers
/// were registered.
#[tokio::test]
async fn an_accepted_registrations_warnings_are_logged() {
    use tracing_subscriber::layer::SubscriberExt;
    for transport in [
        orcher_sdk_core::Transport::Poll,
        orcher_sdk_core::Transport::Stream,
    ] {
        let warnings = Warnings::default();
        let _logging =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
        let engine = Engine::default();
        engine.script().serves_sessions = true;
        engine.script().actor_warnings = vec![shared_name()];
        let host = start(&engine, transport).await.unwrap();
        eventually("the warning", || !warnings.0.lock().unwrap().is_empty()).await;
        assert_eq!(
            warnings.0.lock().unwrap()[0],
            (
                "Cart".to_string(),
                "ACTOR_NAME_SHARED".to_string(),
                "another service serves Cart with none of the same operations".to_string()
            ),
            "{transport:?}"
        );
        host.shutdown().await;
    }
}

/// Handlers the engine refuses, for giving an operation another mode than a
/// live service does, stop the worker at start with the engine's reason,
/// whichever way they were registered.
#[tokio::test]
async fn handlers_the_engine_refuses_are_a_start_error() {
    for transport in [
        orcher_sdk_core::Transport::Poll,
        orcher_sdk_core::Transport::Stream,
    ] {
        let engine = Engine::default();
        engine.script().serves_sessions = true;
        engine.script().refuses_actor_modes =
            Some("Cart.total is exclusive on service billing-1".into());
        let error = start(&engine, transport).await.unwrap_err();
        assert!(
            matches!(error, orcher_sdk_core::Error::Configuration(_)),
            "{transport:?}: {error:?}"
        );
        assert!(
            error
                .to_string()
                .contains("Cart.total is exclusive on service billing-1"),
            "{error}"
        );
    }
}

/// A FAILED_PRECONDITION without the engine's mark, such as for a session
/// version the engine does not speak, is no refusal of the handlers: the
/// worker starts and polls.
#[tokio::test]
async fn an_unmarked_hello_refusal_does_not_stop_the_start() {
    let engine = Engine::default();
    engine.script().serves_sessions = true;
    engine.script().refuses_hellos_unmarked =
        Some("session_version 9 is not spoken here: this engine speaks 1 to 1".into());
    let host = start(&engine, orcher_sdk_core::Transport::Stream)
        .await
        .unwrap();
    eventually("a polling registration", || {
        !engine.script().handler_registrations.is_empty()
    })
    .await;
    host.shutdown().await;
}
