use super::*;
use orcher_proto::host::v1 as host;

fn encoded(options: host::HostOptions) -> Vec<u8> {
    options.encode_to_vec()
}

fn connection() -> host::ConnectOptions {
    host::ConnectOptions {
        url: "http://engine:7233".into(),
        ..Default::default()
    }
}

#[test]
fn unset_options_take_the_defaults() {
    let (config, _) = host_options(&encoded(host::HostOptions {
        connection: Some(connection()),
        task_queue: "orders".into(),
        ..Default::default()
    }))
    .unwrap();
    let defaults = HostConfig::new("http://engine:7233", "orders");
    assert_eq!(config.connection.namespace, defaults.connection.namespace);
    assert_eq!(
        config.max_concurrent_workflows,
        defaults.max_concurrent_workflows
    );
    assert_eq!(config.workflow_pollers, defaults.workflow_pollers);
    assert_eq!(config.shutdown_grace, defaults.shutdown_grace);
    assert_eq!(config.protocol_version, defaults.protocol_version);
    assert_eq!(config.transport, Transport::Poll);
    assert!(config.work_budget.is_none());
}

#[test]
fn set_options_reach_the_config_and_registrations() {
    let (config, registrations) = host_options(&encoded(host::HostOptions {
        connection: Some(host::ConnectOptions {
            namespace: "payments".into(),
            api_key: "key".into(),
            connect_timeout: Some(orcher_proto::prost_types::Duration {
                seconds: 2,
                nanos: 0,
            }),
            ..connection()
        }),
        task_queue: "orders".into(),
        identity: "worker-1".into(),
        sdk_name: "go".into(),
        sdk_version: "0.1.0".into(),
        workflow_types: vec!["checkout".into()],
        task_types: vec!["charge".into()],
        actor_handlers: vec![host::ActorHandler {
            actor_name: "Cart".into(),
            operation: "items".into(),
            mode: host::ActorMode::Shared as i32,
            ..Default::default()
        }],
        max_concurrent_tasks: 7,
        task_pollers: 3,
        step_ids: vec![ProtoStepIdScheme::Kernel as i32],
        work_budget: Some(host::WorkBudget {
            units: 10,
            task_weight: 2,
            ..Default::default()
        }),
        transport: host::Transport::Stream as i32,
        max_live_runs: 5,
        ..Default::default()
    }))
    .unwrap();
    assert_eq!(config.connection.namespace, "payments");
    assert_eq!(config.connection.api_key.as_deref(), Some("key"));
    assert_eq!(config.connection.connect_timeout, Duration::from_secs(2));
    assert_eq!(config.identity, "worker-1");
    assert_eq!(
        (config.sdk_name.as_str(), config.sdk_version.as_str()),
        ("go", "0.1.0")
    );
    assert_eq!(config.max_concurrent_tasks, 7);
    assert_eq!(config.task_pollers, 3);
    assert_eq!(config.supported_step_ids, [StepIdScheme::Kernel]);
    let budget = config.work_budget.unwrap();
    assert_eq!(
        (budget.units, budget.workflow_weight, budget.task_weight),
        (10, 1, 2)
    );
    assert_eq!(config.transport, Transport::Stream);
    assert_eq!(config.max_live_runs, 5);
    let debug = format!("{registrations:?}");
    assert!(debug.contains("checkout") && debug.contains("charge") && debug.contains("Cart"));
}

#[test]
fn options_with_no_connection_or_queue_are_refused() {
    assert!(host_options(&encoded(host::HostOptions {
        task_queue: "orders".into(),
        ..Default::default()
    }))
    .is_err());
    assert!(host_options(&encoded(host::HostOptions {
        connection: Some(connection()),
        ..Default::default()
    }))
    .is_err());
    assert!(host_options(b"\xff\xff").is_err());
}

#[test]
fn a_seal_needs_a_whole_key() {
    let seal = |seal: host::PayloadSeal| {
        connect_options(
            &host::ConnectOptions {
                payload_seal: Some(seal),
                ..connection()
            }
            .encode_to_vec(),
        )
    };
    let sealed = seal(host::PayloadSeal {
        encryption_key: vec![7; 32],
        key_id: "k2".into(),
        decryption_keys: [("k1".to_string(), vec![1; 32])].into(),
        compression: host::PayloadCompression::Gzip as i32,
        ..Default::default()
    })
    .unwrap();
    assert!(sealed.payload_seal.is_some());
    assert!(seal(host::PayloadSeal {
        encryption_key: vec![7; 16],
        ..Default::default()
    })
    .is_err());
    assert!(seal(host::PayloadSeal {
        key_id: "k2".into(),
        ..Default::default()
    })
    .is_err());
    assert!(seal(host::PayloadSeal {
        encryption_key: vec![7; 32],
        key_id: "k1".into(),
        decryption_keys: [("k1".to_string(), vec![1; 32])].into(),
        ..Default::default()
    })
    .is_err());
    // Nothing asked for: no seal.
    assert!(seal(host::PayloadSeal::default())
        .unwrap()
        .payload_seal
        .is_none());
}

#[test]
fn a_seal_carries_its_budget_for_opened_bytes() {
    let budget = |seal: host::PayloadSeal| {
        connect_options(
            &host::ConnectOptions {
                payload_seal: Some(seal),
                ..connection()
            }
            .encode_to_vec(),
        )
        .unwrap()
        .payload_seal
        .map(|seal| seal.max_opened_bytes())
    };
    let gzip = host::PayloadCompression::Gzip as i32;
    assert_eq!(
        budget(host::PayloadSeal {
            compression: gzip,
            ..Default::default()
        }),
        Some(crate::payload::codec::DEFAULT_MAX_DECODED_BYTES)
    );
    assert_eq!(
        budget(host::PayloadSeal {
            compression: gzip,
            max_opened_bytes: 1 << 30,
            ..Default::default()
        }),
        Some(1 << 30)
    );
    // A budget alone: a worker without codecs still reads gzip within it.
    assert_eq!(
        budget(host::PayloadSeal {
            max_opened_bytes: 1 << 30,
            ..Default::default()
        }),
        Some(1 << 30)
    );
}

#[test]
fn a_seal_that_rejects_unencrypted_values_needs_an_encryption_key() {
    let seal = |seal: host::PayloadSeal| {
        connect_options(
            &host::ConnectOptions {
                payload_seal: Some(seal),
                ..connection()
            }
            .encode_to_vec(),
        )
        .map(|options| options.payload_seal.map(|seal| seal.is_sealed_only()))
    };
    assert_eq!(
        seal(host::PayloadSeal {
            encryption_key: vec![7; 32],
            reject_unencrypted: true,
            ..Default::default()
        })
        .unwrap(),
        Some(true)
    );
    assert_eq!(
        seal(host::PayloadSeal {
            encryption_key: vec![7; 32],
            ..Default::default()
        })
        .unwrap(),
        Some(false)
    );
    for without_key in [
        host::PayloadSeal {
            reject_unencrypted: true,
            ..Default::default()
        },
        host::PayloadSeal {
            compression: host::PayloadCompression::Gzip as i32,
            reject_unencrypted: true,
            ..Default::default()
        },
    ] {
        let error = seal(without_key).unwrap_err();
        assert!(
            error.to_string().contains("needs an encryption key"),
            "{error}"
        );
    }
}

#[test]
fn state_calls_carry_their_scope() {
    let scope = Some(host::StateScope {
        actor_name: "Cart".into(),
        key: "c-1".into(),
        execution_id: "e-1".into(),
        operation_id: "op-1".into(),
        ..Default::default()
    });
    let call = set_state(
        &host::SetState {
            scope: scope.clone(),
            state_key: "items".into(),
            value: b"[]".to_vec(),
            expected_version: Some("3".into()),
            ..Default::default()
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert_eq!(call.scope.operation_id, "op-1");
    assert_eq!(call.expected_version.as_deref(), Some("3"));
    assert!(get_state(&host::GetState::default().encode_to_vec()).is_err());

    let entry = host::StateEntry::decode(state_entry(None).as_slice()).unwrap();
    assert!(!entry.found);
}

#[test]
fn a_connection_checks_a_started_workflows_queue_unless_told_not_to() {
    let unset = connect_options(&connection().encode_to_vec()).unwrap();
    assert!(unset.task_queue_check);
    let off = connect_options(
        &host::ConnectOptions {
            task_queue_check: Some(false),
            ..connection()
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert!(!off.task_queue_check);
}

/// A token file or a function of the SDK reaches the connection as its
/// credentials; naming both is refused.
#[test]
fn a_token_file_or_function_becomes_the_credentials() {
    let file = connect_options(
        &host::ConnectOptions {
            api_key_file: "/run/token".into(),
            ..connection()
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert!(format!("{:?}", file.credentials).contains("/run/token"));
    assert!(file.api_key.is_none());

    let function = connect_options(
        &host::ConnectOptions {
            api_key_provider: "vault".into(),
            ..connection()
        }
        .encode_to_vec(),
    )
    .unwrap();
    assert!(format!("{:?}", function.credentials).contains("provider"));

    let both = connect_options(
        &host::ConnectOptions {
            api_key_file: "/run/token".into(),
            api_key_provider: "vault".into(),
            ..connection()
        }
        .encode_to_vec(),
    );
    assert!(matches!(both, Err(Error::Configuration(_))), "{both:?}");
    assert!(connect_options(&connection().encode_to_vec())
        .unwrap()
        .credentials
        .is_none());
}
