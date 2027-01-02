//! Host and connection options, and actor state calls, as a language binding
//! passes them through a C interface: `orcher.host.v1` messages' bytes. A
//! field left unset keeps the default the Rust API gives.

use std::time::Duration;

use orcher_proto::host::v1 as proto;
use orcher_proto::kernel::v1::StepIdScheme as ProtoStepIdScheme;
use orcher_proto::prost::Message;

use crate::client::ConnectOptions;
use crate::error::{Error, Result};
use crate::payload::codec::{CodecChain, EncryptionPayloadCodec, GzipPayloadCodec};
use crate::payload::PayloadSeal;
use crate::transport::TlsConfig;
use crate::types::StepIdScheme;
use crate::worker::host::{ActorHandler, HostConfig, Registrations, StateScope, WorkBudget};
use crate::{PressureLimits, StateValue, Transport};

fn decode<M: Message + Default>(bytes: &[u8], what: &str) -> Result<M> {
    M::decode(bytes).map_err(|e| Error::Protocol(format!("not an encoded {what}: {e}")))
}

fn duration(
    value: Option<orcher_proto::prost_types::Duration>,
    what: &str,
) -> Result<Option<Duration>> {
    value
        .map(|value| {
            Duration::try_from(value).map_err(|_| Error::Protocol(format!("{what} is negative")))
        })
        .transpose()
}

fn non_empty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

/// An encoded `orcher.host.v1.ConnectOptions`.
pub(crate) fn connect_options(bytes: &[u8]) -> Result<ConnectOptions> {
    connection(decode(bytes, "ConnectOptions")?)
}

fn connection(options: proto::ConnectOptions) -> Result<ConnectOptions> {
    if options.url.is_empty() {
        return Err(Error::Protocol("ConnectOptions.url is empty".into()));
    }
    let mut connect = ConnectOptions::new(options.url);
    if !options.namespace.is_empty() {
        connect = connect.with_namespace(options.namespace);
    }
    if let Some(api_key) = non_empty(options.api_key) {
        connect = connect.with_api_key(api_key);
    }
    match (
        non_empty(options.api_key_file),
        non_empty(options.api_key_provider),
    ) {
        (Some(_), Some(_)) => {
            return Err(Error::Configuration(
                "ConnectOptions names both an api_key_file and an api_key_provider: name one"
                    .into(),
            ))
        }
        (Some(path), None) => connect = connect.with_api_key_file(path),
        (None, Some(provider)) => {
            connect = connect.with_credentials(super::api_keys::credentials(provider))
        }
        (None, None) => {}
    }
    if let Some(organization_id) = non_empty(options.organization_id) {
        connect = connect.with_organization_id(organization_id);
    }
    if let Some(tls) = options.tls {
        connect = connect.with_tls(self::tls(tls));
    }
    if let Some(timeout) = duration(options.connect_timeout, "ConnectOptions.connect_timeout")? {
        connect = connect.with_connect_timeout(timeout);
    }
    if options.max_message_bytes > 0 {
        let bytes = usize::try_from(options.max_message_bytes).unwrap_or(usize::MAX);
        connect = connect.with_max_message_bytes(bytes);
    }
    if let Some(seal) = options.payload_seal {
        if let Some(seal) = payload_seal(seal)? {
            connect = connect.with_payload_seal(seal);
        }
    }
    if let Some(check) = options.task_queue_check {
        connect = connect.with_task_queue_check(check);
    }
    Ok(connect)
}

fn tls(tls: proto::Tls) -> TlsConfig {
    let mut config = TlsConfig::new();
    config.ca_cert = (!tls.ca_cert.is_empty()).then_some(tls.ca_cert);
    config.client_cert = (!tls.client_cert.is_empty()).then_some(tls.client_cert);
    config.client_key = (!tls.client_key.is_empty()).then_some(tls.client_key);
    config.domain_name = non_empty(tls.domain_name);
    config
}

fn key(what: &str, key: &[u8]) -> Result<[u8; 32]> {
    <[u8; 32]>::try_from(key).map_err(|_| {
        Error::Protocol(format!(
            "{what} must be exactly 32 bytes (AES-256-GCM), got {}",
            key.len()
        ))
    })
}

/// The seal the options ask for; `None` when they ask for neither
/// compression, encryption nor a budget for opened bytes.
fn payload_seal(seal: proto::PayloadSeal) -> Result<Option<PayloadSeal>> {
    let mut chain = CodecChain::new();
    if seal.compression() == proto::PayloadCompression::Gzip {
        chain = chain.with_codec(GzipPayloadCodec::default());
    }
    if seal.encryption_key.is_empty() {
        // Refusing what is not encrypted with no key to encrypt with would
        // refuse every value, or with compression alone, accept unencrypted
        // ones: neither is what was asked.
        if seal.reject_unencrypted {
            return Err(Error::Protocol(
                "PayloadSeal.reject_unencrypted needs an encryption key".into(),
            ));
        }
        if !seal.key_id.is_empty() || !seal.decryption_keys.is_empty() {
            return Err(Error::Protocol(
                "PayloadSeal has a key id or decryption keys but no encryption key".into(),
            ));
        }
    } else {
        let mut codec =
            EncryptionPayloadCodec::new(&key("the encryption key", &seal.encryption_key)?);
        if !seal.key_id.is_empty() {
            codec = codec.with_key_id(seal.key_id.clone());
        }
        let mut retired: Vec<_> = seal.decryption_keys.into_iter().collect();
        retired.sort();
        for (id, retired) in retired {
            if id.trim().is_empty() {
                return Err(Error::Protocol("a decryption key's id is blank".into()));
            }
            if id == seal.key_id {
                return Err(Error::Protocol(format!(
                    "decryption_keys holds a key under `{id}`, the id of the encryption key"
                )));
            }
            codec =
                codec.with_decryption_key(&id, &key(&format!("decryption key `{id}`"), &retired)?);
        }
        chain = chain.with_codec(codec);
    }
    // A budget alone is a seal too: a worker without codecs still undoes
    // a gzip layer, within it.
    if chain.is_empty() && seal.max_opened_bytes == 0 {
        return Ok(None);
    }
    let mut opened = PayloadSeal::new(chain);
    if seal.reject_unencrypted {
        opened = opened.sealed_only();
    }
    // 0: core's default.
    Ok(Some(match usize::try_from(seal.max_opened_bytes) {
        Ok(0) => opened,
        Ok(max) => opened.with_max_opened_bytes(max),
        Err(_) => opened.with_max_opened_bytes(usize::MAX),
    }))
}

fn step_id(scheme: i32) -> Result<StepIdScheme> {
    match ProtoStepIdScheme::try_from(scheme) {
        Ok(ProtoStepIdScheme::Kernel) => Ok(StepIdScheme::Kernel),
        Ok(ProtoStepIdScheme::RustV0) => Ok(StepIdScheme::RustV0),
        Ok(ProtoStepIdScheme::PythonV0) => Ok(StepIdScheme::PythonV0),
        Ok(ProtoStepIdScheme::TypescriptV0) => Ok(StepIdScheme::TypescriptV0),
        _ => Err(Error::Protocol(format!("unknown step-id scheme {scheme}"))),
    }
}

/// An encoded `orcher.host.v1.HostOptions`: the host's config, and what it
/// runs.
pub(crate) fn host_options(bytes: &[u8]) -> Result<(HostConfig, Registrations)> {
    let options: proto::HostOptions = decode(bytes, "HostOptions")?;
    let connection = connection(
        options
            .connection
            .clone()
            .ok_or_else(|| Error::Protocol("HostOptions.connection is unset".into()))?,
    )?;
    if options.task_queue.is_empty() {
        return Err(Error::Protocol("HostOptions.task_queue is empty".into()));
    }
    let mut config = HostConfig::new(connection, options.task_queue.clone());
    if let Some(identity) = non_empty(options.identity.clone()) {
        config = config.with_identity(identity);
    }
    if !options.version_id.is_empty() {
        config = config.with_version_id(options.version_id.clone());
    }
    if !options.sdk_name.is_empty() || !options.sdk_version.is_empty() {
        config = config.with_sdk(options.sdk_name.clone(), options.sdk_version.clone());
    }
    let or = |value: u32, default: u32| if value == 0 { default } else { value };
    let concurrency = (
        or(
            options.max_concurrent_workflows,
            config.max_concurrent_workflows,
        ),
        or(options.max_concurrent_tasks, config.max_concurrent_tasks),
        or(
            options.max_concurrent_actor_operations,
            config.max_concurrent_actor_operations,
        ),
    );
    config = config.with_concurrency(concurrency.0, concurrency.1, concurrency.2);
    let or = |value: u32, default: usize| if value == 0 { default } else { value as usize };
    let pollers = (
        or(options.workflow_pollers, config.workflow_pollers),
        or(options.task_pollers, config.task_pollers),
        or(options.actor_pollers, config.actor_pollers),
    );
    config = config.with_pollers(pollers.0, pollers.1, pollers.2);
    if let Some(interval) = duration(options.heartbeat_interval, "HostOptions.heartbeat_interval")?
    {
        config = config.with_heartbeat_interval(interval);
    }
    if options.max_sessions > 0 {
        config = config.with_max_sessions(options.max_sessions as usize);
    }
    if let Some(grace) = duration(options.shutdown_grace, "HostOptions.shutdown_grace")? {
        config = config.with_shutdown_grace(grace);
    }
    if options.protocol_version > 0 {
        config = config.with_protocol_version(options.protocol_version);
    }
    if !options.step_ids.is_empty() {
        let schemes = options
            .step_ids
            .iter()
            .map(|scheme| step_id(*scheme))
            .collect::<Result<Vec<_>>>()?;
        config = config.with_step_ids(schemes);
    }
    if let Some(budget) = options.work_budget {
        let weight = |weight: u32| weight.max(1);
        config = config.with_work_budget(
            WorkBudget::new(budget.units)
                .with_weights(weight(budget.workflow_weight), weight(budget.task_weight))
                .with_actor_weight(weight(budget.actor_weight)),
        );
    }
    if let Some(limits) = options.pressure_limits {
        let mut pressure = PressureLimits::new();
        if let Some(delay) = duration(limits.max_loop_delay, "PressureLimits.max_loop_delay")? {
            pressure = pressure.with_max_loop_delay(delay);
        }
        if limits.max_queue_depth > 0 {
            pressure = pressure.with_max_queue_depth(limits.max_queue_depth);
        }
        if limits.max_memory_bytes > 0 {
            pressure = pressure.with_max_memory_bytes(limits.max_memory_bytes);
        }
        if limits.max_cpu > 0.0 {
            pressure = pressure.with_max_cpu(limits.max_cpu);
        }
        config = config.with_pressure_limits(pressure);
    }
    config = config.with_transport(match options.transport() {
        proto::Transport::Poll => Transport::Poll,
        proto::Transport::Stream => Transport::Stream,
    });
    if options.max_live_runs > 0 {
        config = config.with_live_runs(options.max_live_runs as usize);
    }
    if options.kernel_holds_live_runs {
        config = config.with_kernel_held_live_runs();
    }
    if options.verify_activations {
        config = config.with_verify_activations();
    }

    let handlers = options
        .actor_handlers
        .into_iter()
        .map(|handler| match handler.mode() {
            proto::ActorMode::Shared => ActorHandler::shared(handler.actor_name, handler.operation),
            _ => ActorHandler::exclusive(handler.actor_name, handler.operation),
        })
        .collect::<Vec<_>>();
    let registrations =
        Registrations::new(options.workflow_types, options.task_types, [] as [&str; 0])
            .with_actor_handlers(handlers);
    Ok((config, registrations))
}

fn scope(scope: Option<proto::StateScope>) -> Result<StateScope> {
    let scope = scope.ok_or_else(|| Error::Protocol("the state call names no scope".into()))?;
    Ok(
        StateScope::new(scope.actor_name, scope.key, scope.execution_id)
            .with_operation_id(scope.operation_id),
    )
}

/// An encoded `orcher.host.v1.GetState`: its scope and key.
pub(crate) fn get_state(bytes: &[u8]) -> Result<(StateScope, String)> {
    let call: proto::GetState = decode(bytes, "GetState")?;
    Ok((scope(call.scope)?, call.state_key))
}

/// The answer to a `GetState`, encoded.
pub(crate) fn state_entry(value: Option<StateValue>) -> Vec<u8> {
    match value {
        Some(value) => proto::StateEntry {
            found: true,
            value: value.value,
            version: value.version,
            ..Default::default()
        },
        None => proto::StateEntry::default(),
    }
    .encode_to_vec()
}

/// A decoded `orcher.host.v1.SetState`.
pub(crate) struct SetState {
    pub(crate) scope: StateScope,
    pub(crate) state_key: String,
    pub(crate) value: Vec<u8>,
    pub(crate) expected_version: Option<String>,
}

/// An encoded `orcher.host.v1.SetState`.
pub(crate) fn set_state(bytes: &[u8]) -> Result<SetState> {
    let call: proto::SetState = decode(bytes, "SetState")?;
    Ok(SetState {
        scope: scope(call.scope)?,
        state_key: call.state_key,
        value: call.value,
        expected_version: call.expected_version,
    })
}

/// The answer to a `SetState`, encoded.
pub(crate) fn state_written(version: String) -> Vec<u8> {
    proto::StateWritten {
        version,
        ..Default::default()
    }
    .encode_to_vec()
}

/// An encoded `orcher.host.v1.DeleteState`: its scope and key.
pub(crate) fn delete_state(bytes: &[u8]) -> Result<(StateScope, String)> {
    let call: proto::DeleteState = decode(bytes, "DeleteState")?;
    Ok((scope(call.scope)?, call.state_key))
}

/// The answer to a `DeleteState`, encoded.
pub(crate) fn state_deleted(deleted: bool) -> Vec<u8> {
    proto::StateDeleted {
        deleted,
        ..Default::default()
    }
    .encode_to_vec()
}

/// An encoded `orcher.host.v1.ListStateKeys`: its scope and prefix.
pub(crate) fn list_state_keys(bytes: &[u8]) -> Result<(StateScope, String)> {
    let call: proto::ListStateKeys = decode(bytes, "ListStateKeys")?;
    Ok((scope(call.scope)?, call.prefix))
}

/// The answer to a `ListStateKeys`, encoded.
pub(crate) fn state_keys(keys: Vec<String>) -> Vec<u8> {
    proto::StateKeys {
        keys,
        ..Default::default()
    }
    .encode_to_vec()
}

#[cfg(test)]
#[path = "options_tests.rs"]
mod tests;
