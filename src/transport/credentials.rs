//! The organization header for worker-originated gRPC calls, and the
//! `Debug` stand-in for secrets.
//!
//! The API key is not put on here: the channel puts the current token on
//! every call as it is sent ([`super::authorized`]), so no call site can
//! send a stale one or forget it.

/// Wrap a request body with the `x-organization-id` header that scopes the
/// worker to a tenant, when there is one.
///
/// A value that cannot be encoded as a header is dropped rather than causing
/// a panic.
pub fn credentialed_request<T>(body: T, organization_id: Option<&str>) -> tonic::Request<T> {
    let mut request = tonic::Request::new(body);
    if let Some(org_id) = organization_id {
        if let Ok(value) = org_id.parse() {
            request.metadata_mut().insert("x-organization-id", value);
        }
    }
    request
}

/// Shows that a secret is set without showing it, for `Debug` output.
///
/// Configs carrying an API key or a private key implement `Debug` by hand
/// with this, because a derived `Debug` prints them in plain text into any
/// log line or panic message that formats the config.
pub(crate) fn redacted<T>(secret: &Option<T>) -> Option<Redacted> {
    secret.as_ref().map(|_| Redacted)
}

/// The `Debug` stand-in for a secret: prints `<redacted>`.
pub(crate) struct Redacted;

impl std::fmt::Debug for Redacted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attaches_the_organization_when_configured() {
        let request = credentialed_request((), Some("org_abc"));
        let metadata = request.metadata();
        assert!(metadata.get("authorization").is_none());
        assert_eq!(
            metadata.get("x-organization-id").unwrap().to_str().unwrap(),
            "org_abc"
        );
    }

    #[test]
    fn attaches_nothing_when_unconfigured() {
        let request = credentialed_request((), None);
        assert!(request.metadata().get("authorization").is_none());
        assert!(request.metadata().get("x-organization-id").is_none());
    }

    #[test]
    fn a_header_that_cannot_be_encoded_is_dropped_not_panicked_on() {
        let request = credentialed_request((), Some("org\nid"));
        assert!(request.metadata().get("x-organization-id").is_none());
    }

    /// No config that carries a secret prints it when formatted with `{:?}`,
    /// as a log line or a panic message would; each still shows that one is
    /// set. The mTLS key travels inside every driver config's TLS settings.
    #[test]
    fn formatting_a_config_never_prints_its_secrets() {
        use crate::transport::TlsConfig;
        use crate::worker::drivers::{
            actor::ActorDriverConfig, registration::WorkerRegistrationConfig,
            task::TaskDriverConfig, workflow::WorkflowDriverConfig,
        };
        use crate::worker::poll::polling::{ActorPollerConfig, PollerConfig};

        const KEY: &str = "sk-live-do-not-print";
        const PRIVATE_KEY: &str = "client-key-material-do-not-print";
        let tls = || {
            Some(TlsConfig {
                client_key: Some(PRIVATE_KEY.as_bytes().to_vec()),
                ..TlsConfig::default()
            })
        };

        let formatted = [
            format!("{:?}", tls().unwrap()),
            format!(
                "{:?}",
                TaskDriverConfig {
                    api_key: Some(crate::Credentials::key(KEY)),
                    tls_config: tls(),
                    ..Default::default()
                }
            ),
            format!(
                "{:?}",
                WorkflowDriverConfig {
                    api_key: Some(crate::Credentials::key(KEY)),
                    tls_config: tls(),
                    ..Default::default()
                }
            ),
            format!(
                "{:?}",
                WorkerRegistrationConfig {
                    api_key: Some(crate::Credentials::key(KEY)),
                    tls_config: tls(),
                    ..Default::default()
                }
            ),
            format!(
                "{:?}",
                ActorDriverConfig {
                    api_key: Some(crate::Credentials::key(KEY)),
                    tls_config: tls(),
                    ..Default::default()
                }
            ),
            format!(
                "{:#?}",
                PollerConfig {
                    api_key: Some(crate::Credentials::key(KEY)),
                    ..Default::default()
                }
            ),
            format!(
                "{:?}",
                ActorPollerConfig {
                    api_key: Some(crate::Credentials::key(KEY)),
                    ..Default::default()
                }
            ),
        ];
        // Byte form too: a derived Debug printed the key as a byte array.
        let key_bytes = format!("{:?}", &PRIVATE_KEY.as_bytes()[..8]);
        let key_bytes = key_bytes.trim_end_matches(']');
        for output in &formatted {
            assert!(!output.contains(KEY), "API key printed: {output}");
            assert!(
                !output.contains(PRIVATE_KEY),
                "private key printed: {output}"
            );
            assert!(
                !output.contains(key_bytes),
                "private key bytes printed: {output}"
            );
            assert!(
                output.contains("<redacted>"),
                "no sign the secret is set: {output}"
            );
        }
    }
}
