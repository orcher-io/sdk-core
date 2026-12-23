//! Keeps credentials off unencrypted connections to other machines.
//!
//! An API key goes over `http://` only to this machine
//! (`localhost`, a name under `.localhost`, or a loopback address), or to
//! any address when [`ALLOW_PLAINTEXT_CREDENTIALS_ENV`] says every network
//! in between is trusted, such as an engine without TLS inside a cluster.
//! The rule and the variable are the CLI's, so every SDK built on core and
//! the CLI agree.

use crate::error::{Error, Result};

/// Set to `true` (or `1`) to send credentials over `http://` to another
/// machine.
pub const ALLOW_PLAINTEXT_CREDENTIALS_ENV: &str = "ORCHER_ALLOW_PLAINTEXT_CREDENTIALS";

/// Refuses to send credentials to `server_url` when others on the network
/// could read them. `has_credentials` says whether an API key goes with the
/// calls; an organization id is not a secret and does not count.
pub(crate) fn check_credential_transport(server_url: &str, has_credentials: bool) -> Result<()> {
    if !has_credentials || encrypted(server_url) || is_loopback(server_url) || plaintext_allowed() {
        return Ok(());
    }
    Err(Error::configuration(format!(
        "Not sending credentials to {server_url}: the connection is not encrypted. Use an \
         https:// address, or set {ALLOW_PLAINTEXT_CREDENTIALS_ENV}=true if you trust every \
         network in between."
    )))
}

fn encrypted(server_url: &str) -> bool {
    server_url
        .trim()
        .get(..8)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"))
}

fn is_loopback(server_url: &str) -> bool {
    let Ok(uri) = server_url.trim().parse::<tonic::codegen::http::Uri>() else {
        return false;
    };
    // A user name before the host is not the host.
    if uri.authority().is_some_and(|a| a.as_str().contains('@')) {
        return false;
    }
    let Some(host) = uri.host() else {
        return false;
    };
    let host = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        return ip.is_loopback();
    }
    let name = host.trim_end_matches('.').to_ascii_lowercase();
    name == "localhost" || name.ends_with(".localhost")
}

fn plaintext_allowed() -> bool {
    std::env::var(ALLOW_PLAINTEXT_CREDENTIALS_ENV)
        .is_ok_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_go_unencrypted_only_to_this_machine() {
        // The variable is not set in tests.
        assert!(!plaintext_allowed());
        for allowed in [
            "https://engine.example:50051",
            "HTTPS://engine.example",
            "http://localhost:50051",
            "http://LOCALHOST:50051",
            "http://engine.localhost:50051",
            "http://127.0.0.1:50051",
            "http://127.8.9.1:50051",
            "http://[::1]:50051",
        ] {
            assert!(
                check_credential_transport(allowed, true).is_ok(),
                "{allowed}"
            );
        }
        for refused in [
            "http://engine.example:50051",
            "http://10.0.0.8:50051",
            "http://localhost.example:50051",
            "http://localhost@evil.example:50051",
            "http://[::2]:50051",
        ] {
            let error = check_credential_transport(refused, true).unwrap_err();
            assert!(
                error.to_string().contains(ALLOW_PLAINTEXT_CREDENTIALS_ENV),
                "{refused}: {error}"
            );
        }
    }

    #[test]
    fn without_credentials_any_address_will_do() {
        assert!(check_credential_transport("http://engine.example:50051", false).is_ok());
    }
}
