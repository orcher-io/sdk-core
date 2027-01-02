//! Tokens from a function in a language SDK that loads core as a library.
//!
//! The library never calls into the language, so core asks for a token the
//! way the language takes log records: it queues an encoded
//! `orcher.host.v1.ApiKeyRequest`, the language takes it with
//! [`next_request`], asks its function named in the request, and hands back
//! an encoded `orcher.host.v1.ApiKeyAnswer` with [`answer`]. Core waits for
//! the answer for [`crate::API_KEY_PROVIDER_TIMEOUT`], like any function's;
//! an answer after that is dropped. The requests are process-wide: one pull
//! at a time is enough, re-issued after each request.

use std::collections::{HashMap, VecDeque};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, SystemTime};

use prost::Message;
use tokio::sync::{oneshot, Notify};

use crate::proto::host::v1 as proto;
use crate::{ApiKeyToken, Credentials, Error, Result};

#[derive(Default)]
struct Requests {
    next_id: u64,
    /// Asked, not yet taken by the language.
    queued: VecDeque<proto::ApiKeyRequest>,
    /// Asked and not yet answered, by request id.
    waiting: HashMap<u64, oneshot::Sender<proto::ApiKeyAnswer>>,
}

fn requests() -> MutexGuard<'static, Requests> {
    static REQUESTS: OnceLock<Mutex<Requests>> = OnceLock::new();
    REQUESTS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn queued() -> &'static Notify {
    static QUEUED: OnceLock<Notify> = OnceLock::new();
    QUEUED.get_or_init(Notify::new)
}

/// Credentials whose tokens come from the language SDK's function named
/// `provider`.
pub(crate) fn credentials(provider: String) -> Credentials {
    Credentials::provider(move || ask(provider.clone()))
}

/// Takes its request out of the queue and the waiting list when dropped:
/// answered, timed out or cancelled.
struct Asked(u64);

impl Drop for Asked {
    fn drop(&mut self) {
        let mut requests = requests();
        requests.waiting.remove(&self.0);
        requests
            .queued
            .retain(|request| request.request_id != self.0);
    }
}

async fn ask(provider: String) -> std::result::Result<ApiKeyToken, String> {
    let (sender, receiver) = oneshot::channel();
    let asked = {
        let mut requests = requests();
        requests.next_id += 1;
        let request_id = requests.next_id;
        requests.waiting.insert(request_id, sender);
        requests.queued.push_back(proto::ApiKeyRequest {
            provider,
            request_id,
            ..Default::default()
        });
        Asked(request_id)
    };
    queued().notify_one();
    let answer = receiver
        .await
        .map_err(|_| "the SDK dropped the request".to_string())?;
    drop(asked);
    if !answer.error.is_empty() {
        return Err(answer.error);
    }
    let mut token = ApiKeyToken::new(answer.token);
    if let Some(at) = answer.expires_at {
        if let Some(at) = timestamp(at) {
            token = token.expiring_at(at);
        }
    }
    Ok(token)
}

fn timestamp(at: prost_types::Timestamp) -> Option<SystemTime> {
    let seconds = u64::try_from(at.seconds).ok()?;
    let nanos = u32::try_from(at.nanos).ok()?;
    SystemTime::UNIX_EPOCH.checked_add(Duration::new(seconds, nanos))
}

/// The next token request, encoded: waits until core asks for one.
pub async fn next_request() -> Vec<u8> {
    loop {
        let notified = queued().notified();
        if let Some(request) = requests().queued.pop_front() {
            // Another request may be queued behind this one.
            queued().notify_one();
            return request.encode_to_vec();
        }
        notified.await;
    }
}

/// Hands core the language's answer to a token request.
///
/// # Errors
///
/// [`Error::Protocol`] for bytes that are no `ApiKeyAnswer`. An answer to a
/// request that is no longer waiting (answered, or past its time) is
/// dropped without an error.
pub fn answer(bytes: &[u8]) -> Result<()> {
    let answer = proto::ApiKeyAnswer::decode(bytes)
        .map_err(|e| Error::Protocol(format!("not an ApiKeyAnswer: {e}")))?;
    if let Some(waiting) = requests().waiting.remove(&answer.request_id) {
        let _ = waiting.send(answer);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn answer_next(token: &str, error: &str) -> proto::ApiKeyRequest {
        let request = proto::ApiKeyRequest::decode(next_request().await.as_slice()).unwrap();
        answer(
            &proto::ApiKeyAnswer {
                request_id: request.request_id,
                token: token.to_string(),
                expires_at: Some(prost_types::Timestamp {
                    seconds: 4_000_000_000,
                    nanos: 0,
                }),
                error: error.to_string(),
                ..Default::default()
            }
            .encode_to_vec(),
        )
        .unwrap();
        request
    }

    /// One test, so no other test's requests come between: the queue is
    /// process-wide.
    #[tokio::test]
    async fn a_token_is_asked_of_the_language_by_name_and_answered() {
        let credentials = credentials("vault".to_string());
        let language = tokio::spawn(async { answer_next("from-vault", "").await });
        let (header, _) = credentials.header().await.unwrap();
        assert_eq!(header.to_str().unwrap(), "Bearer from-vault");
        assert_eq!(language.await.unwrap().provider, "vault");

        // An error from the language is a failed renewal; the old token stays.
        let (_, generation) = credentials.header().await.unwrap();
        let language = tokio::spawn(async { answer_next("", "vault is sealed").await });
        assert!(!credentials.refused(generation).await);
        language.await.unwrap();
        let (header, _) = credentials.header().await.unwrap();
        assert_eq!(header.to_str().unwrap(), "Bearer from-vault");

        // Bytes that are no answer are refused; an answer nobody waits for
        // is dropped.
        assert!(answer(b"\xff\xff").is_err());
        let late = proto::ApiKeyAnswer {
            request_id: u64::MAX,
            ..Default::default()
        };
        assert!(answer(&late.encode_to_vec()).is_ok());
        assert!(requests().waiting.is_empty());
        assert!(requests().queued.is_empty());
    }
}
