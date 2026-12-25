//! Payloads as the engine stores them when a codec is configured.
//!
//! The engine's messages carry a payload as bytes holding JSON, and the
//! engine stores JSON. A payload that has been through a codec (compressed,
//! encrypted) is neither, so it travels inside a small JSON envelope:
//!
//! ```json
//! {"metadata": {"encoding": "binary/encrypted", "encryption-key-id": "k1"},
//!  "data": "<base64>"}
//! ```
//!
//! [`PayloadSeal::seal`] writes that envelope and [`PayloadSeal::open`] reads
//! it back. The engine never does either: it holds no key, stores the
//! envelope as it arrived and returns it unchanged.
//!
//! Sealing is applied where a message leaves for the engine and opening
//! where one arrives, so everything between (the kernel, the language SDKs,
//! the user's code) sees plain payloads and nothing else has to know.
//!
//! A value that is not an envelope is returned by `open` as it is. Workflows
//! started before a codec was configured therefore stay readable after it is.
//! [`PayloadSeal::sealed_only`] refuses such values instead, so that whoever
//! can write to the engine's storage cannot put a plain value where a sealed
//! one belongs.

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use serde::{Deserialize, Serialize};

use super::codec::{CodecChain, PayloadCodec};
use super::Payload;
use crate::error::{Error, Result};

/// The JSON a sealed payload is stored as.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    /// What was done to the data, and with which key.
    metadata: BTreeMap<String, String>,
    /// The encoded bytes, as standard base64.
    data: String,
}

impl Envelope {
    /// The envelope in `bytes`, if they hold one whose data is not plain
    /// JSON. Anything else (a user's value, however shaped) is `None`.
    fn read(bytes: &[u8]) -> Option<Self> {
        // Most payloads are not envelopes: tell before parsing.
        if bytes.first() != Some(&b'{') || !contains(bytes, b"\"encoding\"") {
            return None;
        }
        let envelope: Self = serde_json::from_slice(bytes).ok()?;
        let encoding = envelope.metadata.get("encoding")?;
        (!encoding.contains("json")).then_some(envelope)
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// A codec chain applied to every payload on its way to the engine and
/// removed from every payload on its way back.
#[derive(Clone)]
pub struct PayloadSeal {
    chain: Arc<CodecChain>,
    /// Refuse values that are not sealed.
    sealed_only: bool,
}

impl From<Arc<CodecChain>> for PayloadSeal {
    /// Seals with a chain that is shared with something else.
    fn from(chain: Arc<CodecChain>) -> Self {
        Self {
            chain,
            sealed_only: false,
        }
    }
}

// A seal is never changed after it is built and a codec is only ever called
// through `&self`, so a panic cannot leave one half-updated. Saying so keeps
// the configuration types that hold a seal unwind-safe, as they were before
// they held one.
impl std::panic::UnwindSafe for PayloadSeal {}
impl std::panic::RefUnwindSafe for PayloadSeal {}

impl std::fmt::Debug for PayloadSeal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PayloadSeal")
            .field("codecs", &self.chain.len())
            .field("sealed_only", &self.sealed_only)
            .finish()
    }
}

impl PayloadSeal {
    /// Seals with `chain`. Clients and workers that exchange payloads must
    /// be given the same chain.
    pub fn new(chain: CodecChain) -> Self {
        Self {
            chain: Arc::new(chain),
            sealed_only: false,
        }
    }

    /// Refuses every value that is not sealed, except an empty one, rather
    /// than using it as it is.
    ///
    /// Without this, a plain value is read as it is, which keeps runs
    /// started before the codec was configured readable, but also lets
    /// whoever can change what the engine stores replace a sealed value with
    /// a plain one unnoticed. Turn it on once every run and every client
    /// that writes payloads (starts, signals, updates) seals with this
    /// chain.
    pub fn sealed_only(mut self) -> Self {
        self.sealed_only = true;
        self
    }

    /// Whether values that are not sealed are refused.
    pub fn is_sealed_only(&self) -> bool {
        self.sealed_only
    }

    /// `plain` as the engine is to store it.
    ///
    /// An empty value stays empty: it says only that there is no value, which
    /// the engine is told in other ways too.
    ///
    /// # Errors
    ///
    /// Fails if a codec fails. The plain value is never returned in place of
    /// a sealed one.
    pub fn seal(&self, plain: &[u8]) -> Result<Vec<u8>> {
        if plain.is_empty() || self.chain.is_empty() {
            return Ok(plain.to_vec());
        }
        let encoded = self.chain.encode(&Payload::json(plain.to_vec()))?;
        let mut metadata = BTreeMap::new();
        for (key, value) in encoded.metadata {
            // The content type describes the plain value, which the reader
            // restores; it would only tell the engine what is inside.
            if key == "content-type" {
                continue;
            }
            let value = String::from_utf8(value)
                .map_err(|_| Error::codec(format!("payload metadata `{key}` is not UTF-8 text")))?;
            metadata.insert(key, value);
        }
        serde_json::to_vec(&Envelope {
            metadata,
            data: BASE64.encode(encoded.data),
        })
        .map_err(|e| Error::codec(format!("writing a sealed payload: {e}")))
    }

    /// The plain value in `stored`, or `None` if `stored` is not sealed and
    /// is to be used as it is.
    ///
    /// # Errors
    ///
    /// Fails if `stored` is sealed and cannot be decoded: the wrong key, a
    /// key this chain lacks, or data that was altered. With
    /// [`sealed_only`](Self::sealed_only), also fails if `stored` is not
    /// empty and not sealed.
    pub fn open(&self, stored: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(envelope) = Envelope::read(stored) else {
            if self.sealed_only && !stored.is_empty() && !self.chain.is_empty() {
                return Err(Error::codec(
                    "a payload arrived that is not sealed, and this seal takes only sealed \
                     payloads (PayloadSeal::sealed_only)",
                ));
            }
            return Ok(None);
        };
        let data = BASE64
            .decode(&envelope.data)
            .map_err(|e| Error::codec(format!("a sealed payload's data is not base64: {e}")))?;
        let metadata = envelope
            .metadata
            .into_iter()
            .map(|(key, value)| (key, value.into_bytes()))
            .collect();
        // Each value is read as it was written: a codec added to the chain
        // or taken out of it since then leaves it readable. With
        // `sealed_only`, a value without the layer of a required codec, such
        // as encryption, is refused like a plain one.
        Ok(Some(
            self.chain
                .decode_layers(&Payload::new(data, metadata), self.sealed_only)?
                .data,
        ))
    }
}

/// Seals `bytes` in place when a seal is configured.
pub(crate) fn seal(seal: Option<&PayloadSeal>, bytes: &mut Vec<u8>) -> Result<()> {
    if let Some(seal) = seal {
        *bytes = seal.seal(bytes)?;
    }
    Ok(())
}

/// Opens `bytes` in place if they are sealed.
///
/// # Errors
///
/// Fails if they are sealed and cannot be opened, which includes there being
/// no seal configured: handing the envelope on as if it were the value would
/// surface far from here as a value of the wrong shape.
pub(crate) fn open(seal: Option<&PayloadSeal>, bytes: &mut Vec<u8>) -> Result<()> {
    match seal {
        Some(seal) => {
            if let Some(plain) = seal.open(bytes)? {
                *bytes = plain;
            }
            Ok(())
        }
        None => match Envelope::read(bytes) {
            None => Ok(()),
            Some(envelope) => {
                // Only compressed: written while compression was on, which
                // takes no key to undo.
                if let Ok(Some(plain)) = PayloadSeal::new(CodecChain::new()).open(bytes) {
                    *bytes = plain;
                    return Ok(());
                }
                Err(Error::codec(format!(
                    "a payload arrived encoded as `{}` and no payload codec is configured to \
                     read it",
                    envelope.metadata.get("encoding").map_or("", String::as_str)
                )))
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::payload::codec::{EncryptionPayloadCodec, GzipPayloadCodec};

    fn encrypting(key: u8) -> PayloadSeal {
        PayloadSeal::new(
            CodecChain::new().with_codec(EncryptionPayloadCodec::new(&[key; 32]).with_key_id("k1")),
        )
    }

    #[test]
    fn a_sealed_payload_is_json_that_does_not_hold_the_value() {
        let sealed = encrypting(1).seal(br#"{"card":"4242"}"#).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&sealed).unwrap();
        assert_eq!(json["metadata"]["encoding"], "binary/encrypted");
        assert_eq!(json["metadata"]["encryption-key-id"], "k1");
        assert!(json["data"].is_string());
        assert!(!contains(&sealed, b"4242"));
        assert_eq!(json.as_object().unwrap().len(), 2);
        assert_eq!(json["metadata"].as_object().unwrap().len(), 2);
    }

    #[test]
    fn what_is_sealed_opens_to_what_it_was() {
        let seal = encrypting(1);
        for plain in [
            &br#"{"card":"4242"}"#[..],
            b"null",
            b"\"text\"",
            b"[1,2]",
            b"17",
        ] {
            let sealed = seal.seal(plain).unwrap();
            assert_eq!(seal.open(&sealed).unwrap().as_deref(), Some(plain));
        }
    }

    #[test]
    fn it_opens_after_the_engine_has_rewritten_the_json() {
        // A JSON column returns the same value with its keys reordered and
        // its spacing changed.
        let seal = encrypting(1);
        let sealed = seal.seal(b"{\"a\":1}").unwrap();
        let value: serde_json::Value = serde_json::from_slice(&sealed).unwrap();
        let rewritten = format!(
            "{{\"data\": {}, \"metadata\": {}}}",
            value["data"], value["metadata"]
        );
        assert_eq!(
            seal.open(rewritten.as_bytes()).unwrap().as_deref(),
            Some(&b"{\"a\":1}"[..])
        );
    }

    #[test]
    fn the_wrong_key_does_not_open_it() {
        let sealed = encrypting(1).seal(b"{\"a\":1}").unwrap();
        assert!(encrypting(2).open(&sealed).is_err());
    }

    #[test]
    fn a_plain_value_is_left_alone() {
        let seal = encrypting(1);
        for plain in [
            &b"{\"a\":1}"[..],
            b"",
            b"null",
            // Shaped like an envelope, and JSON: a user's own value.
            br#"{"metadata":{"encoding":"json"},"data":"e30="}"#,
            br#"{"metadata":{},"data":"e30="}"#,
            br#"{"metadata":{"encoding":"binary/encrypted"},"data":"e30=","more":1}"#,
        ] {
            assert_eq!(
                seal.open(plain).unwrap(),
                None,
                "{}",
                String::from_utf8_lossy(plain)
            );
            let mut bytes = plain.to_vec();
            open(None, &mut bytes).unwrap();
            assert_eq!(bytes, plain);
        }
    }

    #[test]
    fn an_empty_value_stays_empty() {
        assert!(encrypting(1).seal(b"").unwrap().is_empty());
    }

    #[test]
    fn a_sealed_payload_with_no_seal_configured_is_an_error_that_says_so() {
        let mut sealed = encrypting(1).seal(b"{\"a\":1}").unwrap();
        let error = open(None, &mut sealed).unwrap_err().to_string();
        assert!(error.contains("binary/encrypted"), "{error}");
        assert!(error.contains("no payload codec"), "{error}");
    }

    #[test]
    fn compression_and_encryption_stack() {
        let seal = PayloadSeal::new(
            CodecChain::new()
                .with_codec(GzipPayloadCodec::default())
                .with_codec(EncryptionPayloadCodec::new(&[3; 32])),
        );
        let plain = vec![b'a'; 4096];
        let sealed = seal.seal(&plain).unwrap();
        assert!(sealed.len() < plain.len());
        assert_eq!(seal.open(&sealed).unwrap().as_deref(), Some(&plain[..]));
    }

    #[test]
    fn the_helpers_do_nothing_without_a_seal() {
        let mut bytes = b"{\"a\":1}".to_vec();
        seal(None, &mut bytes).unwrap();
        assert_eq!(bytes, b"{\"a\":1}");
    }

    #[test]
    fn sealed_only_refuses_a_plain_value_but_not_an_empty_one() {
        let seal = PayloadSeal::new(CodecChain::new().with_codec(GzipPayloadCodec::default()))
            .sealed_only();
        let sealed = seal.seal(b"{\"amount\":7}").unwrap();
        assert_eq!(
            seal.open(&sealed).unwrap().unwrap(),
            b"{\"amount\":7}".to_vec()
        );
        let error = seal.open(b"{\"amount\":7}").unwrap_err();
        assert!(error.to_string().contains("not sealed"), "{error}");
        assert_eq!(seal.open(b"").unwrap(), None);

        let lenient = PayloadSeal::new(CodecChain::new().with_codec(GzipPayloadCodec::default()));
        assert_eq!(lenient.open(b"{\"amount\":7}").unwrap(), None);
    }

    fn chain(codecs: &[&str]) -> CodecChain {
        codecs
            .iter()
            .fold(CodecChain::new(), |chain, codec| match *codec {
                "gzip" => chain.with_codec(GzipPayloadCodec::default()),
                "encrypted" => chain.with_codec(EncryptionPayloadCodec::new(&[5; 32])),
                other => panic!("no codec {other}"),
            })
    }

    /// Turning compression on in a system that already encrypts keeps the
    /// payloads written before readable, and so the runs that hold them.
    #[test]
    fn a_value_written_before_compression_was_added_is_read() {
        let plain = vec![b'a'; 4096];
        let sealed = PayloadSeal::new(chain(&["encrypted"]))
            .seal(&plain)
            .unwrap();
        for after in [&["encrypted", "gzip"][..], &["gzip", "encrypted"][..]] {
            let reader = PayloadSeal::new(chain(after)).sealed_only();
            assert_eq!(
                reader.open(&sealed).unwrap().as_deref(),
                Some(&plain[..]),
                "{after:?}"
            );
        }
    }

    /// Turning compression off again leaves compressed values readable: a
    /// gzip layer takes no key.
    #[test]
    fn a_value_written_before_compression_was_removed_is_read() {
        let plain = vec![b'a'; 4096];
        for before in [&["encrypted", "gzip"][..], &["gzip", "encrypted"][..]] {
            let sealed = PayloadSeal::new(chain(before)).seal(&plain).unwrap();
            let reader = PayloadSeal::new(chain(&["encrypted"])).sealed_only();
            assert_eq!(
                reader.open(&sealed).unwrap().as_deref(),
                Some(&plain[..]),
                "{before:?}"
            );
        }
        let compressed = PayloadSeal::new(chain(&["gzip"])).seal(&plain).unwrap();
        let reader = PayloadSeal::new(chain(&["encrypted"]));
        assert_eq!(
            reader.open(&compressed).unwrap().as_deref(),
            Some(&plain[..])
        );
        // With no codec configured at all.
        let mut bytes = compressed.clone();
        open(None, &mut bytes).unwrap();
        assert_eq!(bytes, plain);
    }

    /// A value without the encryption layer is refused where only sealed
    /// values are taken, as a plain one is: it could be a sealed value
    /// replaced. Otherwise it is read, as a plain one is.
    #[test]
    fn a_value_written_before_encryption_was_added_is_read_only_when_plain_ones_are() {
        let compressed = PayloadSeal::new(chain(&["gzip"]))
            .seal(b"{\"a\":1}")
            .unwrap();
        let lenient = PayloadSeal::new(chain(&["gzip", "encrypted"]));
        assert_eq!(
            lenient.open(&compressed).unwrap().unwrap(),
            b"{\"a\":1}".to_vec()
        );
        let strict = PayloadSeal::new(chain(&["gzip", "encrypted"])).sealed_only();
        let error = strict.open(&compressed).unwrap_err().to_string();
        assert!(error.contains("`encrypted`"), "{error}");
    }

    /// An encrypted value needs the key, whatever else the reader has.
    #[test]
    fn an_encrypted_value_needs_an_encryption_codec() {
        let sealed = PayloadSeal::new(chain(&["encrypted"]))
            .seal(b"{\"a\":1}")
            .unwrap();
        let error = PayloadSeal::new(chain(&["gzip"]))
            .open(&sealed)
            .unwrap_err()
            .to_string();
        assert!(error.contains("`encrypted`"), "{error}");
    }
}
