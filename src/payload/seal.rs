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

use super::codec::{CodecChain, PayloadCodec, DEFAULT_MAX_DECODED_BYTES};

/// The first bytes of gzip data, which no JSON value starts with.
const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];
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

/// Whether `stored`, read as it is, holds no value: empty, or JSON `null`.
fn holds_no_value(stored: &[u8]) -> bool {
    stored.is_empty() || stored == b"null"
}

/// A codec chain applied to every payload on its way to the engine and
/// removed from every payload on its way back.
#[derive(Clone)]
pub struct PayloadSeal {
    chain: Arc<CodecChain>,
    /// Refuse values that are not sealed.
    sealed_only: bool,
    /// The most the payloads of one message open to, in all.
    max_opened_bytes: usize,
}

impl From<Arc<CodecChain>> for PayloadSeal {
    /// Seals with a chain that is shared with something else.
    fn from(chain: Arc<CodecChain>) -> Self {
        Self {
            chain,
            sealed_only: false,
            max_opened_bytes: DEFAULT_MAX_DECODED_BYTES,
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
            .field("max_opened_bytes", &self.max_opened_bytes)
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
            max_opened_bytes: DEFAULT_MAX_DECODED_BYTES,
        }
    }

    /// Refuses every value that is not sealed, except one that holds no
    /// value (empty, or JSON `null`), rather than using it as it is.
    ///
    /// `null` (those four bytes exactly) is let through because the engine
    /// stores it for a value that arrived empty, which a client leaves
    /// unsealed, and sends it where it has no value (engines up to 0.7.19
    /// send it as every run's started input in its journal). A client seals
    /// every value it writes, `null` included.
    ///
    /// So whoever can change what the engine stores can't make up a value of
    /// their own, but they can take one away (an empty one or `null` in its
    /// place), or put another value sealed with the same key in its place.
    /// Code must not read a missing value as consent, and a value that
    /// matters should name what it belongs to, such as the order's id.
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

    /// Refuses a message whose payloads open to more than `max` bytes in
    /// all, so several payloads that each stay under a codec's own limit
    /// (such as [`GzipPayloadCodec::max_decoded_bytes`]) cannot together
    /// fill the worker's memory. The default is [`DEFAULT_MAX_DECODED_BYTES`].
    ///
    /// [`GzipPayloadCodec::max_decoded_bytes`]: super::codec::GzipPayloadCodec::max_decoded_bytes
    pub fn with_max_opened_bytes(mut self, max: usize) -> Self {
        self.max_opened_bytes = max;
        self
    }

    /// The most the payloads of one message open to, in all.
    pub fn max_opened_bytes(&self) -> usize {
        self.max_opened_bytes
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
    /// sealed and holds a value: anything but empty or `null`.
    pub fn open(&self, stored: &[u8]) -> Result<Option<Vec<u8>>> {
        let Some(envelope) = Envelope::read(stored) else {
            if self.sealed_only && !holds_no_value(stored) && !self.chain.is_empty() {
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
        let opened = self
            .chain
            .decode_layers(&Payload::new(data, metadata), self.sealed_only)?;
        // A sealed value opens to the JSON it was written from. Bytes still
        // marked as encoded, or gzip's, mean an `encoding` changed in storage
        // to skip a layer: handing them on would make them the value.
        // A codec that names no layer need not restore the encoding (the
        // chain then decodes in order, as it always did), so only the gzip
        // bytes say so there.
        let still_encoded = self.chain.names_every_layer()
            && opened
                .encoding()
                .is_some_and(|encoding| encoding.starts_with("binary/"));
        if still_encoded || opened.data.starts_with(&GZIP_MAGIC) {
            return Err(Error::codec(
                "a sealed payload did not open to a plain value: its `encoding` does not match \
                 its data",
            ));
        }
        Ok(Some(opened.data))
    }
}

/// Seals `bytes` in place when a seal is configured.
pub(crate) fn seal(seal: Option<&PayloadSeal>, bytes: &mut Vec<u8>) -> Result<()> {
    if let Some(seal) = seal {
        *bytes = seal.seal(bytes)?;
    }
    Ok(())
}

/// Opens `bytes` in place if they are sealed: the one payload of a message.
///
/// # Errors
///
/// As [`Opening::open`].
pub(crate) fn open(seal: Option<&PayloadSeal>, bytes: &mut Vec<u8>) -> Result<()> {
    Opening::new(seal).open(bytes)
}

/// Opens the payloads of one message, within one budget of opened bytes
/// ([`PayloadSeal::max_opened_bytes`]) for all of them: a message holds
/// every payload it carries at once.
pub(crate) struct Opening<'a> {
    seal: Option<&'a PayloadSeal>,
    left: usize,
}

impl<'a> Opening<'a> {
    pub(crate) fn new(seal: Option<&'a PayloadSeal>) -> Self {
        Self {
            seal,
            left: seal.map_or(DEFAULT_MAX_DECODED_BYTES, PayloadSeal::max_opened_bytes),
        }
    }

    /// Opens `bytes` in place if they are sealed.
    ///
    /// # Errors
    ///
    /// Fails if they are sealed and cannot be opened, which includes there
    /// being no seal configured for a layer that takes a key: handing the
    /// envelope on as if it were the value would surface far from here as a
    /// value of the wrong shape. Fails too once the message's payloads have
    /// opened to more than its budget.
    pub(crate) fn open(&mut self, bytes: &mut Vec<u8>) -> Result<()> {
        let opened = match self.seal {
            Some(seal) => seal.open(bytes)?,
            None => {
                let Some(envelope) = Envelope::read(bytes) else {
                    return Ok(());
                };
                // Only compressed: written while compression was on, which
                // takes no key to undo.
                match PayloadSeal::new(CodecChain::new()).open(bytes) {
                    Ok(opened) => opened,
                    Err(error) => {
                        return Err(Error::codec(format!(
                            "a payload arrived encoded as `{}` and no payload codec is \
                             configured to read it ({error})",
                            envelope.metadata.get("encoding").map_or("", String::as_str)
                        )))
                    }
                }
            }
        };
        let Some(plain) = opened else {
            return Ok(());
        };
        self.left = self.left.checked_sub(plain.len()).ok_or_else(|| {
            Error::codec(
                "the payloads of one message open to more bytes than allowed \
                 (PayloadSeal::with_max_opened_bytes)",
            )
        })?;
        *bytes = plain;
        Ok(())
    }

    /// Opens `bytes` in place if they are sealed, and leaves them as they
    /// are if not, whatever the seal takes: for a field that may hold the
    /// engine's own text rather than a payload (a run's cancellation
    /// details, which engines up to 0.7.19 replace with the reason given).
    ///
    /// # Errors
    ///
    /// As [`open`](Self::open), for bytes that are sealed.
    pub(crate) fn open_or_engine_text(&mut self, bytes: &mut Vec<u8>) -> Result<()> {
        if Envelope::read(bytes).is_none() {
            return Ok(());
        }
        self.open(bytes)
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
        // `null` holds no value either: the engine sends it where it has none.
        assert_eq!(seal.open(b"null").unwrap(), None);
        for holds_a_value in [&b"[null]"[..], b"\"null\"", b" null", b"null ", b"{}", b"0"] {
            assert!(seal.open(holds_a_value).is_err(), "{holds_a_value:?}");
        }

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

    fn envelope(encoding: &str, data: &[u8]) -> Vec<u8> {
        serde_json::to_vec(&Envelope {
            metadata: BTreeMap::from([("encoding".to_string(), encoding.to_string())]),
            data: BASE64.encode(data),
        })
        .unwrap()
    }

    fn gzipped(data: &[u8]) -> Vec<u8> {
        GzipPayloadCodec::default()
            .encode(&Payload::json(data.to_vec()))
            .unwrap()
            .data
    }

    /// No chain writes a layer twice, so a payload that does is refused,
    /// rather than expanding once per layer.
    #[test]
    fn a_layer_repeated_is_refused() {
        let twice = envelope("binary/gzip+gzip", &gzipped(&gzipped(b"{\"a\":1}")));
        let thrice = envelope(
            "binary/gzip+gzip+gzip",
            &gzipped(&gzipped(&gzipped(b"{\"a\":1}"))),
        );
        for stored in [&twice, &thrice] {
            let mut bytes = stored.clone();
            let error = open(None, &mut bytes).unwrap_err().to_string();
            assert!(error.contains("times"), "{error}");
            let error = PayloadSeal::new(chain(&["gzip", "encrypted"]))
                .open(stored)
                .unwrap_err()
                .to_string();
            assert!(error.contains("times"), "{error}");
        }
    }

    /// The payloads of one message share one budget of opened bytes.
    #[test]
    fn the_payloads_of_one_message_open_within_one_budget() {
        let value = vec![b'7'; 600];
        let seal = PayloadSeal::new(chain(&["gzip"])).with_max_opened_bytes(1_000);
        let sealed = seal.seal(&value).unwrap();
        let mut opening = Opening::new(Some(&seal));
        let mut first = sealed.clone();
        opening.open(&mut first).unwrap();
        assert_eq!(first, value);
        let mut second = sealed.clone();
        let error = opening.open(&mut second).unwrap_err().to_string();
        assert!(error.contains("with_max_opened_bytes"), "{error}");
        // A new message has a budget of its own.
        let mut again = sealed;
        Opening::new(Some(&seal)).open(&mut again).unwrap();
        // A plain value takes nothing from it.
        let mut plain = value.clone();
        let mut opening = Opening::new(Some(&seal));
        opening.open(&mut plain).unwrap();
        opening.open(&mut plain).unwrap();
    }

    /// A codec that names its layer is required unless it says otherwise,
    /// so a custom encryption codec need not remember to say so.
    #[test]
    fn a_custom_codec_with_a_layer_is_required() {
        struct Kms;
        impl PayloadCodec for Kms {
            fn encode(&self, payload: &Payload) -> Result<Payload> {
                Ok(payload.clone())
            }
            fn decode(&self, _: &Payload) -> Result<Payload> {
                Err(Error::codec("no kms here"))
            }
            fn layer(&self) -> Option<&str> {
                Some("kms")
            }
        }
        let seal = PayloadSeal::new(CodecChain::new().with_codec(Kms)).sealed_only();
        for forged in [
            envelope("binary/gzip", &gzipped(b"{\"admin\":true}")),
            envelope("binary/x", b"{\"admin\":true}"),
        ] {
            let error = seal.open(&forged).unwrap_err().to_string();
            assert!(error.contains("`kms`"), "{error}");
        }
    }

    /// Under sealed_only a missing required layer is refused before any
    /// layer is undone: the data here is not gzip at all.
    #[test]
    fn a_missing_required_layer_is_refused_before_decoding() {
        let seal = PayloadSeal::new(chain(&["gzip", "encrypted"])).sealed_only();
        let error = seal
            .open(&envelope("binary/gzip", b"not gzip"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("`encrypted`"), "{error}");
    }

    /// An `encoding` edited in storage to skip a layer does not make the
    /// layer's bytes the value.
    #[test]
    fn an_encoding_that_skips_a_layer_is_refused() {
        let seal = PayloadSeal::new(chain(&["gzip", "encrypted"]));
        let sealed = String::from_utf8(seal.seal(b"{\"a\":1}").unwrap()).unwrap();
        assert!(sealed.contains("binary/gzip+encrypted"), "{sealed}");
        for edited in [sealed.replace("gzip+", ""), sealed.replace("gzip+", "x+")] {
            assert!(seal.open(edited.as_bytes()).is_err(), "{edited}");
            assert!(seal.clone().sealed_only().open(edited.as_bytes()).is_err());
        }
    }

    /// Two codecs with the same layer, such as two keys, each undo their
    /// own layer.
    #[test]
    fn two_codecs_with_one_layer_each_undo_their_own() {
        let seal = PayloadSeal::new(
            CodecChain::new()
                .with_codec(EncryptionPayloadCodec::new(&[1; 32]))
                .with_codec(EncryptionPayloadCodec::new(&[2; 32])),
        )
        .sealed_only();
        let sealed = seal.seal(b"{\"a\":1}").unwrap();
        assert!(String::from_utf8_lossy(&sealed).contains("encrypted+encrypted"));
        assert_eq!(seal.open(&sealed).unwrap().unwrap(), b"{\"a\":1}".to_vec());
    }

    /// A codec that names no layer is read in order, as before, even if it
    /// leaves its encoding in place when decoding.
    #[test]
    fn a_codec_without_a_layer_may_leave_its_encoding() {
        struct Xor;
        impl PayloadCodec for Xor {
            fn encode(&self, payload: &Payload) -> Result<Payload> {
                let mut out = Payload::new(
                    payload.data.iter().map(|b| b ^ 9).collect(),
                    payload.metadata.clone(),
                );
                out.set_metadata_string("encoding", "binary/xor");
                Ok(out)
            }
            fn decode(&self, payload: &Payload) -> Result<Payload> {
                Ok(Payload::new(
                    payload.data.iter().map(|b| b ^ 9).collect(),
                    payload.metadata.clone(),
                ))
            }
        }
        let seal = PayloadSeal::new(CodecChain::new().with_codec(Xor));
        let sealed = seal.seal(b"{\"a\":1}").unwrap();
        assert_eq!(seal.open(&sealed).unwrap().unwrap(), b"{\"a\":1}".to_vec());
    }
}
