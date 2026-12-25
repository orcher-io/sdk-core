//! Payload codec trait and implementations for compression and encryption.
//!
//! A [`PayloadCodec`] transforms payload bytes before they leave the process
//! and reverses the transformation when they come back:
//! - [`GzipPayloadCodec`] - gzip compression
//! - [`EncryptionPayloadCodec`] - AES-256-GCM encryption
//! - [`CodecChain`] - several codecs composed into one
//!
//! A chain encodes with its codecs in the order they were added. It decodes
//! the layers a payload's `encoding` says it carries, outermost first, so a
//! payload written before a codec was added to the chain or taken out of it
//! is still read. A chain with a codec that names no
//! [`layer`](PayloadCodec::layer) decodes with every codec in reverse order.

use crate::error::Result;
use crate::payload::Payload;

pub mod encryption;
pub mod gzip;

pub use encryption::EncryptionPayloadCodec;
pub use gzip::{GzipPayloadCodec, DEFAULT_MAX_DECODED_BYTES};

/// A reversible transformation of payload bytes.
///
/// Typical codecs compress, encrypt, or re-encode payload data. Implement
/// this trait to add your own.
///
/// # Contract
///
/// - **Reversible**: `decode(encode(payload))` returns the original `data`.
/// - **Metadata passes through**: metadata other than `encoding` is carried
///   over unchanged.
/// - **Composable**: codecs can be stacked in a [`CodecChain`], so `decode`
///   must accept the output of its own `encode` even when other codecs have
///   been applied before it.
/// - **Descriptive errors**: failures say which codec failed and why.
/// - **Thread-safe**: codecs must be `Send + Sync`.
///
/// # Encoding Metadata
///
/// A codec records what it did in the `encoding` metadata field so that a
/// reader knows how to decode the bytes. The built-in codecs use
/// `binary/<name>` (`binary/gzip`, `binary/encrypted`) and, when stacked,
/// append `+<name>` in the order applied: `binary/encrypted+gzip` means
/// encrypted first, then compressed. Decoding the last codec strips its
/// suffix; decoding the only codec removes the field.
pub trait PayloadCodec: Send + Sync {
    /// Applies the transformation, returning a new payload.
    ///
    /// The result carries the transformed data and an updated `encoding`
    /// field; the input is left untouched.
    ///
    /// # Errors
    ///
    /// Returns an error if the transformation fails.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use orcher_sdk_core::payload::codec::{PayloadCodec, GzipPayloadCodec};
    ///
    /// let codec = GzipPayloadCodec::default();
    /// let original = Payload::json(br#"{"key":"value"}"#.to_vec());
    ///
    /// let encoded = codec.encode(&original)?;
    /// assert!(encoded.data.len() < original.data.len());
    /// assert_eq!(encoded.encoding(), Some("binary/gzip".to_string()));
    /// # Ok::<(), orcher_sdk_core::error::Error>(())
    /// ```
    fn encode(&self, payload: &Payload) -> Result<Payload>;

    /// Reverses the transformation, returning a new payload.
    ///
    /// The result carries the original data and the `encoding` field as it
    /// was before this codec's `encode`.
    ///
    /// # Errors
    ///
    /// Returns an error if the payload was not encoded by this codec, or if
    /// the data is corrupted or has been tampered with.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// use orcher_sdk_core::payload::codec::{PayloadCodec, GzipPayloadCodec};
    ///
    /// let codec = GzipPayloadCodec::default();
    /// let original = Payload::json(br#"{"key":"value"}"#.to_vec());
    ///
    /// let encoded = codec.encode(&original)?;
    /// let decoded = codec.decode(&encoded)?;
    ///
    /// assert_eq!(decoded.data, original.data);
    /// # Ok::<(), orcher_sdk_core::error::Error>(())
    /// ```
    fn decode(&self, payload: &Payload) -> Result<Payload>;

    /// The layer this codec adds to a payload's `encoding`, such as `gzip`
    /// in `binary/gzip` or `binary/encrypted+gzip`. A chain whose codecs all
    /// name their layer undoes the layers a payload actually carries, so a
    /// payload written before a codec was added or removed stays readable.
    /// `None`, the default: the chain undoes every codec in reverse order.
    fn layer(&self) -> Option<&str> {
        None
    }

    /// Whether a payload must carry this codec's [`layer`](Self::layer) to
    /// be read by a chain that has it, where only sealed values are taken: a
    /// payload without it could be a sealed value replaced unnoticed. `true`,
    /// the default, suits any codec that protects a value; a codec that only
    /// reshapes one, such as compression, returns `false`.
    fn required(&self) -> bool {
        true
    }
}

/// The layers of `encoding`, innermost first: `["encrypted", "gzip"]` for
/// `binary/encrypted+gzip`. Empty for an encoding that is not `binary/...`,
/// which no codec wrote.
fn layers(encoding: &str) -> Vec<&str> {
    encoding
        .strip_prefix("binary/")
        .map(|layers| {
            layers
                .split('+')
                .filter(|layer| !layer.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

/// Several codecs composed into one.
///
/// Encoding runs the codecs in the order they were added. Decoding undoes the
/// layers the payload carries, outermost first (see
/// [`decode_layers`](Self::decode_layers)), so each codec decodes exactly what
/// it encoded, and a payload written by a chain with a codec more or less is
/// read as well. An empty chain returns payloads unchanged, apart from undoing
/// a gzip layer.
///
/// # Examples
///
/// ```rust,ignore
/// use orcher_sdk_core::payload::codec::{CodecChain, GzipPayloadCodec, EncryptionPayloadCodec};
///
/// let chain = CodecChain::new()
///     .with_codec(EncryptionPayloadCodec::new(b"32-byte-secret-key-for-aes-256!!"))
///     .with_codec(GzipPayloadCodec::default());
///
/// // Encode: original -> encrypted -> compressed
/// let encoded = chain.encode(&payload)?;
///
/// // Decode: compressed -> encrypted -> original
/// let decoded = chain.decode(&encoded)?;
/// # Ok::<(), orcher_sdk_core::error::Error>(())
/// ```
pub struct CodecChain {
    codecs: Vec<Box<dyn PayloadCodec>>,
}

impl std::fmt::Debug for CodecChain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodecChain")
            .field("codecs_count", &self.codecs.len())
            .finish()
    }
}

impl CodecChain {
    /// Creates an empty chain.
    pub fn new() -> Self {
        Self { codecs: Vec::new() }
    }

    /// Appends a codec to the chain.
    ///
    /// Codecs encode in the order they are added and decode in reverse order.
    pub fn with_codec<C: PayloadCodec + 'static>(mut self, codec: C) -> Self {
        self.codecs.push(Box::new(codec));
        self
    }

    /// Returns the number of codecs in the chain.
    pub fn len(&self) -> usize {
        self.codecs.len()
    }

    /// Returns `true` if the chain has no codecs.
    pub fn is_empty(&self) -> bool {
        self.codecs.is_empty()
    }

    /// Decode `payload`, undoing the layers its `encoding` says it carries
    /// when every codec names its layer, so a payload written before a codec
    /// was added to the chain or taken out of it is read as it was written.
    /// A gzip layer is undone even with no gzip codec in the chain: it takes
    /// no key. With `strict`, a payload without the layer of a
    /// [`required`](PayloadCodec::required) codec is refused before anything
    /// is undone.
    ///
    /// # Errors
    ///
    /// Fails if a layer cannot be undone (one this chain has no codec for,
    /// the wrong key, altered data), if a layer appears more often than the
    /// chain writes it, or, with `strict`, if a required layer is missing.
    pub fn decode_layers(&self, payload: &Payload, strict: bool) -> Result<Payload> {
        if !self.names_every_layer() {
            return self.decode_in_order(payload);
        }
        let encoding = payload.encoding().unwrap_or_default();
        let all = layers(&encoding);
        // A base encoding such as `protobuf` in `binary/protobuf+gzip` is
        // not a layer: the layers are the codec layers outside it.
        let base = all
            .iter()
            .rposition(|layer| !self.is_codec_layer(layer))
            .map_or(0, |at| at + 1);
        let carried = &all[base..];
        if let Some(layer) = all[..base].iter().find(|layer| self.is_codec_layer(layer)) {
            return Err(crate::error::Error::codec(format!(
                "a payload is encoded with `{layer}` inside its base encoding `{encoding}`"
            )));
        }
        if strict {
            for codec in self.codecs.iter().filter(|codec| codec.required()) {
                let layer = codec.layer().unwrap_or_default();
                if !carried.contains(&layer) {
                    return Err(crate::error::Error::codec(format!(
                        "a payload arrived without the `{layer}` layer this chain requires"
                    )));
                }
            }
        }
        // No chain writes a layer more often than it has codecs for it (a
        // gzip layer at most once without one), so a payload that repeats
        // one was not written by a chain: undoing it again and again would
        // let a small payload expand without end.
        for layer in carried {
            let times = carried.iter().filter(|other| *other == layer).count();
            let codecs = self
                .codecs
                .iter()
                .filter(|codec| codec.layer() == Some(*layer))
                .count();
            if times > codecs.max(usize::from(*layer == gzip::LAYER)) {
                return Err(crate::error::Error::codec(format!(
                    "a payload is encoded with `{layer}` {times} times, more than this chain \
                     writes it"
                )));
            }
        }
        let mut current = payload.clone();
        // A layer that appears more than once was written by as many codecs:
        // each is undone by the next of them, last added first.
        let mut undone: Vec<&str> = Vec::new();
        for layer in carried.iter().rev() {
            let before = undone.iter().filter(|done| *done == layer).count();
            undone.push(layer);
            let codec = self
                .codecs
                .iter()
                .rev()
                .filter(|codec| codec.layer() == Some(*layer))
                .nth(before);
            current = match codec {
                Some(codec) => codec.decode(&current)?,
                None if *layer == gzip::LAYER => GzipPayloadCodec::default().decode(&current)?,
                None => {
                    return Err(crate::error::Error::codec(format!(
                        "a payload is encoded with `{layer}`, which no codec in this chain \
                         undoes"
                    )))
                }
            };
        }
        // Each codec removes its own layer; one that left a layer in place
        // would hand encoded bytes on as the value.
        let left = current.encoding().unwrap_or_default();
        if layers(&left).iter().any(|layer| self.is_codec_layer(layer)) {
            return Err(crate::error::Error::codec(
                "a payload still carries codec layers after every layer was undone",
            ));
        }
        Ok(current)
    }

    /// Whether every codec names its [`layer`](PayloadCodec::layer), so
    /// payloads are decoded by the layers they carry.
    pub(crate) fn names_every_layer(&self) -> bool {
        self.codecs.iter().all(|codec| codec.layer().is_some())
    }

    /// Whether `layer` is one a codec writes: one of this chain's, or one
    /// of this crate's codecs'.
    fn is_codec_layer(&self, layer: &str) -> bool {
        layer == gzip::LAYER
            || layer == encryption::LAYER
            || self.codecs.iter().any(|codec| codec.layer() == Some(layer))
    }

    fn decode_in_order(&self, payload: &Payload) -> Result<Payload> {
        let mut current = payload.clone();
        // Reverse order: the last codec applied is the first undone.
        for codec in self.codecs.iter().rev() {
            current = codec.decode(&current)?;
        }
        Ok(current)
    }
}

impl Default for CodecChain {
    fn default() -> Self {
        Self::new()
    }
}

impl PayloadCodec for CodecChain {
    fn encode(&self, payload: &Payload) -> Result<Payload> {
        let mut current = payload.clone();

        for codec in &self.codecs {
            current = codec.encode(&current)?;
        }

        Ok(current)
    }

    /// Undoes the layers `payload` carries; see
    /// [`decode_layers`](CodecChain::decode_layers). A payload without the
    /// layer of a required codec is refused.
    fn decode(&self, payload: &Payload) -> Result<Payload> {
        self.decode_layers(payload, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::payload::Payload;

    /// Reverses the bytes; its own inverse, which makes chain order easy to check.
    struct ReverseCodec;

    impl PayloadCodec for ReverseCodec {
        fn encode(&self, payload: &Payload) -> Result<Payload> {
            let mut reversed = payload.data.clone();
            reversed.reverse();

            let mut encoded = Payload::new(reversed, payload.metadata.clone());
            encoded.set_metadata_string("encoding", "binary/reversed");

            Ok(encoded)
        }

        fn decode(&self, payload: &Payload) -> Result<Payload> {
            let mut reversed = payload.data.clone();
            reversed.reverse();

            let mut decoded = Payload::new(reversed, payload.metadata.clone());
            decoded.remove_metadata("encoding");

            Ok(decoded)
        }
    }

    #[test]
    fn test_codec_encode_decode_roundtrip() {
        let codec = ReverseCodec;
        let original = Payload::json(b"hello world".to_vec());

        let encoded = codec.encode(&original).unwrap();
        assert_eq!(encoded.data, b"dlrow olleh".to_vec());
        assert_eq!(encoded.encoding(), Some("binary/reversed".to_string()));

        let decoded = codec.decode(&encoded).unwrap();
        assert_eq!(decoded.data, original.data);
    }

    #[test]
    fn test_codec_chain_empty() {
        let chain = CodecChain::new();
        assert_eq!(chain.len(), 0);
        assert!(chain.is_empty());

        let payload = Payload::json(b"test".to_vec());
        let encoded = chain.encode(&payload).unwrap();
        assert_eq!(encoded.data, payload.data); // An empty chain changes nothing.
    }

    #[test]
    fn test_codec_chain_single() {
        let chain = CodecChain::new().with_codec(ReverseCodec);
        assert_eq!(chain.len(), 1);

        let payload = Payload::json(b"hello".to_vec());
        let encoded = chain.encode(&payload).unwrap();
        assert_eq!(encoded.data, b"olleh".to_vec());

        let decoded = chain.decode(&encoded).unwrap();
        assert_eq!(decoded.data, payload.data);
    }

    #[test]
    fn test_codec_chain_multiple() {
        // Reversing twice gives back the original bytes.
        let chain = CodecChain::new()
            .with_codec(ReverseCodec)
            .with_codec(ReverseCodec);
        assert_eq!(chain.len(), 2);

        let payload = Payload::json(b"hello".to_vec());
        let encoded = chain.encode(&payload).unwrap();
        assert_eq!(encoded.data, b"hello".to_vec());

        let decoded = chain.decode(&encoded).unwrap();
        assert_eq!(decoded.data, payload.data);
    }
}
