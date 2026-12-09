//! Wire-format abstraction for encoding and decoding message payloads.

use bytes::{Bytes, BytesMut};
use std::error::Error;

mod binary;
mod const_id;
mod fixed;
mod json;
mod serialize_buf;

pub use binary::{
    BinaryCodec, BinaryCodecError, BinaryExtractor, BinaryFormat, BinaryMetadata, BinaryPayload,
    JsonBinaryCodec, JsonBinaryMessageCodec, JsonExtractError, JsonExtractor, JsonFormat,
    NoopExtractor,
};
pub use fixed::{
    FixedCodec, I64Codec, I64CodecError, InfallibleCodec, InfallibleCodecError, PairCodecError,
    UnitCodec, UnitCodecError,
};
pub use json::{JsonCodec, JsonCodecError, serialize_to_json};

// Crate-internal: not part of the public codec API surface.
pub(crate) use serialize_buf::SerializeBufGuard;

/// Wire-format abstraction for encoding and decoding message payloads.
///
/// Implement this trait to plug in a custom serialization format. The codec
/// is stateful to allow implementations to reuse internal buffers across calls.
///
/// A codec is lossless: decoding the encoding of a payload gives back an equal
/// payload. The message loader's Cassandra cache relies on this law, because
/// it stores the re-encoded payload instead of the record's Kafka bytes.
pub trait Codec: Default + Send + Sync + 'static {
    /// Stable token naming the durable byte format this codec speaks,
    /// persisted in keyed-state identity rows. Three laws govern it:
    ///
    /// - **Stability:** never change it once cells exist. The group-global
    ///   descriptor-identity table freezes the token, and a deploy whose codec
    ///   asserts a different one refuses to dispatch (Permanent).
    /// - **Compatibility:** equal tokens promise mutually decodable bytes — any
    ///   conforming codec asserting this token must decode bytes written by any
    ///   other. Key codecs ([`OrderedKeyCodec`](crate::state::OrderedKeyCodec))
    ///   tighten this to byte-identical encoding.
    /// - **Completeness:** the token fully describes what stored bytes mean. A
    ///   [`CellResolver`](crate::state::descriptor::CellResolver) must never
    ///   add meaning the format doesn't imply — storage that denotes references
    ///   or pointers gets its own codec and token.
    ///
    /// Name the format, not the implementation: a token like `"json"` lets a
    /// differently-implemented reader of the same format validate against the
    /// frozen identity. [`BinaryCodec`] copies bytes verbatim, so it cannot
    /// name a format itself — its [`BinaryFormat`] parameter makes the user
    /// declare one at definition.
    const FORMAT_ID: &'static str;

    /// The deserialized payload type produced and consumed by this codec.
    type Payload: Send + Sync + 'static;

    /// The error type returned when encoding or decoding fails.
    type Error: Error + Send + Sync + 'static;

    /// Deserializes a payload from raw bytes.
    ///
    /// The buffer is passed mutably so implementations may parse in place
    /// (for example, `simd_json` rewrites the input as a tape during
    /// parsing). After this call returns, the bytes in `buf` are
    /// unspecified — callers must not read them again.
    ///
    /// # Errors
    ///
    /// Returns an error if the bytes cannot be decoded into `Self::Payload`.
    fn deserialize(&mut self, buf: &mut [u8]) -> Result<Self::Payload, Self::Error>;

    /// Deserializes a payload from an owned buffer.
    ///
    /// Implement this method to move storage into the payload or reuse its
    /// allocation. Use [`Self::deserialize`] when the caller retains storage.
    /// The default passes the owned storage to [`Self::deserialize`].
    ///
    /// # Errors
    ///
    /// Returns an error if the bytes cannot be decoded into `Self::Payload`.
    fn deserialize_owned(&mut self, mut buf: BytesMut) -> Result<Self::Payload, Self::Error> {
        self.deserialize(&mut buf)
    }

    /// Deserializes a payload from immutable owned bytes.
    ///
    /// Implement this method when the codec can retain or read immutable
    /// storage. The default transfers unique storage to
    /// [`Self::deserialize_owned`] and copies shared storage only when the
    /// codec requires mutable bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if the bytes cannot be decoded into `Self::Payload`.
    fn deserialize_bytes(&mut self, buf: Bytes) -> Result<Self::Payload, Self::Error> {
        let buf = match buf.try_into_mut() {
            Ok(buf) => buf,
            Err(buf) => BytesMut::from(buf.as_ref()),
        };
        self.deserialize_owned(buf)
    }

    /// Appends the serialized payload to `buf`, consuming the payload.
    /// Callers are responsible for clearing `buf` first if a fresh buffer is
    /// required; codecs that own a wire-format byte buffer (e.g.
    /// [`BinaryCodec`]) may move it into `buf` directly when `buf` is empty,
    /// avoiding a copy.
    /// The default passes a borrow to [`Self::serialize_ref`].
    ///
    /// # Errors
    ///
    /// Returns an error if `payload` cannot be encoded.
    fn serialize(&mut self, payload: Self::Payload, buf: &mut Vec<u8>) -> Result<(), Self::Error> {
        self.serialize_ref(&payload, buf)
    }

    /// Appends a borrowed payload to `buf`.
    ///
    /// Implement this method for callers that must retain the payload. Use
    /// [`Self::serialize`] when the caller can transfer ownership.
    ///
    /// # Errors
    ///
    /// Returns an error if `payload` cannot be encoded.
    fn serialize_ref(
        &mut self,
        payload: &Self::Payload,
        buf: &mut Vec<u8>,
    ) -> Result<(), Self::Error>;

    /// Serializes a payload into immutable owned bytes, consuming the payload.
    ///
    /// Implement this method when the codec already owns the encoded bytes and
    /// can return them without a copy. The default serializes into a pooled
    /// buffer through [`Self::serialize`] and copies the result once.
    ///
    /// # Errors
    ///
    /// Returns an error if `payload` cannot be encoded.
    fn serialize_bytes(&mut self, payload: Self::Payload) -> Result<Bytes, Self::Error> {
        let mut buf = SerializeBufGuard::acquire();
        self.serialize(payload, &mut buf)?;
        Ok(Bytes::copy_from_slice(&buf))
    }

    /// Runs `f` with an instance of this codec.
    ///
    /// The default constructs a fresh codec via `Default` per call — all a
    /// user codec needs is `FORMAT_ID`, `Payload`, `Error`, and the two
    /// required data methods. Override it to reuse internal buffers
    /// (such as `simd_json::Buffers`) across calls by backing it with a
    /// `thread_local!` of the concrete codec type so dispatch stays static;
    /// [`JsonCodec`] does exactly that.
    ///
    /// Reentrant calls on the same thread are not supported for a
    /// `thread_local!`-backed override: an implementation using
    /// `RefCell::with_borrow_mut` panics if `f` recurses into
    /// `with_cached_local` for the same codec.
    fn with_cached_local<R>(f: impl FnOnce(&mut Self) -> R) -> R {
        f(&mut Self::default())
    }
}

/// Maps a consumer payload type to the [`Codec`] for its keyed-state cells,
/// for the type-erased FFI seam.
///
/// The erased `DynEventContext` value ops carry no codec type parameter, so
/// they recover one from the payload through this map. The reachable
/// payloads are the FFI codecs' — `serde_json::Value` ([`JsonCodec`], for
/// Python and Ruby) and [`BinaryPayload`] ([`JsonBinaryCodec`], for
/// JavaScript and C#). Binary clients give Rust raw JSON bytes.
///
/// # Invariant: the recovered codec must match the registration
///
/// The recovered codec's [`Codec::FORMAT_ID`] rides the collection's
/// `structural_identity`, which `verify_state_registration` checks at access:
/// this map only *infers* a codec, that check *enforces* it. A consumer whose
/// real codec differs self-rejects with a Permanent identity mismatch rather
/// than misreading a cell. Every payload here maps to a `"json"`-format codec,
/// so cross-client identity-compatibility holds by the [`JsonFormat`] /
/// [`Codec::FORMAT_ID`] invariant.
pub trait ErasedStateCodec: Send + Sync + 'static {
    /// The codec whose [`Codec::Payload`] is `Self`.
    type Codec: Codec<Payload = Self>;

    /// Whether this payload is the JSON `null` "absent" sentinel — the value
    /// the erased seam rejects on `set`/`push` (`clear`/`remove` express
    /// deletion instead). `null` is not a storable cell value: a cell either
    /// holds a value or is absent, and JSON `null` is the erased seam's way of
    /// naming absent.
    fn is_absent_sentinel(&self) -> bool;
}

impl ErasedStateCodec for serde_json::Value {
    type Codec = JsonCodec;

    fn is_absent_sentinel(&self) -> bool {
        matches!(self, serde_json::Value::Null)
    }
}

impl ErasedStateCodec for BinaryPayload {
    type Codec = JsonBinaryCodec;

    fn is_absent_sentinel(&self) -> bool {
        // No parse (the binary codec never parses): the seam only needs to
        // recognize the literal `null` document, ASCII-whitespace-trimmed.
        self.bytes.trim_ascii() == b"null"
    }
}

/// Converts an owned encoding into `Bytes`. The allocation shrinks to its
/// length first, so the bytes keep no spare capacity. A vector with no spare
/// capacity converts without a copy.
pub(crate) fn owned_bytes(encoding: Vec<u8>) -> Bytes {
    Bytes::from(encoding.into_boxed_slice())
}

#[cfg(test)]
mod tests;
