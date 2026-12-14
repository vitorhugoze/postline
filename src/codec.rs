//! Wire encoding for postline frames and message bodies.
//!
//! Three layers, each usable on its own: **frames** ([`Frame`],
//! [`encode_frame`], [`decode_frame`], [`FrameDecoder`]) wrap an
//! opaque payload with a magic marker, a kind tag, a length, and a
//! CRC-32 checksum; **field encoding** ([`ByteWriter`],
//! [`ByteReader`]) packs message-body fields; and **base64**
//! ([`base64_encode`], [`base64_decode`]) renders binary data as
//! printable text for places that cannot carry raw bytes.
//!
//! Frame layout: magic `PLN1` (4 bytes), kind (1), payload length
//! as `u32` little-endian (4), payload, then CRC-32 as `u32`
//! little-endian (4) computed over the kind byte, the length bytes,
//! and the payload. The magic lets a reader reject a stream that is
//! not speaking this protocol at the first bytes, and its trailing
//! digit is a layout version. Payloads are capped at
//! [`MAX_FRAME_BYTES`]; a length above the cap is rejected as soon
//! as the nine header bytes are present, so a corrupt length cannot
//! make a reader buffer unbounded data. [`decode_frame`] reports
//! `Ok(None)` for a mere prefix of a frame; [`FrameDecoder`] wraps
//! it with a buffer for stream reads, where chunk boundaries are
//! irrelevant.
//!
//! Field encoding: fixed-width integers are little-endian, varints
//! are unsigned LEB128 (seven payload bits per byte, low groups
//! first), signed values that are usually small go through zigzag
//! mapping first (see [`zigzag_encode`]), byte strings and text are
//! prefixed with a `u32` little-endian length, and a boolean is one
//! byte, `0` or `1`. Readers are strict about running out of input
//! and about invalid UTF-8, but accept any non-zero boolean byte as
//! `true` and accept non-shortest varint encodings.

use crate::crc::crc32;
use std::fmt;

/// Magic marker at the start of every frame: the ASCII bytes `PLN1`.
pub const FRAME_MAGIC: [u8; 4] = *b"PLN1";

/// Largest payload, in bytes, that a single frame may carry: 16 MiB.
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Bytes before the payload: magic (4) + kind (1) + length (4).
const HEADER_BYTES: usize = 9;

/// Bytes after the payload: the CRC-32 checksum.
const CHECKSUM_BYTES: usize = 4;

/// Total per-frame overhead around the payload.
const FRAME_OVERHEAD: usize = HEADER_BYTES + CHECKSUM_BYTES;

/// Everything that can go wrong while encoding or decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodecError {
    /// Payload exceeded [`MAX_FRAME_BYTES`]; carries its length.
    TooLarge(usize),
    /// The first bytes of a frame were not [`FRAME_MAGIC`].
    BadMagic,
    /// Input ended mid-structure where completeness was expected.
    Truncated,
    /// The stored CRC-32 did not match the bytes it covered.
    ChecksumMismatch,
    /// Bytes that had to be text were not valid UTF-8.
    InvalidUtf8,
    /// A varint did not fit in a `u64`: more than ten bytes, or
    /// bits set beyond the 64th in the tenth byte.
    VarintOverflow,
    /// A field read needed more bytes than remained in the input.
    UnexpectedEnd,
    /// Text given to [`base64_decode`] was malformed: wrong length,
    /// bad characters, misplaced padding, or non-zero discarded bits.
    InvalidBase64,
    /// Bytes remained after the last field; carries their count.
    TrailingBytes(usize),
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CodecError::TooLarge(len) => {
                write!(f, "payload of {len} bytes exceeds the {MAX_FRAME_BYTES} byte limit")
            }
            CodecError::BadMagic => write!(f, "frame does not start with the magic bytes"),
            CodecError::Truncated => write!(f, "input ended in the middle of a structure"),
            CodecError::ChecksumMismatch => write!(f, "frame checksum does not match its contents"),
            CodecError::InvalidUtf8 => write!(f, "bytes are not valid UTF-8 text"),
            CodecError::VarintOverflow => write!(f, "variable-length integer exceeds 64 bits"),
            CodecError::UnexpectedEnd => write!(f, "input ended before the field was complete"),
            CodecError::InvalidBase64 => write!(f, "text is not well-formed base64"),
            CodecError::TrailingBytes(count) => write!(f, "{count} unexpected trailing byte(s)"),
        }
    }
}

impl std::error::Error for CodecError {}

/// One message on the wire: a kind tag and an opaque payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// Kind tag distinguishing message types. Assigned by the layers
    /// above the codec; every value from 0 to 255 is encodable.
    pub kind: u8,
    /// Payload bytes, at most [`MAX_FRAME_BYTES`] long when encoded.
    pub payload: Vec<u8>,
}

impl Frame {
    /// Creates a frame from a kind tag and a payload.
    pub fn new(kind: u8, payload: Vec<u8>) -> Self { Frame { kind, payload } }

    /// Creates a frame whose payload is the UTF-8 bytes of `text`.
    pub fn text(kind: u8, text: &str) -> Self {
        Frame { kind, payload: text.as_bytes().to_vec() }
    }

    /// Borrows the payload as text.
    pub fn payload_text(&self) -> Result<&str, CodecError> {
        std::str::from_utf8(&self.payload).map_err(|_| CodecError::InvalidUtf8)
    }

    /// Returns the number of bytes this frame occupies when encoded:
    /// payload plus the fixed header and checksum overhead.
    pub fn encoded_len(&self) -> usize { FRAME_OVERHEAD + self.payload.len() }

    /// Returns `true` when the payload is empty. Empty-payload frames
    /// are legal and useful as pure signals distinguished by kind.
    pub fn is_empty(&self) -> bool { self.payload.is_empty() }
}

/// Encodes `frame` into its wire bytes. Fails with
/// [`CodecError::TooLarge`] when the payload exceeds
/// [`MAX_FRAME_BYTES`]; no partial output is produced then.
pub fn encode_frame(frame: &Frame) -> Result<Vec<u8>, CodecError> {
    if frame.payload.len() > MAX_FRAME_BYTES {
        return Err(CodecError::TooLarge(frame.payload.len()));
    }
    let mut out = Vec::with_capacity(frame.encoded_len());
    out.extend_from_slice(&FRAME_MAGIC);
    out.push(frame.kind);
    out.extend_from_slice(&(frame.payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&frame.payload);
    // Checksum over everything after the magic, taken from the
    // slice just built so covered bytes match the wire exactly.
    let checksum = crc32(&out[FRAME_MAGIC.len()..]);
    out.extend_from_slice(&checksum.to_le_bytes());
    Ok(out)
}

/// Attempts to decode one frame from the front of `bytes`.
///
/// `Ok(Some((frame, consumed)))` gives the frame and its total wire
/// length, so the next frame starts at `bytes[consumed..]`.
/// `Ok(None)` means only a prefix is present and more bytes are
/// needed. `Err(..)` means the bytes can never become a valid
/// frame: wrong magic (reported as soon as the available bytes
/// disagree with the marker), a claimed length above the cap, or a
/// checksum mismatch on a complete frame.
pub fn decode_frame(bytes: &[u8]) -> Result<Option<(Frame, usize)>, CodecError> {
    if bytes.len() < FRAME_MAGIC.len() {
        if bytes == &FRAME_MAGIC[..bytes.len()] {
            return Ok(None);
        }
        return Err(CodecError::BadMagic);
    }
    if bytes[..FRAME_MAGIC.len()] != FRAME_MAGIC {
        return Err(CodecError::BadMagic);
    }
    if bytes.len() < HEADER_BYTES {
        return Ok(None);
    }
    let kind = bytes[4];
    let payload_len = u32::from_le_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]) as usize;
    if payload_len > MAX_FRAME_BYTES {
        return Err(CodecError::TooLarge(payload_len));
    }
    let total = FRAME_OVERHEAD + payload_len;
    if bytes.len() < total {
        return Ok(None);
    }
    let payload_end = HEADER_BYTES + payload_len;
    let stored = u32::from_le_bytes(
        bytes[payload_end..payload_end + CHECKSUM_BYTES].try_into().unwrap(),
    );
    let computed = crc32(&bytes[FRAME_MAGIC.len()..payload_end]);
    if stored != computed {
        return Err(CodecError::ChecksumMismatch);
    }
    let frame = Frame { kind, payload: bytes[HEADER_BYTES..payload_end].to_vec() };
    Ok(Some((frame, total)))
}

/// Streaming frame decoder with an internal buffer. Push chunks as
/// they arrive and pull frames out until
/// [`next_frame`](FrameDecoder::next_frame) returns `Ok(None)`,
/// meaning only a partial frame is buffered.
#[derive(Debug, Default)]
pub struct FrameDecoder {
    buffer: Vec<u8>,
}

impl FrameDecoder {
    /// Creates an empty decoder.
    pub fn new() -> Self { FrameDecoder { buffer: Vec::new() } }

    /// Creates an empty decoder whose buffer is pre-sized for
    /// `capacity` bytes, for callers that know their typical chunk
    /// or frame size and want to avoid early reallocations.
    pub fn with_capacity(capacity: usize) -> Self {
        FrameDecoder { buffer: Vec::with_capacity(capacity) }
    }

    /// Appends freshly received bytes to the internal buffer.
    pub fn push(&mut self, bytes: &[u8]) { self.buffer.extend_from_slice(bytes); }

    /// Extracts the next complete frame, if one is buffered. On
    /// error the buffer is cleared: after bad magic or a checksum
    /// failure there is no reliable way to resynchronize inside it.
    pub fn next_frame(&mut self) -> Result<Option<Frame>, CodecError> {
        match decode_frame(&self.buffer) {
            Ok(Some((frame, consumed))) => {
                self.buffer.drain(..consumed);
                Ok(Some(frame))
            }
            Ok(None) => Ok(None),
            Err(error) => {
                self.buffer.clear();
                Err(error)
            }
        }
    }

    /// Returns how many bytes are buffered but not yet consumed by a
    /// complete frame. After a successful `next_frame` this is the
    /// size of the partial frame (or extra frames) still waiting.
    pub fn buffered_len(&self) -> usize { self.buffer.len() }

    /// Returns `true` when nothing is buffered.
    pub fn is_empty(&self) -> bool { self.buffer.is_empty() }

    /// Discards all buffered bytes without decoding them.
    pub fn clear(&mut self) { self.buffer.clear(); }
}

/// Appends `value` to `out` as an unsigned LEB128 varint.
pub fn encode_varint(value: u64, out: &mut Vec<u8>) {
    let mut remaining = value;
    loop {
        let low_seven = (remaining & 0x7F) as u8;
        remaining >>= 7;
        if remaining == 0 {
            out.push(low_seven);
            return;
        }
        out.push(low_seven | 0x80);
    }
}

/// Decodes an unsigned LEB128 varint from the front of `bytes`.
pub fn decode_varint(bytes: &[u8]) -> Result<Option<(u64, usize)>, CodecError> {
    let mut value: u64 = 0;
    let mut shift = 0u32;
    for (index, &byte) in bytes.iter().enumerate() {
        if index == 9 {
            // The tenth byte may contribute only bit 63. Anything
            // larger, or a continuation bit promising an eleventh
            // byte, overflows a u64.
            if byte > 1 {
                return Err(CodecError::VarintOverflow);
            }
            value |= u64::from(byte) << shift;
            return Ok(Some((value, 10)));
        }
        value |= u64::from(byte & 0x7F) << shift;
        if byte & 0x80 == 0 {
            return Ok(Some((value, index + 1)));
        }
        shift += 7;
    }
    Ok(None)
}

/// Maps a signed value to an unsigned one so that small magnitudes
/// of either sign become small unsigned values: `0, -1, 1, -2, 2`
/// map to `0, 1, 2, 3, 4`. Combined with varint encoding this keeps
/// values near zero to one or two bytes, where a plain two's
/// complement cast would make every negative number ten bytes.
pub fn zigzag_encode(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

/// Inverse of [`zigzag_encode`].
pub fn zigzag_decode(value: u64) -> i64 { ((value >> 1) as i64) ^ -((value & 1) as i64) }

/// Builds a message body field by field. Each `write_*` appends one
/// field and returns `&mut Self` for chaining. Fields must be read
/// back with [`ByteReader`] in the order written; the encoding
/// carries no field tags. Length-prefixed fields store a `u32`
/// length and panic if a field exceeds `u32::MAX` bytes.
#[derive(Debug, Default, Clone)]
pub struct ByteWriter {
    buf: Vec<u8>,
}

impl ByteWriter {
    /// Creates an empty writer.
    pub fn new() -> Self { ByteWriter { buf: Vec::new() } }

    /// Creates an empty writer with room for `capacity` bytes before
    /// it needs to grow.
    pub fn with_capacity(capacity: usize) -> Self {
        ByteWriter { buf: Vec::with_capacity(capacity) }
    }

    /// Returns how many bytes have been written so far.
    pub fn len(&self) -> usize { self.buf.len() }

    /// Returns `true` when nothing has been written yet.
    pub fn is_empty(&self) -> bool { self.buf.is_empty() }

    /// Borrows the bytes written so far without consuming the writer.
    pub fn as_slice(&self) -> &[u8] { &self.buf }

    /// Discards everything written so far, keeping the allocation.
    pub fn clear(&mut self) { self.buf.clear(); }

    /// Reserves room for at least `additional` more bytes.
    pub fn reserve(&mut self, additional: usize) { self.buf.reserve(additional); }

    /// Consumes the writer and returns the finished body.
    pub fn into_vec(self) -> Vec<u8> { self.buf }

    fn extend(&mut self, bytes: &[u8]) -> &mut Self {
        self.buf.extend_from_slice(bytes); self
    }

    /// Writes one raw byte.
    pub fn write_u8(&mut self, value: u8) -> &mut Self { self.buf.push(value); self }

    /// Writes a `u16` as two little-endian bytes.
    pub fn write_u16(&mut self, value: u16) -> &mut Self { self.extend(&value.to_le_bytes()) }

    /// Writes a `u32` as four little-endian bytes.
    pub fn write_u32(&mut self, value: u32) -> &mut Self { self.extend(&value.to_le_bytes()) }

    /// Writes a `u64` as eight little-endian bytes.
    pub fn write_u64(&mut self, value: u64) -> &mut Self { self.extend(&value.to_le_bytes()) }

    /// Writes an `i64` as eight little-endian two's complement
    /// bytes. Prefer [`write_zigzag`](ByteWriter::write_zigzag) when
    /// the value is usually small in magnitude.
    pub fn write_i64(&mut self, value: i64) -> &mut Self { self.extend(&value.to_le_bytes()) }

    /// Writes an `f32` as its four little-endian IEEE 754 bytes.
    /// The bit pattern is preserved exactly, including NaN payloads.
    pub fn write_f32(&mut self, value: f32) -> &mut Self { self.extend(&value.to_le_bytes()) }

    /// Writes an `f64` as its eight little-endian IEEE 754 bytes.
    /// The bit pattern is preserved exactly, including NaN payloads.
    pub fn write_f64(&mut self, value: f64) -> &mut Self { self.extend(&value.to_le_bytes()) }

    /// Writes a boolean as one byte: `0` for `false`, `1` for `true`.
    pub fn write_bool(&mut self, value: bool) -> &mut Self { self.buf.push(u8::from(value)); self }

    /// Writes a `u64` as a variable-length LEB128 integer. Small
    /// values take one or two bytes; the largest takes ten.
    pub fn write_varint(&mut self, value: u64) -> &mut Self {
        encode_varint(value, &mut self.buf); self
    }

    /// Writes an `i64` zigzag-mapped and then as a varint, so small
    /// magnitudes of either sign stay short.
    pub fn write_zigzag(&mut self, value: i64) -> &mut Self { self.write_varint(zigzag_encode(value)) }

    /// Writes raw bytes with no length prefix. The reader must know
    /// the length from somewhere else, or the bytes must run to the
    /// end of the body.
    pub fn write_raw(&mut self, bytes: &[u8]) -> &mut Self { self.extend(bytes) }

    /// Writes a byte string prefixed with its length as a `u32`
    /// little-endian count.
    pub fn write_bytes(&mut self, bytes: &[u8]) -> &mut Self {
        let len = u32::try_from(bytes.len()).expect("byte field longer than u32::MAX");
        self.buf.extend_from_slice(&len.to_le_bytes());
        self.buf.extend_from_slice(bytes);
        self
    }

    /// Writes text prefixed with its byte length as a `u32`
    /// little-endian count. The length counts UTF-8 bytes, not
    /// characters.
    pub fn write_string(&mut self, text: &str) -> &mut Self { self.write_bytes(text.as_bytes()) }
}

/// Reads message body fields written by [`ByteWriter`], in order.
#[derive(Debug, Clone)]
pub struct ByteReader<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> ByteReader<'a> {
    /// Creates a reader over `bytes`, positioned at the start.
    pub fn new(bytes: &'a [u8]) -> Self { ByteReader { bytes, position: 0 } }

    /// Returns how many bytes have not been read yet.
    pub fn remaining(&self) -> usize { self.bytes.len() - self.position }

    /// Returns `true` when every byte has been read.
    pub fn is_empty(&self) -> bool { self.remaining() == 0 }

    /// Returns the offset of the next unread byte.
    pub fn position(&self) -> usize { self.position }

    /// Returns the next byte without consuming it, or `None` at the
    /// end of the input.
    pub fn peek_u8(&self) -> Option<u8> { self.bytes.get(self.position).copied() }

    /// Checks that the whole input has been consumed. Fails with
    /// [`CodecError::TrailingBytes`] when bytes remain.
    pub fn expect_end(&self) -> Result<(), CodecError> {
        if self.is_empty() {
            Ok(())
        } else {
            Err(CodecError::TrailingBytes(self.remaining()))
        }
    }

    /// Consumes and returns the next `len` bytes as a borrowed
    /// slice. Fails with [`CodecError::UnexpectedEnd`] when fewer
    /// than `len` bytes remain.
    pub fn read_raw(&mut self, len: usize) -> Result<&'a [u8], CodecError> {
        if self.remaining() < len {
            return Err(CodecError::UnexpectedEnd);
        }
        let start = self.position;
        self.position += len;
        Ok(&self.bytes[start..start + len])
    }

    /// Skips over the next `len` bytes without returning them.
    pub fn skip(&mut self, len: usize) -> Result<(), CodecError> { self.read_raw(len).map(|_| ()) }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], CodecError> {
        Ok(self.read_raw(N)?.try_into().unwrap())
    }

    /// Reads one raw byte.
    pub fn read_u8(&mut self) -> Result<u8, CodecError> { Ok(self.read_raw(1)?[0]) }

    /// Reads a `u16` from two little-endian bytes.
    pub fn read_u16(&mut self) -> Result<u16, CodecError> { Ok(u16::from_le_bytes(self.read_array()?)) }

    /// Reads a `u32` from four little-endian bytes.
    pub fn read_u32(&mut self) -> Result<u32, CodecError> { Ok(u32::from_le_bytes(self.read_array()?)) }

    /// Reads a `u64` from eight little-endian bytes.
    pub fn read_u64(&mut self) -> Result<u64, CodecError> { Ok(u64::from_le_bytes(self.read_array()?)) }

    /// Reads an `i64` from eight little-endian two's complement
    /// bytes.
    pub fn read_i64(&mut self) -> Result<i64, CodecError> { Ok(i64::from_le_bytes(self.read_array()?)) }

    /// Reads an `f32` from its four little-endian IEEE 754 bytes.
    pub fn read_f32(&mut self) -> Result<f32, CodecError> { Ok(f32::from_le_bytes(self.read_array()?)) }

    /// Reads an `f64` from its eight little-endian IEEE 754 bytes.
    pub fn read_f64(&mut self) -> Result<f64, CodecError> { Ok(f64::from_le_bytes(self.read_array()?)) }

    /// Reads a boolean byte. `0` is `false`; any other value is
    /// `true`, so a peer that writes some other non-zero marker is
    /// still understood.
    pub fn read_bool(&mut self) -> Result<bool, CodecError> { Ok(self.read_u8()? != 0) }

    /// Reads a variable-length LEB128 integer. Fails with
    /// [`CodecError::UnexpectedEnd`] when the input ends mid-varint
    /// and with [`CodecError::VarintOverflow`] when the encoding
    /// exceeds 64 bits.
    pub fn read_varint(&mut self) -> Result<u64, CodecError> {
        match decode_varint(&self.bytes[self.position..])? {
            Some((value, consumed)) => {
                self.position += consumed;
                Ok(value)
            }
            None => Err(CodecError::UnexpectedEnd),
        }
    }

    /// Reads a zigzag-mapped variable-length signed integer.
    pub fn read_zigzag(&mut self) -> Result<i64, CodecError> { Ok(zigzag_decode(self.read_varint()?)) }

    /// Reads a length-prefixed byte string and returns it as a
    /// borrowed slice. Fails with [`CodecError::UnexpectedEnd`] when
    /// the length prefix or the claimed bytes run past the input.
    /// The position is left at the start of the field on failure.
    pub fn read_bytes(&mut self) -> Result<&'a [u8], CodecError> {
        let start = self.position;
        let len = self.read_u32()? as usize;
        match self.read_raw(len) {
            Ok(bytes) => Ok(bytes),
            Err(error) => {
                self.position = start;
                Err(error)
            }
        }
    }

    /// Reads a length-prefixed text field. Fails with
    /// [`CodecError::InvalidUtf8`] when the bytes are not valid
    /// UTF-8, and with [`CodecError::UnexpectedEnd`] when the field
    /// runs past the input.
    pub fn read_string(&mut self) -> Result<String, CodecError> {
        let bytes = self.read_bytes()?;
        std::str::from_utf8(bytes).map(str::to_owned).map_err(|_| CodecError::InvalidUtf8)
    }
}

/// The standard base64 alphabet, in value order.
const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Returns the number of base64 characters needed to encode
/// `byte_len` bytes, including padding. Always a multiple of four.
pub fn base64_encoded_len(byte_len: usize) -> usize { byte_len.div_ceil(3) * 4 }

/// Encodes bytes as standard base64 text with `=` padding.
pub fn base64_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(base64_encoded_len(bytes.len()));
    for chunk in bytes.chunks(3) {
        let first = u32::from(chunk[0]);
        let second = u32::from(*chunk.get(1).unwrap_or(&0));
        let third = u32::from(*chunk.get(2).unwrap_or(&0));
        let triple = (first << 16) | (second << 8) | third;
        out.push(BASE64_ALPHABET[(triple >> 18) as usize & 0x3F] as char);
        out.push(BASE64_ALPHABET[(triple >> 12) as usize & 0x3F] as char);
        if chunk.len() > 1 {
            out.push(BASE64_ALPHABET[(triple >> 6) as usize & 0x3F] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(BASE64_ALPHABET[triple as usize & 0x3F] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// Returns the 6-bit value of a base64 character, or `None` when the
/// byte is outside the standard alphabet. Padding is handled by the
/// caller and is not accepted here.
fn base64_value(byte: u8) -> Option<u32> {
    match byte {
        b'A'..=b'Z' => Some(u32::from(byte - b'A')),
        b'a'..=b'z' => Some(u32::from(byte - b'a') + 26),
        b'0'..=b'9' => Some(u32::from(byte - b'0') + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

/// Decodes standard base64 text with `=` padding back into bytes.
pub fn base64_decode(text: &str) -> Result<Vec<u8>, CodecError> {
    let bytes = text.as_bytes();
    if bytes.len() % 4 != 0 {
        return Err(CodecError::InvalidBase64);
    }
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let padding = if bytes.ends_with(b"==") {
        2
    } else if bytes.ends_with(b"=") {
        1
    } else {
        0
    };
    // Padding may appear only at the very end, in the amount just
    // counted. A '=' anywhere earlier is malformed.
    if bytes[..bytes.len() - padding].contains(&b'=') {
        return Err(CodecError::InvalidBase64);
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    let group_count = bytes.len() / 4;
    for (group_index, group) in bytes.chunks(4).enumerate() {
        let is_last = group_index + 1 == group_count;
        let group_padding = if is_last { padding } else { 0 };
        let mut values = [0u32; 4];
        for (slot, &byte) in group.iter().enumerate() {
            if slot >= 4 - group_padding {
                values[slot] = 0;
            } else {
                values[slot] = base64_value(byte).ok_or(CodecError::InvalidBase64)?;
            }
        }
        // The bits that padding discards must be zero in a canonical
        // encoding; non-zero bits mean the text was not produced by
        // a conforming encoder and may have been altered.
        match group_padding {
            1 if values[2] & 0x03 != 0 => return Err(CodecError::InvalidBase64),
            2 if values[1] & 0x0F != 0 => return Err(CodecError::InvalidBase64),
            _ => {}
        }
        let triple = (values[0] << 18) | (values[1] << 12) | (values[2] << 6) | values[3];
        out.push((triple >> 16) as u8);
        if group_padding < 2 {
            out.push((triple >> 8) as u8);
        }
        if group_padding < 1 {
            out.push(triple as u8);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deterministic pseudo-random bytes; varied and reproducible is
    /// all the codec tests need.
    fn sample_bytes(len: usize, seed: u32) -> Vec<u8> {
        let mut state = seed.wrapping_mul(2_654_435_761).wrapping_add(1);
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            out.push((state >> 24) as u8);
        }
        out
    }

    fn round_trip(frame: &Frame) -> Frame {
        let wire = encode_frame(frame).unwrap();
        let (decoded, consumed) = decode_frame(&wire).unwrap().unwrap();
        assert_eq!(consumed, wire.len());
        assert_eq!(consumed, frame.encoded_len());
        decoded
    }

    #[test]
    fn frame_round_trips() {
        let empty = Frame::new(7, Vec::new());
        assert!(empty.is_empty());
        assert_eq!(encode_frame(&empty).unwrap().len(), FRAME_OVERHEAD);
        assert_eq!(round_trip(&empty), empty);

        let text = Frame::text(3, "hello, world");
        assert_eq!(round_trip(&text).payload_text().unwrap(), "hello, world");

        for kind in 0u8..=255 {
            let frame = Frame::new(kind, vec![kind, kind.wrapping_add(1)]);
            assert_eq!(round_trip(&frame), frame);
        }

        let binary = Frame::new(0, (0u8..=255).collect());
        let decoded = round_trip(&binary);
        assert_eq!(decoded, binary);
        assert_eq!(decoded.payload_text(), Err(CodecError::InvalidUtf8));

        let large = Frame::new(9, sample_bytes(1024 * 1024, 17));
        assert_eq!(round_trip(&large), large);
    }

    #[test]
    fn frame_wire_layout_is_exact() {
        let wire = encode_frame(&Frame::text(0x2A, "abc")).unwrap();
        assert_eq!(&wire[0..4], &FRAME_MAGIC);
        assert_eq!(wire[4], 0x2A);
        assert_eq!(&wire[5..9], &3u32.to_le_bytes());
        assert_eq!(&wire[9..12], b"abc");
        let stored = u32::from_le_bytes([wire[12], wire[13], wire[14], wire[15]]);
        assert_eq!(stored, crc32(&wire[4..12]));
    }

    #[test]
    fn concatenated_frames_decode_in_sequence() {
        let frames = [Frame::text(1, "first"), Frame::new(2, Vec::new()),
            Frame::new(3, sample_bytes(500, 4)), Frame::text(4, "last")];
        let mut wire = Vec::new();
        for frame in &frames {
            wire.extend_from_slice(&encode_frame(frame).unwrap());
        }
        let mut offset = 0;
        for expected in &frames {
            let (decoded, consumed) = decode_frame(&wire[offset..]).unwrap().unwrap();
            assert_eq!(&decoded, expected);
            offset += consumed;
        }
        assert_eq!(offset, wire.len());
        assert_eq!(decode_frame(&wire[offset..]).unwrap(), None);
    }

    #[test]
    fn partial_frame_needs_more_bytes() {
        let wire = encode_frame(&Frame::text(5, "a payload of some length")).unwrap();
        // Every proper prefix is incomplete rather than erroneous,
        // including prefixes inside magic, header, payload, checksum.
        for cut in 0..wire.len() {
            assert_eq!(decode_frame(&wire[..cut]).unwrap(), None, "cut {cut}");
        }
        assert!(decode_frame(&wire).unwrap().is_some());
    }

    #[test]
    fn bad_magic_is_rejected() {
        let mut wire = encode_frame(&Frame::text(1, "data")).unwrap();
        wire[0] = b'X';
        assert_eq!(decode_frame(&wire), Err(CodecError::BadMagic));
        // A short prefix that already disagrees is rejected at once.
        for prefix in [&b"X"[..], b"PLX", b"PLN2"] {
            assert_eq!(decode_frame(prefix), Err(CodecError::BadMagic));
        }
        // A correct prefix, however short, asks for more bytes.
        for prefix in [&b""[..], b"P", b"PLN", b"PLN1"] {
            assert_eq!(decode_frame(prefix).unwrap(), None);
        }
    }

    #[test]
    fn corruption_fails_checksum() {
        let wire = encode_frame(&Frame::text(1, "important contents")).unwrap();
        let mut payload_flipped = wire.clone();
        payload_flipped[HEADER_BYTES] ^= 0x01;
        assert_eq!(decode_frame(&payload_flipped), Err(CodecError::ChecksumMismatch));

        let mut kind_flipped = wire.clone();
        kind_flipped[4] ^= 0x80;
        assert_eq!(decode_frame(&kind_flipped), Err(CodecError::ChecksumMismatch));

        // Shrinking the length keeps the frame "complete" but moves
        // where the checksum is read from, which must still fail.
        let mut length_shrunk = wire.clone();
        length_shrunk[5] -= 1;
        assert_eq!(decode_frame(&length_shrunk), Err(CodecError::ChecksumMismatch));

        let mut checksum_flipped = wire;
        let last = checksum_flipped.len() - 1;
        checksum_flipped[last] ^= 0x01;
        assert_eq!(decode_frame(&checksum_flipped), Err(CodecError::ChecksumMismatch));
    }

    #[test]
    fn oversized_payloads_are_rejected() {
        let frame = Frame::new(1, vec![0u8; MAX_FRAME_BYTES + 1]);
        assert_eq!(encode_frame(&frame), Err(CodecError::TooLarge(MAX_FRAME_BYTES + 1)));

        // A header claiming one byte over the cap is refused without
        // waiting for the claimed payload to arrive.
        let mut wire = Vec::new();
        wire.extend_from_slice(&FRAME_MAGIC);
        wire.push(1);
        wire.extend_from_slice(&((MAX_FRAME_BYTES + 1) as u32).to_le_bytes());
        assert_eq!(decode_frame(&wire), Err(CodecError::TooLarge(MAX_FRAME_BYTES + 1)));

        // A claim of exactly the cap is legal and simply incomplete.
        let mut at_cap = Vec::new();
        at_cap.extend_from_slice(&FRAME_MAGIC);
        at_cap.push(1);
        at_cap.extend_from_slice(&(MAX_FRAME_BYTES as u32).to_le_bytes());
        assert_eq!(decode_frame(&at_cap).unwrap(), None);
    }

    #[test]
    fn decoder_handles_byte_by_byte_delivery() {
        let frames = [Frame::text(1, "one"), Frame::new(2, sample_bytes(300, 8)),
            Frame::new(3, Vec::new())];
        let mut wire = Vec::new();
        for frame in &frames {
            wire.extend_from_slice(&encode_frame(frame).unwrap());
        }
        let mut decoder = FrameDecoder::new();
        let mut received = Vec::new();
        for &byte in &wire {
            decoder.push(&[byte]);
            while let Some(frame) = decoder.next_frame().unwrap() {
                received.push(frame);
            }
        }
        assert_eq!(received, frames);
        assert_eq!(decoder.buffered_len(), 0);
        assert!(decoder.is_empty());
    }

    #[test]
    fn decoder_handles_many_frames_and_partial_tail() {
        let mut wire = Vec::new();
        for kind in 0u8..20 {
            let frame = Frame::text(kind, &format!("message {kind}"));
            wire.extend_from_slice(&encode_frame(&frame).unwrap());
        }
        let tail = Frame::text(99, "split across reads");
        let tail_wire = encode_frame(&tail).unwrap();
        wire.extend_from_slice(&tail_wire[..10]);

        let mut decoder = FrameDecoder::with_capacity(4096);
        decoder.push(&wire);
        let mut kinds = Vec::new();
        while let Some(frame) = decoder.next_frame().unwrap() {
            kinds.push(frame.kind);
        }
        assert_eq!(kinds, (0u8..20).collect::<Vec<_>>());
        assert_eq!(decoder.buffered_len(), 10);
        decoder.push(&tail_wire[10..]);
        assert_eq!(decoder.next_frame().unwrap(), Some(tail));
        assert_eq!(decoder.next_frame().unwrap(), None);
    }

    #[test]
    fn decoder_clears_buffer_on_error_and_on_request() {
        let mut decoder = FrameDecoder::new();
        decoder.push(b"not a frame at all");
        assert_eq!(decoder.next_frame(), Err(CodecError::BadMagic));
        assert_eq!(decoder.buffered_len(), 0);
        // After the error the decoder is usable again from scratch.
        let frame = Frame::text(1, "fresh start");
        decoder.push(&encode_frame(&frame).unwrap());
        assert_eq!(decoder.next_frame().unwrap(), Some(frame));

        let mut decoder = FrameDecoder::default();
        decoder.push(b"PLN1\x01");
        decoder.clear();
        assert!(decoder.is_empty());
        assert_eq!(decoder.next_frame().unwrap(), None);
    }

    #[test]
    fn varint_round_trip_boundaries() {
        let values = [
            0u64, 1, 63, 127, 128, 255, 300, 16_383, 16_384, 2_097_151,
            2_097_152, u32::MAX as u64, u32::MAX as u64 + 1, u64::MAX - 1, u64::MAX,
        ];
        for value in values {
            let mut encoded = Vec::new();
            encode_varint(value, &mut encoded);
            let (decoded, consumed) = decode_varint(&encoded).unwrap().unwrap();
            assert_eq!(decoded, value);
            assert_eq!(consumed, encoded.len());
        }
    }

    #[test]
    fn varint_exact_encodings() {
        let cases: &[(u64, &[u8])] = &[
            (0, &[0x00]),
            (1, &[0x01]),
            (127, &[0x7F]),
            (128, &[0x80, 0x01]),
            (300, &[0xAC, 0x02]),
            (16_384, &[0x80, 0x80, 0x01]),
            (u64::MAX, &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01]),
        ];
        for (value, expected) in cases {
            let mut encoded = Vec::new();
            encode_varint(*value, &mut encoded);
            assert_eq!(encoded, *expected, "value {value}");
        }
        // Decoding reports consumption and leaves the tail alone.
        let mut bytes = Vec::new();
        encode_varint(300, &mut bytes);
        bytes.extend_from_slice(b"trailing");
        let (value, consumed) = decode_varint(&bytes).unwrap().unwrap();
        assert_eq!(value, 300);
        assert_eq!(&bytes[consumed..], b"trailing");
    }

    #[test]
    fn varint_incomplete_overflow_and_non_shortest() {
        assert_eq!(decode_varint(&[]).unwrap(), None);
        assert_eq!(decode_varint(&[0x80]).unwrap(), None);
        assert_eq!(decode_varint(&[0xFF, 0xFF]).unwrap(), None);
        assert_eq!(decode_varint(&[0xFF; 9]).unwrap(), None);

        // Tenth byte setting bits above bit 63.
        let mut too_wide = vec![0xFF; 9];
        too_wide.push(0x02);
        assert_eq!(decode_varint(&too_wide), Err(CodecError::VarintOverflow));
        // Tenth byte with a continuation bit, promising an eleventh.
        let mut too_long = vec![0xFF; 9];
        too_long.push(0x81);
        assert_eq!(decode_varint(&too_long), Err(CodecError::VarintOverflow));
        // Eleven bytes even when the value itself would be small.
        let mut padded = vec![0x80; 10];
        padded.push(0x00);
        assert_eq!(decode_varint(&padded), Err(CodecError::VarintOverflow));

        // Non-shortest encodings that fit are accepted.
        assert_eq!(decode_varint(&[0x80, 0x00]).unwrap(), Some((0, 2)));
        assert_eq!(decode_varint(&[0x81, 0x80, 0x80, 0x00]).unwrap(), Some((1, 4)));
    }

    #[test]
    fn zigzag_mapping_and_round_trip() {
        let cases = [
            (0i64, 0u64), (-1, 1), (1, 2), (-2, 3), (2, 4), (-64, 127),
            (64, 128), (i64::MAX, u64::MAX - 1), (i64::MIN, u64::MAX),
        ];
        for (signed, unsigned) in cases {
            assert_eq!(zigzag_encode(signed), unsigned);
            assert_eq!(zigzag_decode(unsigned), signed);
        }
        for value in -10_000i64..=10_000 {
            assert_eq!(zigzag_decode(zigzag_encode(value)), value);
        }
    }

    #[test]
    fn writer_reader_round_trip_all_types() {
        let mut writer = ByteWriter::new();
        assert!(writer.is_empty());
        writer.write_u8(0xAB).write_u16(0xBEEF).write_u32(0xDEAD_BEEF);
        writer.write_u64(0x0123_4567_89AB_CDEF).write_i64(-9_876_543_210);
        writer.write_f32(1.5).write_f64(-2.25).write_bool(true).write_bool(false);
        writer.write_varint(0).write_varint(u64::MAX);
        writer.write_zigzag(-1).write_zigzag(i64::MIN);
        writer.write_bytes(b"raw \x00 bytes \xFF").write_bytes(b"");
        writer.write_string("plain text").write_string("");
        writer.write_string("héllo wörld — ünïcode ✓");
        let body = writer.into_vec();

        let mut reader = ByteReader::new(&body);
        assert_eq!(reader.position(), 0);
        assert_eq!(reader.remaining(), body.len());
        assert_eq!(reader.read_u8().unwrap(), 0xAB);
        assert_eq!(reader.read_u16().unwrap(), 0xBEEF);
        assert_eq!(reader.read_u32().unwrap(), 0xDEAD_BEEF);
        assert_eq!(reader.read_u64().unwrap(), 0x0123_4567_89AB_CDEF);
        assert_eq!(reader.read_i64().unwrap(), -9_876_543_210);
        assert_eq!(reader.read_f32().unwrap(), 1.5);
        assert_eq!(reader.read_f64().unwrap(), -2.25);
        assert!(reader.read_bool().unwrap());
        assert!(!reader.read_bool().unwrap());
        assert_eq!(reader.read_varint().unwrap(), 0);
        assert_eq!(reader.read_varint().unwrap(), u64::MAX);
        assert_eq!(reader.read_zigzag().unwrap(), -1);
        assert_eq!(reader.read_zigzag().unwrap(), i64::MIN);
        assert_eq!(reader.read_bytes().unwrap(), b"raw \x00 bytes \xFF");
        assert_eq!(reader.read_bytes().unwrap(), b"");
        assert_eq!(reader.read_string().unwrap(), "plain text");
        assert_eq!(reader.read_string().unwrap(), "");
        assert_eq!(reader.read_string().unwrap(), "héllo wörld — ünïcode ✓");
        assert!(reader.is_empty());
        reader.expect_end().unwrap();
    }

    #[test]
    fn writer_layout_and_float_bits() {
        let mut writer = ByteWriter::with_capacity(16);
        writer.write_u16(0x0102).write_u32(0x0304_0506).write_bool(true);
        assert_eq!(writer.as_slice(), &[0x02, 0x01, 0x06, 0x05, 0x04, 0x03, 0x01]);
        assert_eq!(writer.len(), 7);
        writer.clear();
        assert!(writer.is_empty());
        writer.write_string("ab");
        // Length prefix counts bytes and comes first.
        assert_eq!(writer.as_slice(), &[2, 0, 0, 0, b'a', b'b']);

        let mut writer = ByteWriter::new();
        writer.write_f64(f64::NAN).write_f64(f64::INFINITY);
        writer.write_f64(-0.0).write_f32(f32::NEG_INFINITY);
        let body = writer.into_vec();
        let mut reader = ByteReader::new(&body);
        assert!(reader.read_f64().unwrap().is_nan());
        assert_eq!(reader.read_f64().unwrap(), f64::INFINITY);
        assert_eq!(reader.read_f64().unwrap().to_bits(), (-0.0f64).to_bits());
        assert_eq!(reader.read_f32().unwrap(), f32::NEG_INFINITY);
        reader.expect_end().unwrap();
    }

    #[test]
    fn reader_truncated_fields_fail_cleanly() {
        let short = [0x01u8, 0x02, 0x03];
        let mut reader = ByteReader::new(&short);
        assert_eq!(reader.read_u32(), Err(CodecError::UnexpectedEnd));
        assert_eq!(reader.read_u64(), Err(CodecError::UnexpectedEnd));
        assert_eq!(reader.read_i64(), Err(CodecError::UnexpectedEnd));
        assert_eq!(reader.read_f64(), Err(CodecError::UnexpectedEnd));
        assert_eq!(reader.position(), 0, "failed reads must not advance");
        assert_eq!(reader.read_u16().unwrap(), 0x0201);
        assert_eq!(reader.read_u16(), Err(CodecError::UnexpectedEnd));
        assert_eq!(reader.position(), 2);

        let mut empty = ByteReader::new(&[]);
        assert_eq!(empty.read_u8(), Err(CodecError::UnexpectedEnd));
        assert_eq!(empty.read_bool(), Err(CodecError::UnexpectedEnd));
        assert_eq!(empty.read_varint(), Err(CodecError::UnexpectedEnd));
        assert_eq!(empty.read_bytes(), Err(CodecError::UnexpectedEnd));
        assert_eq!(empty.peek_u8(), None);

        // Length prefix claiming ten bytes but supplying three.
        let body = [10u8, 0, 0, 0, b'a', b'b', b'c'];
        let mut reader = ByteReader::new(&body);
        assert_eq!(reader.read_bytes(), Err(CodecError::UnexpectedEnd));
        assert_eq!(reader.position(), 0);
        assert_eq!(reader.read_string(), Err(CodecError::UnexpectedEnd));
        assert_eq!(reader.position(), 0);
    }

    #[test]
    fn reader_specific_errors() {
        let mut writer = ByteWriter::new();
        writer.write_bytes(&[0xFF, 0xFE, 0x41]);
        let body = writer.into_vec();
        let mut reader = ByteReader::new(&body);
        assert_eq!(reader.read_string(), Err(CodecError::InvalidUtf8));

        let mut incomplete = ByteReader::new(&[0x80, 0x80]);
        assert_eq!(incomplete.read_varint(), Err(CodecError::UnexpectedEnd));
        let overflow = [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F];
        let mut wide = ByteReader::new(&overflow);
        assert_eq!(wide.read_varint(), Err(CodecError::VarintOverflow));
        assert_eq!(wide.read_zigzag(), Err(CodecError::VarintOverflow));
    }

    #[test]
    fn reader_peek_skip_trailing_and_bool() {
        let body = [9u8, 8, 7, 6, 5];
        let mut reader = ByteReader::new(&body);
        assert_eq!(reader.peek_u8(), Some(9));
        assert_eq!(reader.position(), 0, "peek must not consume");
        reader.skip(2).unwrap();
        assert_eq!(reader.read_raw(2).unwrap(), &[7, 6]);
        assert_eq!(reader.expect_end(), Err(CodecError::TrailingBytes(1)));
        assert_eq!(reader.skip(2), Err(CodecError::UnexpectedEnd));
        reader.skip(1).unwrap();
        reader.expect_end().unwrap();
        assert_eq!(reader.peek_u8(), None);

        let mut reader = ByteReader::new(&[0u8, 1, 2, 0xFF]);
        assert!(!reader.read_bool().unwrap());
        assert!(reader.read_bool().unwrap());
        assert!(reader.read_bool().unwrap());
        assert!(reader.read_bool().unwrap());
    }

    #[test]
    fn base64_known_vectors() {
        let cases: &[(&[u8], &str)] = &[
            (b"", ""), (b"f", "Zg=="), (b"fo", "Zm8="), (b"foo", "Zm9v"),
            (b"foob", "Zm9vYg=="), (b"fooba", "Zm9vYmE="),
            (b"foobar", "Zm9vYmFy"), (b"\x00", "AA=="),
            (b"\xFF\xFF\xFF", "////"), (b"\xFB\xEF", "++8="),
            (b"hello, world", "aGVsbG8sIHdvcmxk"),
        ];
        for (raw, encoded) in cases {
            assert_eq!(base64_encode(raw), *encoded);
            assert_eq!(base64_decode(encoded).unwrap(), *raw);
            assert_eq!(base64_encoded_len(raw.len()), encoded.len());
        }
    }

    #[test]
    fn base64_round_trip_binary_data() {
        // Every length 0..=64 exercises all padding cases.
        for len in 0..=64usize {
            let data = sample_bytes(len, len as u32 + 3);
            let encoded = base64_encode(&data);
            assert_eq!(encoded.len() % 4, 0);
            assert_eq!(base64_decode(&encoded).unwrap(), data, "len {len}");
        }
        let all_bytes: Vec<u8> = (0u8..=255).collect();
        assert_eq!(base64_decode(&base64_encode(&all_bytes)).unwrap(), all_bytes);
        let large = sample_bytes(10_000, 99);
        assert_eq!(base64_decode(&base64_encode(&large)).unwrap(), large);
    }

    #[test]
    fn base64_rejects_malformed_input() {
        // Missing/short/excess padding, padding mid-text, embedded
        // whitespace, unpadded tail, URL-safe alphabet, characters
        // outside the alphabet, non-zero discarded bits, non-ASCII.
        let invalid = [
            "Zg", "Zg=", "Zg===", "Z===", "====", "Zm=v", "Zg==Zg==",
            "Zm9v Yg==", "Zm9v\nYg==", "Zm9vYg", "-m9v", "_m9v",
            "Zm9!", "Zh==", "Zm9=", "éééé",
        ];
        for text in invalid {
            assert_eq!(base64_decode(text), Err(CodecError::InvalidBase64), "input {text:?}");
        }
    }

    #[test]
    fn error_messages_are_descriptive() {
        let errors = [
            CodecError::TooLarge(123), CodecError::BadMagic, CodecError::Truncated,
            CodecError::ChecksumMismatch, CodecError::InvalidUtf8,
            CodecError::VarintOverflow, CodecError::UnexpectedEnd,
            CodecError::InvalidBase64, CodecError::TrailingBytes(4),
        ];
        for error in &errors {
            let message = error.to_string();
            assert!(!message.is_empty());
            let as_error: &dyn std::error::Error = error;
            assert_eq!(as_error.to_string(), message);
        }
        assert!(CodecError::TooLarge(123).to_string().contains("123"));
        assert!(CodecError::TrailingBytes(4).to_string().contains('4'));
    }
}
