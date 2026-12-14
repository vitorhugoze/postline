//! A single stored message and its on-disk binary encoding.
//!
//! A [`MessageRecord`] is the unit that the rest of the system appends to a
//! log and reads back later. It carries a position (`offset`), the time it
//! was accepted (`timestamp_ms`), an optional routing `key`, the payload
//! (`value`), and a small list of named string `headers` that describe the
//! payload without being part of it.
//!
//! # Binary format
//!
//! Records are encoded back to back with no padding and no separators, so
//! the encoding itself must say where one record ends and the next begins.
//! All integers are little-endian. The layout is:
//!
//! ```text
//! field          size        notes
//! -------------  ----------  --------------------------------------------
//! magic          4 bytes     the ASCII bytes "PLR1"
//! total_len      u32         bytes after this field, checksum included
//! offset         u64         position of the record within its stream
//! timestamp_ms   i64         milliseconds since the Unix epoch
//! key_len        i32         -1 when there is no key, otherwise >= 0
//! key            key_len     present only when key_len >= 0
//! value_len      u32         payload length in bytes
//! value          value_len   payload bytes, may be empty or binary
//! header_count   u16         number of headers that follow
//! headers        variable    see below
//! checksum       u32         CRC-32 of every byte before this field
//! ```
//!
//! Each header is stored as a `u16` name length, the name bytes, a `u16`
//! value length, and the value bytes. Header names and values are UTF-8.
//!
//! The full size of an encoded record is `8 + total_len` bytes: four bytes
//! of magic, four bytes of `total_len`, and then the `total_len` bytes the
//! length describes. [`peek_total_len`] exposes that arithmetic so a reader
//! that has only the first eight bytes can learn how much more to read.
//!
//! The checksum covers everything before it, so a reader can detect a
//! torn write or a flipped byte before trusting any field. A record may
//! not exceed [`MAX_RECORD_BYTES`] encoded, may carry at most
//! [`MAX_HEADERS`] headers, and each header name and value must fit in a
//! `u16` length; [`MessageRecord::encode`] panics past those header
//! limits, so callers handling outside records should check first.

use std::fmt;

/// Magic bytes at the start of every encoded record.
const MAGIC: &[u8; 4] = b"PLR1";

/// Largest encoded record, in bytes, that decoding will accept.
///
/// The limit exists so that a corrupt length field cannot make a reader
/// try to buffer an unbounded amount of data while looking for the end of
/// a record that does not really exist.
pub const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// Largest number of headers a single record may carry.
///
/// Headers are meant for small pieces of metadata, so a generous but
/// finite cap keeps a corrupt header count from turning into a long,
/// pointless scan. The wire format stores the count in a `u16`, and this
/// cap sits well below that.
pub const MAX_HEADERS: usize = 1024;

/// Longest header name accepted by [`validate_header_name`], in bytes.
pub const MAX_HEADER_NAME_BYTES: usize = 128;

/// Bytes before the variable part of a record: magic plus `total_len`.
const PREFIX_BYTES: usize = 8;

/// Smallest legal value of the `total_len` field.
///
/// That is offset (8) + timestamp (8) + key length (4) + value length (4)
/// + header count (2) + checksum (4), with an empty key, an empty value,
/// and no headers.
const MIN_TOTAL_LEN: usize = 8 + 8 + 4 + 4 + 2 + 4;

/// Smallest possible encoded record, in bytes.
const MIN_RECORD_BYTES: usize = PREFIX_BYTES + MIN_TOTAL_LEN;

/// A named string attached to a record. Names are compared exactly,
/// byte for byte, with no case folding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    /// Name of the header, for example `"content-type"`.
    pub name: String,
    /// Value of the header, for example `"text/plain"`.
    pub value: String,
}

impl Header {
    /// Creates a header from anything that converts into a `String`.
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Header {
            name: name.into(),
            value: value.into(),
        }
    }

    /// Returns true when this header's name follows the naming rules.
    pub fn has_valid_name(&self) -> bool {
        validate_header_name(&self.name)
    }
}

/// One message stored in a stream. The storage layer fills in `offset`
/// and `timestamp_ms` on append; a fresh record has both at zero. The
/// optional `key` groups related records, and `value` is opaque bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageRecord {
    /// Position of this record within its stream, counting from zero.
    pub offset: u64,
    /// Milliseconds since the Unix epoch when the record was accepted.
    pub timestamp_ms: i64,
    /// Optional key bytes, or `None` when the record has no key.
    pub key: Option<Vec<u8>>,
    /// Payload bytes. May be empty and may contain zero bytes.
    pub value: Vec<u8>,
    /// Metadata headers, in the order they were added.
    pub headers: Vec<Header>,
}

impl MessageRecord {
    /// Creates a record holding `value`, with no key and no headers.
    ///
    /// The offset and timestamp start at zero; the storage layer assigns
    /// real values when the record is appended.
    pub fn new(value: Vec<u8>) -> Self {
        MessageRecord {
            offset: 0,
            timestamp_ms: 0,
            key: None,
            value,
            headers: Vec::new(),
        }
    }

    /// Creates a record holding `value` under `key`. An empty key is
    /// allowed and distinct from having no key at all.
    pub fn with_key(key: Vec<u8>, value: Vec<u8>) -> Self {
        MessageRecord {
            offset: 0,
            timestamp_ms: 0,
            key: Some(key),
            value,
            headers: Vec::new(),
        }
    }

    /// Returns a copy of this record with the timestamp replaced.
    pub fn with_timestamp_ms(mut self, timestamp_ms: i64) -> Self {
        self.timestamp_ms = timestamp_ms;
        self
    }

    /// Returns a copy with one more header appended, even when a header
    /// with the same name already exists.
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push(Header::new(name, value));
        self
    }

    /// Looks up the first header with the given name, if any.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|header| header.name == name)
            .map(|header| header.value.as_str())
    }

    /// Sets a header, replacing any with the same name. The replacement
    /// keeps the first replaced header's position, duplicates are
    /// removed, and a new name is appended at the end.
    pub fn set_header(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        let value = value.into();
        let mut replaced = false;
        self.headers.retain_mut(|header| {
            if header.name != name {
                return true;
            }
            if replaced {
                // A later duplicate of a name we already replaced.
                return false;
            }
            header.value = value.clone();
            replaced = true;
            true
        });
        if !replaced {
            self.headers.push(Header { name, value });
        }
    }

    /// Removes every header with the given name; true if any went.
    pub fn remove_header(&mut self, name: &str) -> bool {
        let before = self.headers.len();
        self.headers.retain(|header| header.name != name);
        self.headers.len() != before
    }

    /// Views the key as text, when there is a key and it is valid UTF-8.
    pub fn key_text(&self) -> Option<&str> {
        self.key
            .as_deref()
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
    }

    /// Views the payload as text, when it is valid UTF-8.
    pub fn value_text(&self) -> Option<&str> {
        std::str::from_utf8(&self.value).ok()
    }

    /// Returns true when the payload is empty.
    pub fn has_empty_value(&self) -> bool {
        self.value.is_empty()
    }

    /// Approximate encoded size in bytes. It is exact for records the
    /// encoder accepts, but callers should treat it as a sizing hint.
    pub fn size_bytes(&self) -> usize {
        encoded_len(self)
    }

    /// Encodes the record into its binary form.
    ///
    /// # Panics
    ///
    /// Panics past [`MAX_HEADERS`] headers, a header name or value over
    /// `u16::MAX` bytes, or a key over `i32::MAX` bytes.
    pub fn encode(&self) -> Vec<u8> {
        assert!(
            self.headers.len() <= MAX_HEADERS,
            "record has {} headers, more than the limit of {}",
            self.headers.len(),
            MAX_HEADERS
        );
        for header in &self.headers {
            assert!(
                header.name.len() <= u16::MAX as usize,
                "header name is longer than {} bytes",
                u16::MAX
            );
            assert!(
                header.value.len() <= u16::MAX as usize,
                "header value is longer than {} bytes",
                u16::MAX
            );
        }
        if let Some(key) = &self.key {
            assert!(
                key.len() <= i32::MAX as usize,
                "key is longer than {} bytes",
                i32::MAX
            );
        }

        let mut out = Vec::with_capacity(encoded_len(self));
        out.extend_from_slice(MAGIC);
        // Placeholder for total_len, patched once the rest is written.
        out.extend_from_slice(&[0u8; 4]);
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.timestamp_ms.to_le_bytes());
        match &self.key {
            Some(key) => {
                out.extend_from_slice(&(key.len() as i32).to_le_bytes());
                out.extend_from_slice(key);
            }
            None => {
                out.extend_from_slice(&(-1i32).to_le_bytes());
            }
        }
        out.extend_from_slice(&(self.value.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.value);
        out.extend_from_slice(&(self.headers.len() as u16).to_le_bytes());
        for header in &self.headers {
            out.extend_from_slice(&(header.name.len() as u16).to_le_bytes());
            out.extend_from_slice(header.name.as_bytes());
            out.extend_from_slice(&(header.value.len() as u16).to_le_bytes());
            out.extend_from_slice(header.value.as_bytes());
        }
        // total_len counts everything after its own field, which includes
        // the four checksum bytes that are about to be appended.
        let total_len = (out.len() - PREFIX_BYTES + 4) as u32;
        out[4..8].copy_from_slice(&total_len.to_le_bytes());
        let checksum = crate::crc::crc32(&out);
        out.extend_from_slice(&checksum.to_le_bytes());
        debug_assert_eq!(out.len(), encoded_len(self));
        out
    }

    /// Decodes one record from `bytes`, which must hold exactly one
    /// encoded record. Streaming readers use [`peek_total_len`] to learn
    /// how many bytes to hand over. The checksum is verified before any
    /// field is trusted.
    pub fn decode(bytes: &[u8]) -> Result<Self, RecordError> {
        if bytes.len() >= MAGIC.len() && &bytes[..MAGIC.len()] != MAGIC.as_slice() {
            return Err(RecordError::BadMagic);
        }
        if bytes.len() < PREFIX_BYTES {
            return Err(RecordError::Truncated);
        }
        let total_len = read_u32(bytes, 4) as usize;
        if total_len < MIN_TOTAL_LEN || PREFIX_BYTES + total_len > MAX_RECORD_BYTES {
            return Err(RecordError::InvalidLength);
        }
        let record_len = PREFIX_BYTES + total_len;
        if bytes.len() < record_len {
            return Err(RecordError::Truncated);
        }
        if bytes.len() > record_len {
            return Err(RecordError::InvalidLength);
        }

        let checksum_at = record_len - 4;
        let stored = read_u32(bytes, checksum_at);
        let computed = crate::crc::crc32(&bytes[..checksum_at]);
        if stored != computed {
            return Err(RecordError::ChecksumMismatch);
        }

        // From here on, every field must fit before the checksum. A field
        // that claims to run past it means the lengths inside the record
        // disagree with total_len, which is an invalid length even though
        // the checksum matched.
        let mut cursor = Cursor::new(&bytes[PREFIX_BYTES..checksum_at]);
        let offset = cursor.u64()?;
        let timestamp_ms = cursor.i64()?;
        let key_len = cursor.i32()?;
        let key = match key_len {
            -1 => None,
            len if len >= 0 => Some(cursor.take(len as usize)?.to_vec()),
            _ => return Err(RecordError::InvalidLength),
        };
        let value_len = cursor.u32()? as usize;
        let value = cursor.take(value_len)?.to_vec();
        let header_count = cursor.u16()? as usize;
        if header_count > MAX_HEADERS {
            return Err(RecordError::TooManyHeaders);
        }
        let mut headers = Vec::with_capacity(header_count);
        for _ in 0..header_count {
            let name_len = cursor.u16()? as usize;
            let name = cursor.text(name_len)?;
            let value_len = cursor.u16()? as usize;
            let header_value = cursor.text(value_len)?;
            headers.push(Header {
                name,
                value: header_value,
            });
        }
        if !cursor.is_exhausted() {
            return Err(RecordError::InvalidLength);
        }

        Ok(MessageRecord {
            offset,
            timestamp_ms,
            key,
            value,
            headers,
        })
    }
}

/// Why a byte slice could not be decoded as a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RecordError {
    /// The slice ended before the record did, as in a torn write.
    Truncated,
    /// The first four bytes were not the record magic.
    BadMagic,
    /// The stored checksum did not match the bytes it covers.
    ChecksumMismatch,
    /// A length field was impossible: too small, beyond the size limit,
    /// running past the end of the record, or leaving trailing bytes.
    InvalidLength,
    /// A header name or value was not valid UTF-8.
    InvalidUtf8,
    /// The record claimed more headers than [`MAX_HEADERS`] allows.
    TooManyHeaders,
}

impl fmt::Display for RecordError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            RecordError::Truncated => "record is truncated",
            RecordError::BadMagic => "record does not start with the expected magic bytes",
            RecordError::ChecksumMismatch => "record checksum does not match its contents",
            RecordError::InvalidLength => "record contains an invalid length",
            RecordError::InvalidUtf8 => "record header is not valid UTF-8",
            RecordError::TooManyHeaders => "record has too many headers",
        };
        f.write_str(message)
    }
}

impl std::error::Error for RecordError {}

/// Exact number of bytes [`MessageRecord::encode`] will produce. The
/// sum saturates at `usize::MAX` rather than overflowing.
pub fn encoded_len(record: &MessageRecord) -> usize {
    let mut total = MIN_RECORD_BYTES;
    if let Some(key) = &record.key {
        total = total.saturating_add(key.len());
    }
    total = total.saturating_add(record.value.len());
    for header in &record.headers {
        // Two length fields of two bytes each, plus the text itself.
        total = total.saturating_add(4);
        total = total.saturating_add(header.name.len());
        total = total.saturating_add(header.value.len());
    }
    total
}

/// Learns the full byte length of a record from its eight prefix bytes.
/// Returns `None` when fewer bytes are given, the magic does not match,
/// or the claimed length is implausible: below the smallest legal
/// record or above [`MAX_RECORD_BYTES`].
pub fn peek_total_len(bytes: &[u8]) -> Option<usize> {
    if bytes.len() < PREFIX_BYTES {
        return None;
    }
    if &bytes[..MAGIC.len()] != MAGIC.as_slice() {
        return None;
    }
    let total_len = read_u32(bytes, 4) as usize;
    if total_len < MIN_TOTAL_LEN {
        return None;
    }
    let record_len = PREFIX_BYTES.checked_add(total_len)?;
    if record_len > MAX_RECORD_BYTES {
        return None;
    }
    Some(record_len)
}

/// Checks whether a header name follows the naming rules: non-empty, at
/// most [`MAX_HEADER_NAME_BYTES`] bytes, and only ASCII letters, digits,
/// `-`, `_`, and `.`, so names survive copying into text formats.
pub fn validate_header_name(name: &str) -> bool {
    if name.is_empty() || name.len() > MAX_HEADER_NAME_BYTES {
        return false;
    }
    name.bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

/// Reads a little-endian `u32` at `at`. The caller guarantees it fits.
fn read_u32(bytes: &[u8], at: usize) -> u32 {
    let mut raw = [0u8; 4];
    raw.copy_from_slice(&bytes[at..at + 4]);
    u32::from_le_bytes(raw)
}

/// A forward-only reader over a record body. Reads check the remaining
/// length and report [`RecordError::InvalidLength`] instead of panicking.
struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Cursor { bytes, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.pos
    }

    fn is_exhausted(&self) -> bool {
        self.pos == self.bytes.len()
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], RecordError> {
        if count > self.remaining() {
            return Err(RecordError::InvalidLength);
        }
        let slice = &self.bytes[self.pos..self.pos + count];
        self.pos += count;
        Ok(slice)
    }

    fn text(&mut self, count: usize) -> Result<String, RecordError> {
        let raw = self.take(count)?;
        match std::str::from_utf8(raw) {
            Ok(text) => Ok(text.to_string()),
            Err(_) => Err(RecordError::InvalidUtf8),
        }
    }

    fn u16(&mut self) -> Result<u16, RecordError> {
        let raw = self.take(2)?;
        Ok(u16::from_le_bytes([raw[0], raw[1]]))
    }

    fn u32(&mut self) -> Result<u32, RecordError> {
        let raw = self.take(4)?;
        Ok(u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]))
    }

    fn i32(&mut self) -> Result<i32, RecordError> {
        Ok(self.u32()? as i32)
    }

    fn u64(&mut self) -> Result<u64, RecordError> {
        let raw = self.take(8)?;
        let mut buf = [0u8; 8];
        buf.copy_from_slice(raw);
        Ok(u64::from_le_bytes(buf))
    }

    fn i64(&mut self) -> Result<i64, RecordError> {
        Ok(self.u64()? as i64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_record() -> MessageRecord {
        let mut record = MessageRecord::with_key(b"order-42".to_vec(), b"payload".to_vec());
        record.offset = 7;
        record.timestamp_ms = 1_700_000_000_000;
        record.set_header("content-type", "text/plain");
        record.set_header("source", "checkout");
        record
    }

    #[test]
    fn new_record_has_zeroed_fields() {
        let record = MessageRecord::new(b"hello".to_vec());
        assert_eq!(record.offset, 0);
        assert_eq!(record.timestamp_ms, 0);
        assert_eq!(record.key, None);
        assert_eq!(record.value, b"hello".to_vec());
        assert!(record.headers.is_empty());
        assert_eq!(record.value_text(), Some("hello"));
        assert_eq!(record.key_text(), None);
        assert!(!record.has_empty_value());

        let built = MessageRecord::with_key(b"order-42".to_vec(), b"payload".to_vec())
            .with_timestamp_ms(999)
            .with_header("source", "checkout");
        assert_eq!(built.timestamp_ms, 999);
        assert_eq!(built.header("source"), Some("checkout"));
        assert_eq!(MessageRecord::decode(&built.encode()).expect("decode"), built);
    }

    #[test]
    fn round_trip_without_key() {
        let mut record = MessageRecord::new(b"hello".to_vec());
        record.offset = 3;
        record.timestamp_ms = 123_456;
        let decoded = MessageRecord::decode(&record.encode()).expect("decode");
        assert_eq!(decoded, record);
        assert_eq!(decoded.key, None);
    }

    #[test]
    fn round_trip_with_key_and_headers() {
        let record = sample_record();
        let decoded = MessageRecord::decode(&record.encode()).expect("decode");
        assert_eq!(decoded, record);
        assert_eq!(decoded.key_text(), Some("order-42"));
        assert_eq!(decoded.header("content-type"), Some("text/plain"));
        assert_eq!(decoded.header("missing"), None);
    }

    #[test]
    fn empty_key_is_distinct_from_no_key() {
        let with_empty = MessageRecord::with_key(Vec::new(), b"hello".to_vec());
        let decoded = MessageRecord::decode(&with_empty.encode()).expect("decode");
        assert_eq!(decoded.key, Some(Vec::new()));
        assert_eq!(decoded.key_text(), Some(""));

        let without = MessageRecord::new(b"hello".to_vec());
        let decoded = MessageRecord::decode(&without.encode()).expect("decode");
        assert_eq!(decoded.key, None);
    }

    #[test]
    fn round_trip_binary_value_with_zero_bytes() {
        let value: Vec<u8> = (0u8..=255).collect();
        let mut record = MessageRecord::with_key(vec![0, 0xFF, 0, 2], value);
        record.offset = u64::MAX - 1;
        record.timestamp_ms = -5;
        let decoded = MessageRecord::decode(&record.encode()).expect("decode");
        assert_eq!(decoded, record);
        assert_eq!(decoded.value_text(), None);
        assert_eq!(decoded.key_text(), None);
    }

    #[test]
    fn round_trip_empty_value() {
        let record = MessageRecord::new(Vec::new());
        assert!(record.has_empty_value());
        let encoded = record.encode();
        assert_eq!(encoded.len(), MIN_RECORD_BYTES);
        let decoded = MessageRecord::decode(&encoded).expect("decode");
        assert_eq!(decoded, record);
        assert_eq!(decoded.value_text(), Some(""));
    }

    #[test]
    fn round_trip_many_headers() {
        let mut record = MessageRecord::new(b"payload".to_vec());
        for index in 0..200 {
            record.set_header(format!("header-{index}"), format!("value-{index}"));
        }
        let decoded = MessageRecord::decode(&record.encode()).expect("decode");
        assert_eq!(decoded, record);
        assert_eq!(decoded.headers.len(), 200);
        assert_eq!(decoded.header("header-199"), Some("value-199"));

        let mut record = MessageRecord::new(b"payload".to_vec());
        record.set_header("note", "");
        let decoded = MessageRecord::decode(&record.encode()).expect("decode");
        assert_eq!(decoded.header("note"), Some(""));
    }

    #[test]
    fn round_trip_large_value() {
        let value = vec![b'x'; 100 * 1024];
        let mut record = MessageRecord::with_key(b"big".to_vec(), value);
        record.offset = 42;
        let encoded = record.encode();
        assert_eq!(encoded.len(), encoded_len(&record));
        let decoded = MessageRecord::decode(&encoded).expect("decode");
        assert_eq!(decoded, record);
    }

    #[test]
    fn flipping_a_payload_byte_breaks_the_checksum() {
        let record = sample_record();
        let mut encoded = record.encode();
        // Flip a byte inside the value, well away from the length fields.
        let at = encoded.len() - 12;
        encoded[at] ^= 0xFF;
        assert_eq!(MessageRecord::decode(&encoded), Err(RecordError::ChecksumMismatch));
    }

    #[test]
    fn flipping_the_checksum_itself_is_detected() {
        let record = sample_record();
        let mut encoded = record.encode();
        let last = encoded.len() - 1;
        encoded[last] ^= 0x01;
        assert_eq!(MessageRecord::decode(&encoded), Err(RecordError::ChecksumMismatch));
    }

    #[test]
    fn bad_magic_is_reported() {
        let record = sample_record();
        let mut encoded = record.encode();
        encoded[0] = b'X';
        assert_eq!(MessageRecord::decode(&encoded), Err(RecordError::BadMagic));
        assert_eq!(peek_total_len(&encoded), None);
    }

    #[test]
    fn truncation_at_several_points() {
        let record = sample_record();
        let encoded = record.encode();
        for cut in [0usize, 3, 4, 7, 8, 16, encoded.len() / 2, encoded.len() - 1] {
            assert_eq!(
                MessageRecord::decode(&encoded[..cut]),
                Err(RecordError::Truncated),
                "cut at {cut} bytes"
            );
        }
    }

    #[test]
    fn trailing_bytes_are_rejected() {
        let record = sample_record();
        let mut encoded = record.encode();
        encoded.push(0);
        assert_eq!(MessageRecord::decode(&encoded), Err(RecordError::InvalidLength));
    }

    #[test]
    fn implausible_total_len_is_rejected() {
        let record = sample_record();
        let mut encoded = record.encode();
        // Claim a body far smaller than the smallest legal record.
        encoded[4..8].copy_from_slice(&4u32.to_le_bytes());
        assert_eq!(MessageRecord::decode(&encoded), Err(RecordError::InvalidLength));
        assert_eq!(peek_total_len(&encoded), None);

        // Claim a body beyond the size limit.
        let mut encoded = record.encode();
        encoded[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(MessageRecord::decode(&encoded), Err(RecordError::InvalidLength));
        assert_eq!(peek_total_len(&encoded), None);
    }

    #[test]
    fn peek_total_len_reads_the_prefix() {
        let record = sample_record();
        let encoded = record.encode();
        assert_eq!(peek_total_len(&encoded), Some(encoded.len()));
        // Only the eight prefix bytes are needed.
        assert_eq!(peek_total_len(&encoded[..8]), Some(encoded.len()));
        // Fewer than eight bytes is never enough.
        assert_eq!(peek_total_len(&encoded[..7]), None);
        assert_eq!(peek_total_len(&[]), None);
        assert_eq!(peek_total_len(b"PLR1"), None);
    }

    #[test]
    fn size_bytes_matches_encoded_length() {
        let records = vec![
            MessageRecord::new(Vec::new()),
            MessageRecord::new(b"hello".to_vec()),
            MessageRecord::with_key(b"order-42".to_vec(), b"payload".to_vec()),
            sample_record(),
            MessageRecord::new(vec![7u8; 5000]),
        ];
        for record in &records {
            assert_eq!(record.size_bytes(), record.encode().len());
            assert_eq!(encoded_len(record), record.encode().len());
        }
    }

    #[test]
    fn set_header_replaces_and_keeps_position() {
        let mut record = MessageRecord::new(b"payload".to_vec());
        record.set_header("color", "red");
        record.set_header("size", "large");
        record.set_header("color", "blue");
        assert_eq!(record.headers.len(), 2);
        assert_eq!(record.headers[0].name, "color");
        assert_eq!(record.header("color"), Some("blue"));
        assert_eq!(record.header("size"), Some("large"));
    }

    #[test]
    fn set_header_collapses_duplicates() {
        let mut record = MessageRecord::new(b"payload".to_vec())
            .with_header("color", "red")
            .with_header("color", "green");
        assert_eq!(record.header("color"), Some("red"));
        record.set_header("color", "blue");
        assert_eq!(record.headers.len(), 1);
        assert_eq!(record.header("color"), Some("blue"));
    }

    #[test]
    fn remove_header_reports_whether_anything_went() {
        let mut record = sample_record();
        assert!(record.remove_header("source"));
        assert_eq!(record.header("source"), None);
        assert!(!record.remove_header("source"));
        assert!(!record.remove_header("never-present"));
        assert_eq!(record.headers.len(), 1);
    }

    #[test]
    fn header_names_are_case_sensitive() {
        let mut record = MessageRecord::new(b"payload".to_vec());
        record.set_header("Color", "red");
        record.set_header("color", "blue");
        assert_eq!(record.headers.len(), 2);
        assert_eq!(record.header("Color"), Some("red"));
        assert_eq!(record.header("color"), Some("blue"));
    }

    #[test]
    fn validate_header_name_accepts_plain_names() {
        for name in ["a", "content-type", "x_trace.id", "Header9", "a.b-c_d"] {
            assert!(validate_header_name(name), "{name} should be valid");
        }
        let longest = "a".repeat(MAX_HEADER_NAME_BYTES);
        assert!(validate_header_name(&longest));
        assert!(Header::new("content-type", "text/plain").has_valid_name());
    }

    #[test]
    fn validate_header_name_rejects_bad_names() {
        for name in ["", "has space", "has/slash", "has:colon", "café", "a,b"] {
            assert!(!validate_header_name(name), "{name} should be invalid");
        }
        let too_long = "a".repeat(MAX_HEADER_NAME_BYTES + 1);
        assert!(!validate_header_name(&too_long));
        assert!(!Header::new("has space", "value").has_valid_name());
    }

    #[test]
    fn too_many_headers_is_reported_on_decode() {
        // Build a record by hand that claims more headers than allowed,
        // with a correct checksum, so only the count can be at fault.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&[0u8; 4]);
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(&0i64.to_le_bytes());
        bytes.extend_from_slice(&(-1i32).to_le_bytes());
        bytes.extend_from_slice(&0u32.to_le_bytes());
        bytes.extend_from_slice(&((MAX_HEADERS + 1) as u16).to_le_bytes());
        let total_len = (bytes.len() - PREFIX_BYTES + 4) as u32;
        bytes[4..8].copy_from_slice(&total_len.to_le_bytes());
        let checksum = crate::crc::crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(MessageRecord::decode(&bytes), Err(RecordError::TooManyHeaders));
    }

    #[test]
    fn invalid_utf8_header_is_reported_on_decode() {
        // Hand-build a record whose one header name is not UTF-8.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&[0u8; 4]);
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(&0i64.to_le_bytes());
        bytes.extend_from_slice(&(-1i32).to_le_bytes());
        bytes.extend_from_slice(&0u32.to_le_bytes());
        bytes.extend_from_slice(&1u16.to_le_bytes());
        bytes.extend_from_slice(&2u16.to_le_bytes());
        bytes.extend_from_slice(&[0xFF, 0xFE]);
        bytes.extend_from_slice(&1u16.to_le_bytes());
        bytes.extend_from_slice(b"v");
        let total_len = (bytes.len() - PREFIX_BYTES + 4) as u32;
        bytes[4..8].copy_from_slice(&total_len.to_le_bytes());
        let checksum = crate::crc::crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(MessageRecord::decode(&bytes), Err(RecordError::InvalidUtf8));
    }

    #[test]
    fn negative_key_len_other_than_minus_one_is_invalid() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&[0u8; 4]);
        bytes.extend_from_slice(&0u64.to_le_bytes());
        bytes.extend_from_slice(&0i64.to_le_bytes());
        bytes.extend_from_slice(&(-2i32).to_le_bytes());
        bytes.extend_from_slice(&0u32.to_le_bytes());
        bytes.extend_from_slice(&0u16.to_le_bytes());
        let total_len = (bytes.len() - PREFIX_BYTES + 4) as u32;
        bytes[4..8].copy_from_slice(&total_len.to_le_bytes());
        let checksum = crate::crc::crc32(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(MessageRecord::decode(&bytes), Err(RecordError::InvalidLength));
    }

    #[test]
    fn error_messages_are_readable() {
        let cases = [
            (RecordError::Truncated, "truncated"),
            (RecordError::BadMagic, "magic"),
            (RecordError::ChecksumMismatch, "checksum"),
            (RecordError::InvalidLength, "length"),
            (RecordError::InvalidUtf8, "UTF-8"),
            (RecordError::TooManyHeaders, "headers"),
        ];
        for (error, needle) in cases {
            let text = error.to_string();
            assert!(text.contains(needle), "{text} should mention {needle}");
            // The error must be usable through the standard error trait.
            let boxed: Box<dyn std::error::Error> = Box::new(error);
            assert_eq!(boxed.to_string(), text);
        }
    }

    #[test]
    #[should_panic(expected = "more than the limit")]
    fn encode_panics_with_too_many_headers() {
        let mut record = MessageRecord::new(b"payload".to_vec());
        for index in 0..=MAX_HEADERS {
            record.headers.push(Header::new(format!("h{index}"), "v"));
        }
        let _ = record.encode();
    }
}
