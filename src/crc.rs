//! Cyclic redundancy checks used to detect accidental corruption.
//!
//! This module provides two 32-bit variants:
//!
//! * CRC-32 as standardized for IEEE 802.3, using the reflected
//!   polynomial `0xEDB8_8320`. This is the variant used by the wire
//!   framing in [`crate::codec`].
//! * CRC-32C (Castagnoli), using the reflected polynomial
//!   `0x82F6_3B78`, for callers that prefer its error-detection
//!   properties for some message lengths.
//!
//! Both variants share the same conventions:
//!
//! * the register starts at `0xFFFF_FFFF`,
//! * input bytes are processed least-significant bit first
//!   (the "reflected" algorithm),
//! * the final register is inverted before it is returned.
//!
//! As a consequence, the checksum of an empty input is `0`, and the
//! checksum of the nine ASCII bytes `123456789` is `0xCBF4_3926` for
//! CRC-32 and `0xE306_9283` for CRC-32C. Those two values are the
//! customary check values published for the respective algorithms and
//! are asserted in the tests at the bottom of this file.
//!
//! # One-shot and incremental use
//!
//! [`crc32`] and [`crc32c`] checksum a complete slice in one call.
//! [`Crc32`] and [`Crc32c`] accept data in pieces, which suits data
//! that arrives in chunks whose boundaries do not match the logical
//! message boundaries. Any chunking yields the one-shot value.
//!
//! A CRC detects accidental damage such as flipped bits and torn
//! writes. It does not resist deliberate modification, since anyone
//! can recompute it over altered data.
//!
//! # Implementation notes
//!
//! The byte-at-a-time table-driven algorithm is used. Each table has
//! 256 entries of 32 bits and is built at compile time by a `const fn`,
//! so there is no run-time initialization cost and no large literal
//! table in the source. The table-driven loop processes one byte per
//! step:
//!
//! ```text
//! index    = (register ^ byte) & 0xFF
//! register = table[index] ^ (register >> 8)
//! ```
//!
//! This is comfortably fast for framing and record checksums, and
//! the simple loop keeps the behavior easy to audit.

/// Reflected form of the IEEE 802.3 polynomial.
const IEEE_POLYNOMIAL: u32 = 0xEDB8_8320;

/// Reflected form of the Castagnoli polynomial.
const CASTAGNOLI_POLYNOMIAL: u32 = 0x82F6_3B78;

/// Initial register value shared by both variants.
const INITIAL_REGISTER: u32 = 0xFFFF_FFFF;

/// Builds the 256-entry lookup table for a reflected polynomial.
/// Entry `i` starts from the byte `i` and applies eight rounds of
/// the shift-and-xor step. Being `const`, both tables below are
/// computed by the compiler and end up as static data.
const fn build_table(polynomial: u32) -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut index = 0usize;
    while index < 256 {
        let mut register = index as u32;
        let mut round = 0;
        while round < 8 {
            if register & 1 != 0 {
                register = (register >> 1) ^ polynomial;
            } else {
                register >>= 1;
            }
            round += 1;
        }
        table[index] = register;
        index += 1;
    }
    table
}

/// Lookup table for CRC-32 (IEEE), built at compile time.
const IEEE_TABLE: [u32; 256] = build_table(IEEE_POLYNOMIAL);

/// Lookup table for CRC-32C (Castagnoli), built at compile time.
const CASTAGNOLI_TABLE: [u32; 256] = build_table(CASTAGNOLI_POLYNOMIAL);

/// Advances a register by one byte: the low byte of the register is
/// combined with the input byte to select a table entry, and the
/// register shifts right by one byte.
#[inline]
fn advance(table: &[u32; 256], register: u32, byte: u8) -> u32 {
    let index = ((register ^ u32::from(byte)) & 0xFF) as usize;
    table[index] ^ (register >> 8)
}

/// Advances a register by a whole slice, byte by byte.
#[inline]
fn advance_slice(table: &[u32; 256], mut register: u32, bytes: &[u8]) -> u32 {
    for &byte in bytes {
        register = advance(table, register, byte);
    }
    register
}

/// Computes the CRC-32 (IEEE) checksum of `bytes` in one call.
///
/// The result for an empty slice is `0`. The result for
/// `b"123456789"` is `0xCBF4_3926`.
///
/// # Example
///
/// ```
/// use postline::crc::crc32;
///
/// assert_eq!(crc32(b""), 0);
/// assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
/// ```
pub fn crc32(bytes: &[u8]) -> u32 {
    !advance_slice(&IEEE_TABLE, INITIAL_REGISTER, bytes)
}

/// Computes the CRC-32C (Castagnoli) checksum of `bytes` in one call.
///
/// The result for an empty slice is `0`. The result for
/// `b"123456789"` is `0xE306_9283`.
///
/// # Example
///
/// ```
/// use postline::crc::crc32c;
///
/// assert_eq!(crc32c(b""), 0);
/// assert_eq!(crc32c(b"123456789"), 0xE306_9283);
/// ```
pub fn crc32c(bytes: &[u8]) -> u32 {
    !advance_slice(&CASTAGNOLI_TABLE, INITIAL_REGISTER, bytes)
}

/// Incremental CRC-32 (IEEE) hasher.
///
/// Feed bytes with [`update`](Crc32::update) in as many pieces as
/// convenient, then read the checksum with
/// [`finalize`](Crc32::finalize). `finalize` takes `&self`, so the
/// hasher can keep accepting bytes afterwards. Use
/// [`reset`](Crc32::reset) to start over for a new message. The
/// hasher also counts the bytes consumed since creation or the last
/// reset, handy when logging frame sizes.
#[derive(Debug, Clone)]
pub struct Crc32 {
    /// Current register, before the final inversion.
    register: u32,
    /// Number of bytes consumed since creation or the last reset.
    processed: u64,
}

impl Crc32 {
    /// Creates a hasher in its initial state. Finalizing it
    /// immediately yields `0`.
    pub fn new() -> Self {
        Crc32 {
            register: INITIAL_REGISTER,
            processed: 0,
        }
    }

    /// Feeds `bytes` into the checksum. Chunk boundaries do not
    /// affect the result, and feeding an empty slice is a no-op.
    pub fn update(&mut self, bytes: &[u8]) {
        self.register = advance_slice(&IEEE_TABLE, self.register, bytes);
        self.processed += bytes.len() as u64;
    }

    /// Feeds a single byte into the checksum. Equivalent to
    /// `update(&[byte])` without building a one-element slice.
    pub fn update_byte(&mut self, byte: u8) {
        self.register = advance(&IEEE_TABLE, self.register, byte);
        self.processed += 1;
    }

    /// Returns the checksum of every byte fed since creation or the
    /// last reset, without disturbing the hasher, so a caller can
    /// snapshot a prefix checksum and then keep going.
    pub fn finalize(&self) -> u32 {
        !self.register
    }

    /// Returns the current checksum and resets the hasher in one
    /// step: the natural operation at a message boundary in a
    /// streaming writer.
    pub fn finalize_and_reset(&mut self) -> u32 {
        let value = self.finalize();
        self.reset();
        value
    }

    /// Discards all fed bytes and returns to the initial state.
    pub fn reset(&mut self) {
        self.register = INITIAL_REGISTER;
        self.processed = 0;
    }

    /// Returns how many bytes have been fed since creation or the
    /// last reset.
    pub fn processed(&self) -> u64 {
        self.processed
    }

    /// Returns `true` when no bytes have been fed since creation or
    /// the last reset.
    pub fn is_empty(&self) -> bool {
        self.processed == 0
    }
}

impl Default for Crc32 {
    fn default() -> Self {
        Crc32::new()
    }
}

/// Incremental CRC-32C (Castagnoli) hasher.
///
/// The interface mirrors [`Crc32`] exactly; only the polynomial
/// differs. See that type for the semantics of each method.
#[derive(Debug, Clone)]
pub struct Crc32c {
    /// Current register, before the final inversion.
    register: u32,
    /// Number of bytes consumed since creation or the last reset.
    processed: u64,
}

impl Crc32c {
    /// Creates a hasher in its initial state. Finalizing it
    /// immediately yields `0`.
    pub fn new() -> Self {
        Crc32c {
            register: INITIAL_REGISTER,
            processed: 0,
        }
    }

    /// Feeds `bytes` into the checksum. Chunk boundaries do not
    /// affect the result, and feeding an empty slice is a no-op.
    pub fn update(&mut self, bytes: &[u8]) {
        self.register = advance_slice(&CASTAGNOLI_TABLE, self.register, bytes);
        self.processed += bytes.len() as u64;
    }

    /// Feeds a single byte into the checksum. Equivalent to
    /// `update(&[byte])`.
    pub fn update_byte(&mut self, byte: u8) {
        self.register = advance(&CASTAGNOLI_TABLE, self.register, byte);
        self.processed += 1;
    }

    /// Returns the checksum of every byte fed since creation or the
    /// last reset, without disturbing the hasher.
    pub fn finalize(&self) -> u32 {
        !self.register
    }

    /// Returns the current checksum and resets the hasher to its
    /// initial state in one step.
    pub fn finalize_and_reset(&mut self) -> u32 {
        let value = self.finalize();
        self.reset();
        value
    }

    /// Discards all fed bytes and returns to the initial state.
    pub fn reset(&mut self) {
        self.register = INITIAL_REGISTER;
        self.processed = 0;
    }

    /// Returns how many bytes have been fed since creation or the
    /// last reset.
    pub fn processed(&self) -> u64 {
        self.processed
    }

    /// Returns `true` when no bytes have been fed since creation or
    /// the last reset.
    pub fn is_empty(&self) -> bool {
        self.processed == 0
    }
}

impl Default for Crc32c {
    fn default() -> Self {
        Crc32c::new()
    }
}

/// Returns the CRC-32 (IEEE) checksum of `bytes` as exactly eight
/// lowercase hexadecimal characters, zero-padded on the left. The
/// fixed width suits log lines and side-by-side comparison.
///
/// # Example
///
/// ```
/// use postline::crc::checksum_hex;
///
/// assert_eq!(checksum_hex(b""), "00000000");
/// assert_eq!(checksum_hex(b"123456789"), "cbf43926");
/// ```
pub fn checksum_hex(bytes: &[u8]) -> String {
    format!("{:08x}", crc32(bytes))
}

/// Returns the CRC-32C (Castagnoli) checksum of `bytes` as exactly
/// eight lowercase hexadecimal characters, zero-padded on the left.
///
/// This is the Castagnoli counterpart of [`checksum_hex`].
pub fn checksum_hex_c(bytes: &[u8]) -> String {
    format!("{:08x}", crc32c(bytes))
}

/// Returns `true` when the CRC-32 (IEEE) checksum of `bytes` equals
/// `expected`: the common receive-side check against a stored or
/// transmitted checksum.
pub fn verify(bytes: &[u8], expected: u32) -> bool {
    crc32(bytes) == expected
}

/// Returns `true` when the CRC-32C (Castagnoli) checksum of `bytes`
/// equals `expected`.
///
/// This is the Castagnoli counterpart of [`verify`].
pub fn verify_c(bytes: &[u8], expected: u32) -> bool {
    crc32c(bytes) == expected
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Deterministic pseudo-random bytes from a small linear
    /// congruential generator; varied and reproducible is enough.
    fn sample_bytes(len: usize, seed: u32) -> Vec<u8> {
        let mut state = seed.wrapping_mul(2_654_435_761).wrapping_add(1);
        let mut out = Vec::with_capacity(len);
        for _ in 0..len {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            out.push((state >> 24) as u8);
        }
        out
    }

    #[test]
    fn crc32_known_vectors() {
        assert_eq!(crc32(b""), 0x0000_0000);
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b"a"), 0xE8B7_BE43);
        assert_eq!(crc32(b"abc"), 0x3524_41C2);
        assert_eq!(
            crc32(b"The quick brown fox jumps over the lazy dog"),
            0x414F_A339
        );
        assert_eq!(crc32(&[0u8; 32]), 0x190A_55AD);
        assert_eq!(crc32(&[0xFFu8; 32]), 0xFF6C_AB0B);
    }

    #[test]
    fn crc32c_known_vectors() {
        assert_eq!(crc32c(b""), 0x0000_0000);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b"a"), 0xC1D0_4330);
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
        assert_eq!(crc32c(&[0xFFu8; 32]), 0x62A8_AB43);
        assert_eq!(crc32c(&(0u8..32).collect::<Vec<_>>()), 0x46DD_794E);
        assert_eq!(
            crc32c(&(0u8..32).rev().collect::<Vec<_>>()),
            0x113F_DB5C
        );
    }

    #[test]
    fn empty_input_is_zero_for_every_entry_point() {
        assert_eq!(crc32(b""), 0);
        assert_eq!(crc32c(b""), 0);
        assert_eq!(Crc32::new().finalize(), 0);
        assert_eq!(Crc32c::new().finalize(), 0);
        assert_eq!(Crc32::default().finalize(), 0);
        assert_eq!(Crc32c::default().finalize(), 0);
        assert!(Crc32::new().is_empty());
        assert!(Crc32c::new().is_empty());
    }

    #[test]
    fn incremental_matches_one_shot_crc32() {
        let data = sample_bytes(4_096, 7);
        let expected = crc32(&data);
        // Every fixed chunk size, including sizes that do not divide
        // the input length, must give the one-shot answer.
        for chunk in [1usize, 2, 3, 5, 16, 63, 64, 255, 256, 1_024, 4_096] {
            let mut hasher = Crc32::new();
            for piece in data.chunks(chunk) {
                hasher.update(piece);
            }
            assert_eq!(hasher.finalize(), expected, "chunk size {chunk}");
            assert_eq!(hasher.processed(), data.len() as u64);
        }
    }

    #[test]
    fn incremental_matches_one_shot_crc32c() {
        let data = sample_bytes(4_096, 11);
        let expected = crc32c(&data);
        for chunk in [1usize, 3, 7, 32, 100, 511, 2_048] {
            let mut hasher = Crc32c::new();
            for piece in data.chunks(chunk) {
                hasher.update(piece);
            }
            assert_eq!(hasher.finalize(), expected, "chunk size {chunk}");
            assert_eq!(hasher.processed(), data.len() as u64);
        }
    }

    #[test]
    fn irregular_chunk_boundaries_do_not_matter() {
        let data = sample_bytes(1_000, 3);
        let mut hasher = Crc32::new();
        let mut offset = 0;
        // A repeating pattern of awkward piece sizes, with empty
        // pieces mixed in, must still match the one-shot result.
        for size in [0usize, 1, 0, 17, 250, 3, 0, 128, 64, 9].iter().cycle() {
            if offset >= data.len() {
                break;
            }
            let end = (offset + size).min(data.len());
            hasher.update(&data[offset..end]);
            offset = end;
        }
        assert_eq!(hasher.finalize(), crc32(&data));
    }

    #[test]
    fn update_byte_matches_update() {
        let data = sample_bytes(300, 5);
        let mut by_byte = Crc32::new();
        for &byte in &data {
            by_byte.update_byte(byte);
        }
        assert_eq!(by_byte.finalize(), crc32(&data));
        assert_eq!(by_byte.processed(), 300);

        let mut by_byte_c = Crc32c::new();
        for &byte in &data {
            by_byte_c.update_byte(byte);
        }
        assert_eq!(by_byte_c.finalize(), crc32c(&data));
    }

    #[test]
    fn finalize_does_not_disturb_state() {
        let mut hasher = Crc32::new();
        hasher.update(b"1234");
        let prefix = hasher.finalize();
        assert_eq!(prefix, crc32(b"1234"));
        // Reading the checksum twice gives the same answer, and the
        // hasher can keep going afterwards.
        assert_eq!(hasher.finalize(), prefix);
        hasher.update(b"56789");
        assert_eq!(hasher.finalize(), 0xCBF4_3926);
    }

    #[test]
    fn reset_returns_to_initial_state() {
        let mut hasher = Crc32::new();
        hasher.update(b"some earlier message");
        assert_ne!(hasher.finalize(), 0);
        hasher.reset();
        assert_eq!(hasher.finalize(), 0);
        assert_eq!(hasher.processed(), 0);
        assert!(hasher.is_empty());
        hasher.update(b"123456789");
        assert_eq!(hasher.finalize(), 0xCBF4_3926);

        let mut hasher_c = Crc32c::new();
        hasher_c.update(b"some earlier message");
        hasher_c.reset();
        assert_eq!(hasher_c.finalize(), 0);
        hasher_c.update(b"123456789");
        assert_eq!(hasher_c.finalize(), 0xE306_9283);
    }

    #[test]
    fn finalize_and_reset_splits_messages() {
        let mut hasher = Crc32::new();
        hasher.update(b"first");
        assert_eq!(hasher.finalize_and_reset(), crc32(b"first"));
        assert!(hasher.is_empty());
        hasher.update(b"second");
        assert_eq!(hasher.finalize_and_reset(), crc32(b"second"));
        assert_eq!(hasher.finalize(), 0);
    }

    #[test]
    fn cloned_hasher_continues_independently() {
        let mut original = Crc32::new();
        original.update(b"shared prefix ");
        let mut fork = original.clone();
        original.update(b"one ending");
        fork.update(b"another ending");
        assert_eq!(original.finalize(), crc32(b"shared prefix one ending"));
        assert_eq!(fork.finalize(), crc32(b"shared prefix another ending"));
    }

    #[test]
    fn single_bit_flips_change_the_checksum() {
        let data = sample_bytes(128, 13);
        let original = crc32(&data);
        // CRC-32 detects every single-bit error, so flipping any one
        // bit anywhere must change the result.
        for position in 0..data.len() {
            for bit in 0..8 {
                let mut damaged = data.clone();
                damaged[position] ^= 1 << bit;
                assert_ne!(crc32(&damaged), original);
            }
        }
    }

    #[test]
    fn appended_bytes_change_the_checksum() {
        let base = crc32(b"payload");
        assert_ne!(crc32(b"payload\x00"), base);
        assert_ne!(crc32(b"payloads"), base);
        assert_ne!(crc32(b"payloa"), base);
        assert_ne!(crc32c(b"payload\x00"), crc32c(b"payload"));
    }

    #[test]
    fn the_two_variants_disagree_on_typical_input() {
        // Guard against accidentally wiring both entry points to the
        // same table.
        for sample in [&b"123456789"[..], b"hello", b"\x00\x01\x02\x03"] {
            assert_ne!(crc32(sample), crc32c(sample));
        }
    }

    #[test]
    fn checksum_hex_format() {
        assert_eq!(checksum_hex(b""), "00000000");
        assert_eq!(checksum_hex(b"123456789"), "cbf43926");
        assert_eq!(checksum_hex_c(b"123456789"), "e3069283");
        // Always eight lowercase hex characters, whatever the input.
        for len in [0usize, 1, 2, 17, 100, 999] {
            let rendered = checksum_hex(&sample_bytes(len, len as u32 + 1));
            assert_eq!(rendered.len(), 8);
            assert!(rendered
                .chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c)));
        }
    }

    #[test]
    fn checksum_hex_agrees_with_numeric_value() {
        let data = sample_bytes(257, 21);
        let parsed = u32::from_str_radix(&checksum_hex(&data), 16).unwrap();
        assert_eq!(parsed, crc32(&data));
        let parsed_c = u32::from_str_radix(&checksum_hex_c(&data), 16).unwrap();
        assert_eq!(parsed_c, crc32c(&data));
    }

    #[test]
    fn verify_accepts_matching_and_rejects_others() {
        let data = b"frame body goes here";
        assert!(verify(data, crc32(data)));
        assert!(verify(b"", 0));
        assert!(verify(b"123456789", 0xCBF4_3926));
        assert!(!verify(data, crc32(data) ^ 1));
        assert!(!verify(data, 0));
        assert!(!verify(b"123456788", 0xCBF4_3926));

        assert!(verify_c(data, crc32c(data)));
        assert!(verify_c(b"123456789", 0xE306_9283));
        // A checksum from the other variant must not verify.
        assert!(!verify_c(b"123456789", 0xCBF4_3926));
        assert!(!verify(b"123456789", 0xE306_9283));
    }

    #[test]
    fn large_input_incremental_matches_one_shot() {
        let data = sample_bytes(1_000_000, 42);
        let mut hasher = Crc32::new();
        for piece in data.chunks(8_192) {
            hasher.update(piece);
        }
        assert_eq!(hasher.finalize(), crc32(&data));
        assert_eq!(hasher.processed(), 1_000_000);
    }
}
