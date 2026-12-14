//! One append-only file holding a run of consecutive records.
//!
//! A stream is stored as a sequence of segment files in one directory.
//! Each segment covers a contiguous range of offsets and is named after
//! the first offset it may hold, zero-padded to twenty digits so that
//! alphabetical sorting of file names matches numerical sorting of
//! offsets: the segment starting at 128 is `00000000000000000128.log`.
//!
//! Beside every `.log` file sits a `.index` sidecar with the same base
//! name. The index is sparse, mapping a few record offsets to byte
//! positions in the log, one entry every [`INDEX_INTERVAL_RECORDS`]
//! records or [`INDEX_INTERVAL_BYTES`] bytes, whichever comes first.
//! Each entry is sixteen bytes: an offset and a position, both
//! little-endian `u64`. A lookup seeks to the nearest indexed offset at
//! or before the target and scans forward from there.
//!
//! The index is a hint, never the source of truth. Opening a segment
//! rescans the log, validating every record in order, rebuilds the
//! in-memory index, and rewrites the sidecar, so a stale or damaged
//! sidecar can do no harm. The scan stops at the first record that is
//! incomplete, fails its checksum, or carries an unexpected offset, and
//! truncates the file there: a torn tail from an interrupted append is
//! discarded, and the next append reuses its offset.
//!
//! A segment has a soft size limit, `max_bytes`. [`Segment::is_full`]
//! reports when it is reached and the caller rolls over to a fresh
//! segment at [`Segment::next_offset`]. Appending to a full segment is
//! not an error, and an empty segment is never full, so one record
//! larger than the limit still fits.

use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::record::{MessageRecord, MAX_HEADERS, MAX_RECORD_BYTES};

/// Records between index entries, when records are small.
pub const INDEX_INTERVAL_RECORDS: u64 = 64;

/// Bytes between index entries, when records are large.
pub const INDEX_INTERVAL_BYTES: u64 = 4 * 1024;

/// Bytes one index entry occupies in the sidecar file.
#[cfg(test)]
const INDEX_ENTRY_BYTES: u64 = 16;

/// Digits in a segment file name, before the extension.
const NAME_DIGITS: usize = 20;

/// Log file name for a base offset, e.g. `00000000000000000128.log`.
pub fn segment_file_name(base_offset: u64) -> String {
    format!("{base_offset:020}.log")
}

/// Index sidecar file name for a base offset.
pub fn index_file_name(base_offset: u64) -> String {
    format!("{base_offset:020}.index")
}

/// Parses a segment log file name back into its base offset. Strict:
/// exactly twenty digits plus `.log`, so unrelated files never match.
pub fn parse_segment_file_name(name: &str) -> Option<u64> {
    parse_numbered_file_name(name, ".log")
}

/// Parses an index sidecar file name back into its base offset.
pub fn parse_index_file_name(name: &str) -> Option<u64> {
    parse_numbered_file_name(name, ".index")
}

/// Shared strict parser behind the two file name parsers.
fn parse_numbered_file_name(name: &str, extension: &str) -> Option<u64> {
    let digits = name.strip_suffix(extension)?;
    if digits.len() != NAME_DIGITS {
        return None;
    }
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse::<u64>().ok()
}

/// Lists sorted base offsets of every segment in a directory. Other
/// files are ignored, and a missing directory yields an empty list.
pub fn list_segment_bases(dir: &Path) -> io::Result<Vec<u64>> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut bases = Vec::new();
    for entry in entries {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        if let Some(base) = parse_segment_file_name(name) {
            bases.push(base);
        }
    }
    bases.sort_unstable();
    bases.dedup();
    Ok(bases)
}

/// Deletes the log and index files of one segment. Missing files are
/// ignored; both are attempted and the first real error is returned.
pub fn delete_segment_files(dir: &Path, base_offset: u64) -> io::Result<()> {
    let mut first_error: Option<io::Error> = None;
    for name in [segment_file_name(base_offset), index_file_name(base_offset)] {
        match std::fs::remove_file(dir.join(name)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// An open segment: one log file plus its sparse index. Only the index
/// and counters live in memory; payloads are decoded on demand.
pub struct Segment {
    dir: PathBuf,
    base_offset: u64,
    max_bytes: u64,
    path: PathBuf,
    index_path: PathBuf,
    file: File,
    next_offset: u64,
    record_count: u64,
    size_bytes: u64,
    index: Vec<(u64, u64)>,
    last_indexed_ordinal: u64,
    oldest_timestamp_ms: Option<i64>,
    newest_timestamp_ms: Option<i64>,
}

impl Segment {
    /// Opens the segment starting at `base_offset` inside `dir`,
    /// creating the directory and log file when missing. An existing
    /// file is scanned and validated record by record; the file is
    /// truncated at the first bad record, discarding a torn tail, and
    /// the index is rebuilt and written to the sidecar. `max_bytes` is
    /// the soft limit behind [`Segment::is_full`].
    pub fn open(dir: &Path, base_offset: u64, max_bytes: u64) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join(segment_file_name(base_offset));
        let index_path = dir.join(index_file_name(base_offset));
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;

        let scan = scan_log(&mut file, base_offset)?;
        let file_len = file.metadata()?.len();
        if file_len > scan.valid_len {
            // Drop the torn or corrupt tail the scan stopped at.
            file.set_len(scan.valid_len)?;
        }
        file.seek(SeekFrom::Start(scan.valid_len))?;

        let segment = Segment {
            dir: dir.to_path_buf(),
            base_offset,
            max_bytes,
            path,
            index_path,
            file,
            next_offset: scan.next_offset,
            record_count: scan.record_count,
            size_bytes: scan.valid_len,
            index: scan.index,
            last_indexed_ordinal: scan.last_indexed_ordinal,
            oldest_timestamp_ms: scan.oldest_timestamp_ms,
            newest_timestamp_ms: scan.newest_timestamp_ms,
        };
        segment.write_index_file()?;
        Ok(segment)
    }

    /// First offset this segment may hold.
    pub fn base_offset(&self) -> u64 {
        self.base_offset
    }

    /// Offset the next appended record must carry.
    ///
    /// For an empty segment this is the base offset; otherwise it is one
    /// past the last stored record.
    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    /// Number of records currently stored.
    pub fn record_count(&self) -> u64 {
        self.record_count
    }

    /// Current length of the log file in bytes.
    pub fn size_bytes(&self) -> u64 {
        self.size_bytes
    }

    /// Soft size limit this segment was opened with.
    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    /// Returns true when no records are stored yet.
    pub fn is_empty(&self) -> bool {
        self.record_count == 0
    }

    /// True when the size limit is reached. An empty segment is never
    /// full, even with a limit of zero, so one record always fits.
    pub fn is_full(&self) -> bool {
        !self.is_empty() && self.size_bytes >= self.max_bytes
    }

    /// Path of the log file backing this segment.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Path of the index sidecar beside the log file.
    pub fn index_path(&self) -> &Path {
        &self.index_path
    }

    /// Directory holding this segment's files.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Sparse index entries as `(offset, file position)` pairs.
    pub fn index_entries(&self) -> &[(u64, u64)] {
        &self.index
    }

    /// Number of entries in the sparse index.
    pub fn index_len(&self) -> usize {
        self.index.len()
    }

    /// Smallest timestamp among stored records, or `None` when empty.
    /// Tracked as a minimum, so out-of-order appends stay sensible.
    pub fn oldest_timestamp_ms(&self) -> Option<i64> {
        self.oldest_timestamp_ms
    }

    /// Largest timestamp among stored records, or `None` when empty.
    pub fn newest_timestamp_ms(&self) -> Option<i64> {
        self.newest_timestamp_ms
    }

    /// Appends one record, returning its byte position in the log file.
    /// The offset must equal [`Segment::next_offset`], and records past
    /// the format limits (header count or size, encoded size beyond
    /// [`MAX_RECORD_BYTES`]) are rejected with `InvalidInput` and
    /// nothing written, rather than panicking in the encoder. Bytes
    /// reach the operating system before returning but are only
    /// guaranteed durable after [`Segment::sync`].
    pub fn append(&mut self, record: &MessageRecord) -> io::Result<u64> {
        // The first record must sit exactly at the base offset. Later
        // records must move forward, but gaps are allowed: compaction
        // rewrites a log keeping original offsets, which leaves holes
        // where superseded records were dropped.
        let offset_ok = if self.record_count == 0 {
            record.offset == self.next_offset
        } else {
            record.offset >= self.next_offset
        };
        if !offset_ok {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "record offset {} is not acceptable at next offset {}",
                    record.offset, self.next_offset
                ),
            ));
        }
        validate_encodable(record)?;
        let encoded = record.encode();
        if encoded.len() > MAX_RECORD_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("encoded record of {} bytes exceeds limit {}", encoded.len(), MAX_RECORD_BYTES),
            ));
        }

        let position = self.size_bytes;
        self.file.seek(SeekFrom::Start(position))?;
        if let Err(error) = self.file.write_all(&encoded) {
            // Best effort: roll the file back so a partial write does not
            // linger past the point the counters describe. The next open
            // would truncate it anyway.
            let _ = self.file.set_len(position);
            return Err(error);
        }

        let ordinal = self.record_count;
        if self.index_due(ordinal, position) {
            self.index.push((record.offset, position));
            self.last_indexed_ordinal = ordinal;
        }
        self.record_count += 1;
        self.next_offset = record.offset + 1;
        self.size_bytes += encoded.len() as u64;
        self.observe_timestamp(record.timestamp_ms);
        Ok(position)
    }

    /// Reads up to `max_records` records from the first stored offset
    /// at or after `offset`, in order. An offset before the segment
    /// starts at the first record; beyond the last, the list is empty.
    /// The index positions the read, so cost stays flat as segments grow.
    pub fn read_from(&self, offset: u64, max_records: usize) -> io::Result<Vec<MessageRecord>> {
        if max_records == 0 || offset >= self.next_offset {
            return Ok(Vec::new());
        }
        let start_position = self.indexed_position_for(offset);
        // A fresh handle keeps its own file position, independent of the
        // append handle and of any other read in progress.
        let file = File::open(&self.path)?;
        let mut reader = BufReader::with_capacity(64 * 1024, file);
        reader.seek(SeekFrom::Start(start_position))?;

        let mut records = Vec::new();
        let mut position = start_position;
        while records.len() < max_records {
            match read_next_record(&mut reader)? {
                ReadOutcome::End => break,
                ReadOutcome::Corrupt => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("corrupt record at byte {} in {}", position, self.path.display()),
                    ));
                }
                ReadOutcome::Record(record, byte_len) => {
                    position += byte_len as u64;
                    if record.offset >= offset {
                        records.push(record);
                    }
                }
            }
        }
        Ok(records)
    }

    /// Reads the record at `offset`, or `None` outside this segment.
    pub fn read_one(&self, offset: u64) -> io::Result<Option<MessageRecord>> {
        if offset < self.base_offset || offset >= self.next_offset {
            return Ok(None);
        }
        let mut records = self.read_from(offset, 1)?;
        match records.pop() {
            Some(record) if record.offset == offset => Ok(Some(record)),
            _ => Ok(None),
        }
    }

    /// Flushes appended records to durable storage: syncs the log and
    /// rewrites and syncs the index sidecar. Records appended so far
    /// then survive a crash.
    pub fn sync(&mut self) -> io::Result<()> {
        self.file.sync_data()?;
        self.write_index_file()
    }

    /// Whether a record deserves an index entry: always the first, then
    /// once either interval has elapsed since the previous entry.
    fn index_due(&self, ordinal: u64, position: u64) -> bool {
        let Some(&(_, last_position)) = self.index.last() else {
            return true;
        };
        ordinal - self.last_indexed_ordinal >= INDEX_INTERVAL_RECORDS
            || position - last_position >= INDEX_INTERVAL_BYTES
    }

    /// Where a read for `offset` starts scanning: the last index entry
    /// at or before it, or the start of the file.
    fn indexed_position_for(&self, offset: u64) -> u64 {
        let target = offset.max(self.base_offset);
        let past = self
            .index
            .partition_point(|&(entry_offset, _)| entry_offset <= target);
        if past == 0 {
            0
        } else {
            self.index[past - 1].1
        }
    }

    /// Widens the tracked timestamp bounds to include one more value.
    fn observe_timestamp(&mut self, timestamp_ms: i64) {
        self.oldest_timestamp_ms = Some(match self.oldest_timestamp_ms {
            Some(current) => current.min(timestamp_ms),
            None => timestamp_ms,
        });
        self.newest_timestamp_ms = Some(match self.newest_timestamp_ms {
            Some(current) => current.max(timestamp_ms),
            None => timestamp_ms,
        });
    }

    /// Writes the in-memory index to the sidecar and syncs it. The file
    /// is small (one entry per interval) and rewritten whole; a crash
    /// mid-write is harmless since open rebuilds it from the log.
    fn write_index_file(&self) -> io::Result<()> {
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&self.index_path)?;
        let mut writer = BufWriter::new(file);
        for &(offset, position) in &self.index {
            writer.write_all(&offset.to_le_bytes())?;
            writer.write_all(&position.to_le_bytes())?;
        }
        writer.flush()?;
        writer.get_ref().sync_data()?;
        Ok(())
    }
}

impl std::fmt::Debug for Segment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Segment")
            .field("base_offset", &self.base_offset)
            .field("next_offset", &self.next_offset)
            .field("record_count", &self.record_count)
            .field("size_bytes", &self.size_bytes)
            .field("max_bytes", &self.max_bytes)
            .field("path", &self.path)
            .finish()
    }
}

/// Rejects records the encoder would panic on, as `InvalidInput` errors.
fn validate_encodable(record: &MessageRecord) -> io::Result<()> {
    if record.headers.len() > MAX_HEADERS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("record has {} headers, over the limit of {}", record.headers.len(), MAX_HEADERS),
        ));
    }
    for header in &record.headers {
        if header.name.len() > u16::MAX as usize || header.value.len() > u16::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "header name or value is too long to encode",
            ));
        }
    }
    Ok(())
}

/// What a recovery scan learned about a log file.
struct ScanOutcome {
    valid_len: u64,
    record_count: u64,
    next_offset: u64,
    index: Vec<(u64, u64)>,
    last_indexed_ordinal: u64,
    oldest_timestamp_ms: Option<i64>,
    newest_timestamp_ms: Option<i64>,
}

/// Scans a log from the start, validating records in order, and stops
/// at the first incomplete, undecodable, or misnumbered record. The
/// rest is a torn tail for the caller to truncate.
fn scan_log(file: &mut File, base_offset: u64) -> io::Result<ScanOutcome> {
    file.seek(SeekFrom::Start(0))?;
    // The cloned handle shares the file position, which is fine here:
    // nothing else touches the file while the scan runs, and the caller
    // seeks explicitly afterwards.
    let cloned = file.try_clone()?;
    let mut reader = BufReader::with_capacity(64 * 1024, cloned);

    let mut outcome = ScanOutcome {
        valid_len: 0,
        record_count: 0,
        next_offset: base_offset,
        index: Vec::new(),
        last_indexed_ordinal: 0,
        oldest_timestamp_ms: None,
        newest_timestamp_ms: None,
    };

    loop {
        let position = outcome.valid_len;
        let record = match read_next_record(&mut reader)? {
            ReadOutcome::End => break,
            ReadOutcome::Corrupt => break,
            ReadOutcome::Record(record, byte_len) => {
                // First record must match the base offset; later
                // records may skip offsets (compaction gaps) but must
                // never go backwards or repeat.
                let offset_ok = if outcome.record_count == 0 {
                    record.offset == outcome.next_offset
                } else {
                    record.offset >= outcome.next_offset
                };
                if !offset_ok {
                    break;
                }
                outcome.valid_len += byte_len as u64;
                record
            }
        };

        let ordinal = outcome.record_count;
        let due = match outcome.index.last() {
            None => true,
            Some(&(_, last_position)) => {
                ordinal - outcome.last_indexed_ordinal >= INDEX_INTERVAL_RECORDS
                    || position - last_position >= INDEX_INTERVAL_BYTES
            }
        };
        if due {
            outcome.index.push((record.offset, position));
            outcome.last_indexed_ordinal = ordinal;
        }
        outcome.oldest_timestamp_ms = Some(match outcome.oldest_timestamp_ms {
            Some(current) => current.min(record.timestamp_ms),
            None => record.timestamp_ms,
        });
        outcome.newest_timestamp_ms = Some(match outcome.newest_timestamp_ms {
            Some(current) => current.max(record.timestamp_ms),
            None => record.timestamp_ms,
        });
        outcome.record_count += 1;
        outcome.next_offset = record.offset + 1;
    }
    Ok(outcome)
}

/// Result of trying to read one record from a stream.
enum ReadOutcome {
    Record(MessageRecord, usize),
    End,
    Corrupt,
}

/// Reads one encoded record from `reader`. Only the eight prefix bytes
/// are read first, so a corrupt length never triggers a huge
/// allocation. Bad content is [`ReadOutcome::Corrupt`]; genuine I/O
/// errors are returned.
fn read_next_record<R: Read>(reader: &mut R) -> io::Result<ReadOutcome> {
    let mut prefix = [0u8; 8];
    // Read the first byte on its own so a clean end of stream can be
    // told apart from a record torn after only a few bytes.
    loop {
        match reader.read(&mut prefix[..1]) {
            Ok(0) => return Ok(ReadOutcome::End),
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    match reader.read_exact(&mut prefix[1..]) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            return Ok(ReadOutcome::Corrupt);
        }
        Err(error) => return Err(error),
    }

    let Some(total_len) = crate::record::peek_total_len(&prefix) else {
        return Ok(ReadOutcome::Corrupt);
    };
    let mut bytes = Vec::with_capacity(total_len);
    bytes.extend_from_slice(&prefix);
    bytes.resize(total_len, 0);
    match reader.read_exact(&mut bytes[prefix.len()..]) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            return Ok(ReadOutcome::Corrupt);
        }
        Err(error) => return Err(error),
    }

    match MessageRecord::decode(&bytes) {
        Ok(record) => Ok(ReadOutcome::Record(record, total_len)),
        Err(_) => Ok(ReadOutcome::Corrupt),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::Header;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static COUNTER: AtomicUsize = AtomicUsize::new(0);

    /// A unique temporary directory that removes itself when dropped.
    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(test_name: &str) -> Self {
            let unique = COUNTER.fetch_add(1, Ordering::SeqCst);
            let path = std::env::temp_dir().join(format!(
                "postline-segment-test-{}-{}-{}",
                std::process::id(),
                test_name,
                unique
            ));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).expect("create temp dir");
            TempDir { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn make_record(offset: u64, value: &str) -> MessageRecord {
        let key = format!("key-{offset}").into_bytes();
        let mut record = MessageRecord::with_key(key, value.as_bytes().to_vec());
        record.offset = offset;
        record.timestamp_ms = 1_000 + offset as i64;
        record
    }

    fn append_many(segment: &mut Segment, count: u64) {
        let start = segment.next_offset();
        for offset in start..start + count {
            let record = make_record(offset, &format!("payload-{offset}"));
            segment.append(&record).expect("append");
        }
    }

    #[test]
    fn open_creates_an_empty_segment() {
        let dir = TempDir::new("open-empty");
        let segment = Segment::open(dir.path(), 0, 1024).expect("open");
        assert_eq!(segment.base_offset(), 0);
        assert_eq!(segment.next_offset(), 0);
        assert_eq!(segment.record_count(), 0);
        assert_eq!(segment.size_bytes(), 0);
        assert!(segment.is_empty());
        assert!(!segment.is_full());
        assert_eq!(segment.oldest_timestamp_ms(), None);
        assert_eq!(segment.newest_timestamp_ms(), None);
        assert!(segment.path().exists());
        assert!(segment.index_path().exists());
        let name = segment.path().file_name().unwrap().to_str().unwrap();
        assert_eq!(name, "00000000000000000000.log");

        // Missing parent directories are created too.
        let nested = dir.path().join("a").join("b");
        let mut segment = Segment::open(&nested, 5, 1024).expect("open nested");
        assert_eq!(segment.next_offset(), 5);
        segment.append(&make_record(5, "hello")).expect("append");
        assert_eq!(segment.record_count(), 1);
    }

    #[test]
    fn append_and_read_round_trip() {
        let dir = TempDir::new("round-trip");
        let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
        let mut positions = Vec::new();
        for offset in 0..5 {
            let record = make_record(offset, &format!("payload-{offset}"));
            let position = segment.append(&record).expect("append");
            positions.push(position);
        }
        assert_eq!(positions[0], 0);
        assert!(positions.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(segment.record_count(), 5);
        assert_eq!(segment.next_offset(), 5);
        assert!(!segment.is_empty());

        let records = segment.read_from(0, 100).expect("read");
        assert_eq!(records.len(), 5);
        for (index, record) in records.iter().enumerate() {
            assert_eq!(record.offset, index as u64);
            assert_eq!(record.value_text(), Some(format!("payload-{index}").as_str()));
            assert_eq!(record.key_text(), Some(format!("key-{index}").as_str()));
        }
    }

    #[test]
    fn records_keep_headers_and_binary_values() {
        let dir = TempDir::new("headers-binary");
        let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
        let mut record = MessageRecord::new(vec![0, 1, 2, 0, 255]);
        record.offset = 0;
        record.set_header("content-type", "application/octet-stream");
        segment.append(&record).expect("append");
        let read = segment.read_one(0).expect("read").expect("present");
        assert_eq!(read, record);
    }

    #[test]
    fn reopening_preserves_records() {
        let dir = TempDir::new("reopen");
        {
            let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
            append_many(&mut segment, 10);
            segment.sync().expect("sync");
        }
        let segment = Segment::open(dir.path(), 0, 1 << 20).expect("reopen");
        assert_eq!(segment.record_count(), 10);
        assert_eq!(segment.next_offset(), 10);
        let records = segment.read_from(0, 100).expect("read");
        assert_eq!(records.len(), 10);
        assert_eq!(records[9].value_text(), Some("payload-9"));
        assert_eq!(segment.oldest_timestamp_ms(), Some(1_000));
        assert_eq!(segment.newest_timestamp_ms(), Some(1_009));
        drop(segment);

        // Even without a sync, appended bytes reached the operating
        // system, so a fresh open on this machine still sees them.
        {
            let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
            segment.append(&make_record(10, "payload-10")).expect("append");
        }
        let segment = Segment::open(dir.path(), 0, 1 << 20).expect("reopen");
        assert_eq!(segment.record_count(), 11);
    }

    #[test]
    fn recovery_truncates_garbage_tail_bytes() {
        let dir = TempDir::new("garbage-tail");
        let good_size;
        {
            let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
            append_many(&mut segment, 4);
            segment.sync().expect("sync");
            good_size = segment.size_bytes();
        }
        // Simulate junk landing after the last good record.
        let log_path = dir.path().join(segment_file_name(0));
        let mut file = OpenOptions::new().append(true).open(&log_path).expect("open log");
        file.write_all(b"this is not a record at all").expect("write junk");
        drop(file);

        let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("reopen");
        assert_eq!(segment.record_count(), 4);
        assert_eq!(segment.next_offset(), 4);
        assert_eq!(segment.size_bytes(), good_size);
        assert_eq!(std::fs::metadata(&log_path).expect("metadata").len(), good_size);
        // The segment accepts new records at the recovered offset.
        segment.append(&make_record(4, "payload-4")).expect("append");
        let records = segment.read_from(0, 100).expect("read");
        assert_eq!(records.len(), 5);
        assert_eq!(records[4].value_text(), Some("payload-4"));
    }

    #[test]
    fn recovery_truncates_a_half_written_record() {
        let dir = TempDir::new("half-written");
        let good_size;
        {
            let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
            append_many(&mut segment, 3);
            segment.sync().expect("sync");
            good_size = segment.size_bytes();
        }
        // Append only the first half of what the next record would be.
        let torn = make_record(3, "payload-3").encode();
        let log_path = dir.path().join(segment_file_name(0));
        let mut file = OpenOptions::new().append(true).open(&log_path).expect("open log");
        file.write_all(&torn[..torn.len() / 2]).expect("write torn");
        drop(file);

        let segment = Segment::open(dir.path(), 0, 1 << 20).expect("reopen");
        assert_eq!(segment.record_count(), 3);
        assert_eq!(segment.next_offset(), 3);
        assert_eq!(segment.size_bytes(), good_size);
    }

    #[test]
    fn recovery_truncates_from_a_corrupt_record_onward() {
        let dir = TempDir::new("corrupt-middle");
        let second_position;
        {
            let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
            segment.append(&make_record(0, "payload-0")).expect("append");
            second_position = segment.append(&make_record(1, "payload-1")).expect("append");
            segment.append(&make_record(2, "payload-2")).expect("append");
            segment.sync().expect("sync");
        }
        // Flip a payload byte inside the second record.
        let log_path = dir.path().join(segment_file_name(0));
        let mut bytes = std::fs::read(&log_path).expect("read log");
        let at = second_position as usize + 30;
        bytes[at] ^= 0xFF;
        std::fs::write(&log_path, &bytes).expect("write log");

        let segment = Segment::open(dir.path(), 0, 1 << 20).expect("reopen");
        assert_eq!(segment.record_count(), 1);
        assert_eq!(segment.next_offset(), 1);
        assert_eq!(segment.size_bytes(), second_position);
        assert_eq!(segment.read_one(0).expect("read").unwrap().offset, 0);
        assert_eq!(segment.read_one(1).expect("read"), None);
    }

    #[test]
    fn recovery_rejects_records_with_unexpected_offsets() {
        let dir = TempDir::new("unexpected-offset");
        // Hand-write a log whose first record claims offset 9 while the
        // segment base is 0.
        let log_path = dir.path().join(segment_file_name(0));
        std::fs::write(&log_path, make_record(9, "payload-9").encode()).expect("write log");
        let segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
        assert!(segment.is_empty());
        assert_eq!(segment.next_offset(), 0);
        assert_eq!(segment.size_bytes(), 0);
    }

    #[test]
    fn append_rejects_the_wrong_offset() {
        let dir = TempDir::new("wrong-offset");
        let mut segment = Segment::open(dir.path(), 10, 1 << 20).expect("open");
        let error = segment.append(&make_record(0, "hello")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        let error = segment.append(&make_record(11, "hello")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(segment.is_empty());

        segment.append(&make_record(10, "hello")).expect("append");
        // Replaying the same offset is also rejected.
        let error = segment.append(&make_record(10, "hello")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(segment.record_count(), 1);
    }

    #[test]
    fn append_rejects_unencodable_records() {
        let dir = TempDir::new("unencodable");
        let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
        let mut record = make_record(0, "hello");
        for index in 0..=MAX_HEADERS {
            record.headers.push(Header::new(format!("h{index}"), "v"));
        }
        let error = segment.append(&record).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(segment.is_empty());
        assert_eq!(segment.size_bytes(), 0);
    }

    #[test]
    fn read_from_the_middle() {
        let dir = TempDir::new("read-middle");
        let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
        append_many(&mut segment, 20);

        let records = segment.read_from(15, 100).expect("read");
        assert_eq!(records.len(), 5);
        assert_eq!(records[0].offset, 15);
        assert_eq!(records[4].offset, 19);

        let limited = segment.read_from(15, 2).expect("read");
        assert_eq!(limited.len(), 2);
        assert_eq!(limited[1].offset, 16);

        assert!(segment.read_from(20, 10).expect("read").is_empty());
        assert!(segment.read_from(1_000, 10).expect("read").is_empty());
        assert!(segment.read_from(0, 0).expect("read").is_empty());
    }

    #[test]
    fn read_one_finds_and_misses() {
        let dir = TempDir::new("read-one");
        let mut segment = Segment::open(dir.path(), 100, 1 << 20).expect("open");
        append_many(&mut segment, 5);
        assert_eq!(segment.read_one(99).expect("read"), None);
        assert_eq!(
            segment.read_one(100).expect("read").unwrap().value_text(),
            Some("payload-100")
        );
        assert_eq!(segment.read_one(104).expect("read").unwrap().offset, 104);
        assert_eq!(segment.read_one(105).expect("read"), None);
        // Reading from before the base starts at the first record.
        let records = segment.read_from(0, 3).expect("read");
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].offset, 100);
    }

    #[test]
    fn index_covers_many_records() {
        let dir = TempDir::new("index-many");
        let mut segment = Segment::open(dir.path(), 0, 1 << 30).expect("open");
        append_many(&mut segment, 250);

        let entries = segment.index_entries();
        assert!(entries.len() >= 4, "expected several entries, got {entries:?}");
        assert_eq!(entries[0], (0, 0));
        // Entries are sorted and positions strictly increase.
        assert!(entries.windows(2).all(|pair| pair[0].0 < pair[1].0));
        assert!(entries.windows(2).all(|pair| pair[0].1 < pair[1].1));
        // With small records the record interval drives indexing, so the
        // indexed offsets land on multiples of the interval.
        for &(offset, _) in entries {
            assert_eq!(offset % INDEX_INTERVAL_RECORDS, 0);
        }

        // Reads near the end, which rely on the index to skip ahead.
        let records = segment.read_from(249, 10).expect("read");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].value_text(), Some("payload-249"));
        let records = segment.read_from(128, 3).expect("read");
        assert_eq!(records[0].offset, 128);
        assert_eq!(records[2].offset, 130);
        assert_eq!(
            segment.read_one(200).expect("read").unwrap().value_text(),
            Some("payload-200")
        );
    }

    #[test]
    fn index_also_follows_the_byte_interval() {
        let dir = TempDir::new("index-bytes");
        let mut segment = Segment::open(dir.path(), 0, 1 << 30).expect("open");
        // Each value is about 2 KB, so the 4 KB byte interval should add
        // entries far more often than every 64 records.
        for offset in 0..20u64 {
            let mut record = MessageRecord::new(vec![b'x'; 2048]);
            record.offset = offset;
            segment.append(&record).expect("append");
        }
        assert!(
            segment.index_len() >= 5,
            "byte interval should index often, got {} entries",
            segment.index_len()
        );
        let records = segment.read_from(19, 5).expect("read");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].value.len(), 2048);
    }

    #[test]
    fn index_sidecar_is_written_on_sync() {
        let dir = TempDir::new("index-sidecar");
        let mut segment = Segment::open(dir.path(), 0, 1 << 30).expect("open");
        append_many(&mut segment, 130);
        segment.sync().expect("sync");

        let sidecar = std::fs::read(segment.index_path()).expect("read sidecar");
        assert_eq!(sidecar.len() as u64, segment.index_len() as u64 * INDEX_ENTRY_BYTES);
        // The first entry is offset 0 at position 0; the second entry is
        // the record at the record interval.
        let first_offset = u64::from_le_bytes(sidecar[0..8].try_into().unwrap());
        let first_position = u64::from_le_bytes(sidecar[8..16].try_into().unwrap());
        assert_eq!((first_offset, first_position), (0, 0));
        let second_offset = u64::from_le_bytes(sidecar[16..24].try_into().unwrap());
        assert_eq!(second_offset, INDEX_INTERVAL_RECORDS);
    }

    #[test]
    fn a_damaged_sidecar_does_not_matter() {
        let dir = TempDir::new("damaged-sidecar");
        {
            let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
            append_many(&mut segment, 10);
            segment.sync().expect("sync");
        }
        std::fs::write(dir.path().join(index_file_name(0)), b"junk").expect("damage sidecar");
        let segment = Segment::open(dir.path(), 0, 1 << 20).expect("reopen");
        assert_eq!(segment.record_count(), 10);
        assert_eq!(segment.read_from(9, 5).expect("read").len(), 1);
        // Opening rewrote the sidecar from the rebuilt index.
        let sidecar_len = std::fs::metadata(segment.index_path())
            .expect("metadata")
            .len();
        assert_eq!(sidecar_len, segment.index_len() as u64 * INDEX_ENTRY_BYTES);
    }

    #[test]
    fn is_full_tracks_the_size_limit() {
        let dir = TempDir::new("is-full");
        let mut segment = Segment::open(dir.path(), 0, 200).expect("open");
        assert!(!segment.is_full(), "an empty segment is never full");
        let mut offset = 0;
        while !segment.is_full() {
            segment.append(&make_record(offset, "payload")).expect("append");
            offset += 1;
            assert!(offset < 100, "segment should fill quickly");
        }
        assert!(segment.size_bytes() >= 200);
        assert!(!segment.is_empty());
    }

    #[test]
    fn one_large_record_fits_an_empty_segment() {
        let dir = TempDir::new("large-record");
        let mut segment = Segment::open(dir.path(), 0, 10).expect("open");
        let mut record = MessageRecord::new(vec![b'y'; 5000]);
        record.offset = 0;
        segment.append(&record).expect("append");
        assert!(segment.is_full());
        assert_eq!(segment.read_one(0).expect("read").unwrap().value.len(), 5000);
    }

    #[test]
    fn timestamps_track_the_minimum_and_maximum() {
        let dir = TempDir::new("timestamps");
        let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
        for (offset, timestamp) in [(0u64, 500i64), (1, 100), (2, 900), (3, 300)] {
            let mut record = make_record(offset, "payload");
            record.timestamp_ms = timestamp;
            segment.append(&record).expect("append");
        }
        assert_eq!(segment.oldest_timestamp_ms(), Some(100));
        assert_eq!(segment.newest_timestamp_ms(), Some(900));
        drop(segment);
        let segment = Segment::open(dir.path(), 0, 1 << 20).expect("reopen");
        assert_eq!(segment.oldest_timestamp_ms(), Some(100));
        assert_eq!(segment.newest_timestamp_ms(), Some(900));
    }

    #[test]
    fn segment_file_names_round_trip() {
        for base in [0u64, 1, 128, 999_999, u64::MAX] {
            let name = segment_file_name(base);
            assert_eq!(name.len(), NAME_DIGITS + 4);
            assert_eq!(parse_segment_file_name(&name), Some(base));
            let index_name = index_file_name(base);
            assert_eq!(parse_index_file_name(&index_name), Some(base));
            // The two parsers do not accept each other's names.
            assert_eq!(parse_segment_file_name(&index_name), None);
            assert_eq!(parse_index_file_name(&name), None);
        }
        assert_eq!(segment_file_name(128), "00000000000000000128.log");

        for name in [
            "",
            "0.log",
            "0000000000000000000.log",
            "000000000000000000000.log",
            "0000000000000000000a.log",
            "00000000000000000000.LOG",
            "00000000000000000000.log.tmp",
            "notes.txt",
            "99999999999999999999.log",
        ] {
            assert_eq!(parse_segment_file_name(name), None, "{name} must not parse");
        }
    }

    #[test]
    fn list_segment_bases_finds_sorted_bases() {
        let dir = TempDir::new("list-bases");
        assert!(list_segment_bases(dir.path()).expect("list").is_empty());

        for base in [200u64, 0, 100] {
            let mut segment = Segment::open(dir.path(), base, 1 << 20).expect("open");
            segment.append(&make_record(base, "payload")).expect("append");
            segment.sync().expect("sync");
        }
        // Unrelated files must be ignored.
        std::fs::write(dir.path().join("notes.txt"), b"hello").expect("write notes");
        std::fs::write(dir.path().join("00000000000000000050.index"), b"junk")
            .expect("write stray index");

        assert_eq!(list_segment_bases(dir.path()).expect("list"), vec![0, 100, 200]);
        let missing = dir.path().join("does-not-exist");
        assert!(list_segment_bases(&missing).expect("list").is_empty());
    }

    #[test]
    fn delete_segment_files_removes_both_files() {
        let dir = TempDir::new("delete");
        {
            let mut segment = Segment::open(dir.path(), 0, 1 << 20).expect("open");
            append_many(&mut segment, 3);
            segment.sync().expect("sync");
        }
        assert_eq!(list_segment_bases(dir.path()).expect("list"), vec![0]);
        delete_segment_files(dir.path(), 0).expect("delete");
        assert!(list_segment_bases(dir.path()).expect("list").is_empty());
        assert!(!dir.path().join(segment_file_name(0)).exists());
        assert!(!dir.path().join(index_file_name(0)).exists());
        // Deleting again, or deleting what never existed, is fine.
        delete_segment_files(dir.path(), 0).expect("delete again");
        delete_segment_files(dir.path(), 777).expect("delete missing");
    }

    #[test]
    fn nonzero_base_segment_reads_and_reopens() {
        let dir = TempDir::new("nonzero-base");
        {
            let mut segment = Segment::open(dir.path(), 1_000, 1 << 20).expect("open");
            append_many(&mut segment, 5);
            segment.sync().expect("sync");
            assert_eq!(segment.next_offset(), 1_005);
        }
        let segment = Segment::open(dir.path(), 1_000, 1 << 20).expect("reopen");
        assert_eq!(segment.base_offset(), 1_000);
        assert_eq!(segment.record_count(), 5);
        let records = segment.read_from(1_002, 100).expect("read");
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].value_text(), Some("payload-1002"));
        assert_eq!(segment.index_entries()[0], (1_000, 0));
    }
}
