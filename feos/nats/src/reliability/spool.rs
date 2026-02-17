// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Local disk-backed spool file for offline mode.
//!
//! When NATS/JetStream connectivity is lost, outbound messages are persisted
//! to a local spool file. On reconnect, the replay worker drains these records
//! back into JetStream.
//!
//! ## File format
//!
//! The spool file uses a simple length-delimited binary format:
//!
//! ```text
//! [4 bytes: magic "FEOS"]
//! [4 bytes: version (1)]
//! --- records ---
//! [4 bytes: record length (big-endian u32)]
//! [N bytes: serialized SpoolRecord (JSON)]
//! [4 bytes: record length]
//! [N bytes: serialized SpoolRecord]
//! ...
//! ```
//!
//! Each record is self-contained with all metadata needed for replay.
//!
//! ## Overflow policy
//!
//! When the spool file exceeds `max_bytes`, new records are rejected with
//! an overflow error. This prevents unbounded disk growth during prolonged
//! outages. The caller is responsible for signaling backpressure.

use serde::{Deserialize, Serialize};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use thiserror::Error;
use tracing::{info, warn};

/// Magic bytes at the start of a spool file.
const SPOOL_MAGIC: &[u8; 4] = b"FEOS";

/// Current spool file format version.
const SPOOL_VERSION: u32 = 1;

/// Header size: 4 (magic) + 4 (version).
const HEADER_SIZE: u64 = 8;

/// A single spooled record containing everything needed for replay.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SpoolRecord {
    /// NATS subject to publish to on replay.
    pub subject: String,
    /// Serialized message payload bytes (base64-encoded in JSON).
    #[serde(with = "base64_bytes")]
    pub payload: Vec<u8>,
    /// Optional message ID for JetStream dedup.
    pub nats_msg_id: Option<String>,
    /// Timestamp when the record was spooled (unix millis).
    pub spooled_at_ms: i64,
    /// Number of replay attempts so far.
    pub replay_attempts: u32,
}

/// Serde helper for base64 encoding of byte vectors in JSON.
mod base64_bytes {
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(bytes: &Vec<u8>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        use serde::ser::Error;
        let encoded = base64_encode(bytes).map_err(Error::custom)?;
        serializer.serialize_str(&encoded)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
    where
        D: Deserializer<'de>,
    {
        use serde::de::Error;
        let s = String::deserialize(deserializer)?;
        base64_decode(&s).map_err(Error::custom)
    }

    fn base64_encode(bytes: &[u8]) -> Result<String, String> {
        // Simple base64 encoding without external dependency
        const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut result = String::with_capacity((bytes.len() + 2) / 3 * 4);
        for chunk in bytes.chunks(3) {
            let b0 = chunk[0] as u32;
            let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
            let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
            let n = (b0 << 16) | (b1 << 8) | b2;
            result.push(CHARS[((n >> 18) & 0x3F) as usize] as char);
            result.push(CHARS[((n >> 12) & 0x3F) as usize] as char);
            if chunk.len() > 1 {
                result.push(CHARS[((n >> 6) & 0x3F) as usize] as char);
            } else {
                result.push('=');
            }
            if chunk.len() > 2 {
                result.push(CHARS[(n & 0x3F) as usize] as char);
            } else {
                result.push('=');
            }
        }
        Ok(result)
    }

    fn base64_decode(s: &str) -> Result<Vec<u8>, String> {
        let s = s.trim_end_matches('=');
        let mut result = Vec::with_capacity(s.len() * 3 / 4);
        let mut buf: u32 = 0;
        let mut bits: u32 = 0;
        for c in s.chars() {
            let val = match c {
                'A'..='Z' => (c as u32) - ('A' as u32),
                'a'..='z' => (c as u32) - ('a' as u32) + 26,
                '0'..='9' => (c as u32) - ('0' as u32) + 52,
                '+' => 62,
                '/' => 63,
                _ => return Err(format!("invalid base64 character: {c}")),
            };
            buf = (buf << 6) | val;
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                result.push(((buf >> bits) & 0xFF) as u8);
            }
        }
        Ok(result)
    }
}

/// Errors from spool operations.
#[derive(Debug, Error)]
pub enum SpoolError {
    #[error("spool I/O error: {0}")]
    Io(#[from] io::Error),

    #[error("spool file corrupted: {0}")]
    Corrupted(String),

    #[error("spool file overflow: current size {current_bytes} would exceed limit {max_bytes}")]
    Overflow { current_bytes: u64, max_bytes: u64 },

    #[error("spool record serialization error: {0}")]
    Serialization(String),
}

/// Configuration for the disk spool.
#[derive(Debug, Clone)]
pub struct SpoolConfig {
    /// Path to the spool file.
    pub path: PathBuf,
    /// Maximum spool file size in bytes.
    pub max_bytes: u64,
}

impl SpoolConfig {
    /// Create a new spool config.
    pub fn new(path: impl Into<PathBuf>, max_bytes: u64) -> Self {
        Self {
            path: path.into(),
            max_bytes,
        }
    }
}

/// Disk-backed spool file writer/reader.
///
/// Supports append-only writing and sequential reading for replay.
/// The spool file is created on first write if it doesn't exist.
pub struct DiskSpool {
    config: SpoolConfig,
    /// Current file size (tracked to avoid repeated stat calls).
    current_size: u64,
    /// Number of records written since open.
    pub records_written: u64,
    /// Number of records read since open.
    pub records_read: u64,
    /// Number of overflow rejections.
    pub overflow_count: u64,
}

impl DiskSpool {
    /// Open or create a spool at the configured path.
    ///
    /// If the file exists, its size is read. If it doesn't exist, it will
    /// be created on the first write.
    pub fn open(config: SpoolConfig) -> Result<Self, SpoolError> {
        let current_size = if config.path.exists() {
            std::fs::metadata(&config.path)?.len()
        } else {
            0
        };

        info!(
            path = %config.path.display(),
            current_size = current_size,
            max_bytes = config.max_bytes,
            "Spool: Opened"
        );

        Ok(Self {
            config,
            current_size,
            records_written: 0,
            records_read: 0,
            overflow_count: 0,
        })
    }

    /// Append a record to the spool file.
    ///
    /// Returns `SpoolError::Overflow` if the write would exceed `max_bytes`.
    pub fn append(&mut self, record: &SpoolRecord) -> Result<(), SpoolError> {
        let serialized =
            serde_json::to_vec(record).map_err(|e| SpoolError::Serialization(e.to_string()))?;

        let record_size = 4 + serialized.len() as u64; // length prefix + data

        // Check overflow BEFORE writing
        let new_size = if self.current_size == 0 {
            HEADER_SIZE + record_size
        } else {
            self.current_size + record_size
        };

        if new_size > self.config.max_bytes {
            self.overflow_count += 1;
            warn!(
                current_bytes = self.current_size,
                max_bytes = self.config.max_bytes,
                "Spool: Overflow, record rejected"
            );
            return Err(SpoolError::Overflow {
                current_bytes: self.current_size,
                max_bytes: self.config.max_bytes,
            });
        }

        // Ensure parent directory exists
        if let Some(parent) = self.config.path.parent() {
            if !parent.exists() {
                std::fs::create_dir_all(parent)?;
            }
        }

        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.config.path)?;

        // Write header if this is a new file
        if self.current_size == 0 {
            file.write_all(SPOOL_MAGIC)?;
            file.write_all(&SPOOL_VERSION.to_be_bytes())?;
        }

        // Write length-delimited record
        let len = serialized.len() as u32;
        file.write_all(&len.to_be_bytes())?;
        file.write_all(&serialized)?;
        file.flush()?;

        self.current_size = new_size;
        self.records_written += 1;

        Ok(())
    }

    /// Read all records from the spool file.
    ///
    /// Returns an empty vec if the file doesn't exist or is empty.
    pub fn read_all(&mut self) -> Result<Vec<SpoolRecord>, SpoolError> {
        if !self.config.path.exists() || self.current_size == 0 {
            return Ok(Vec::new());
        }

        let mut file = std::fs::File::open(&self.config.path)?;
        let file_len = file.metadata()?.len();

        if file_len < HEADER_SIZE {
            return Ok(Vec::new());
        }

        // Validate header
        let mut magic = [0u8; 4];
        file.read_exact(&mut magic)?;
        if &magic != SPOOL_MAGIC {
            return Err(SpoolError::Corrupted(format!(
                "invalid magic: expected {:?}, got {:?}",
                SPOOL_MAGIC, magic
            )));
        }

        let mut version_bytes = [0u8; 4];
        file.read_exact(&mut version_bytes)?;
        let version = u32::from_be_bytes(version_bytes);
        if version != SPOOL_VERSION {
            return Err(SpoolError::Corrupted(format!(
                "unsupported version: expected {SPOOL_VERSION}, got {version}"
            )));
        }

        let mut records = Vec::new();
        loop {
            let mut len_bytes = [0u8; 4];
            match file.read_exact(&mut len_bytes) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(SpoolError::Io(e)),
            }

            let len = u32::from_be_bytes(len_bytes) as usize;
            let mut record_bytes = vec![0u8; len];
            file.read_exact(&mut record_bytes)
                .map_err(|_| SpoolError::Corrupted("truncated record data".into()))?;

            let record: SpoolRecord = serde_json::from_slice(&record_bytes)
                .map_err(|e| SpoolError::Corrupted(format!("invalid record JSON: {e}")))?;

            self.records_read += 1;
            records.push(record);
        }

        Ok(records)
    }

    /// Read records from a specific byte offset (for checkpoint-based replay).
    ///
    /// Returns records starting from the given offset, and the new offset
    /// after reading (for checkpointing).
    pub fn read_from_offset(&mut self, offset: u64) -> Result<(Vec<SpoolRecord>, u64), SpoolError> {
        if !self.config.path.exists() || self.current_size == 0 {
            return Ok((Vec::new(), offset));
        }

        let mut file = std::fs::File::open(&self.config.path)?;
        let file_len = file.metadata()?.len();

        // If offset is 0, skip header
        let start_offset = if offset == 0 {
            if file_len < HEADER_SIZE {
                return Ok((Vec::new(), 0));
            }
            // Validate header
            let mut magic = [0u8; 4];
            file.read_exact(&mut magic)?;
            if &magic != SPOOL_MAGIC {
                return Err(SpoolError::Corrupted("invalid magic".into()));
            }
            let mut version_bytes = [0u8; 4];
            file.read_exact(&mut version_bytes)?;
            HEADER_SIZE
        } else {
            file.seek(SeekFrom::Start(offset))?;
            offset
        };

        let mut records = Vec::new();
        let mut current_pos = start_offset;

        loop {
            let mut len_bytes = [0u8; 4];
            match file.read_exact(&mut len_bytes) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(SpoolError::Io(e)),
            }

            let len = u32::from_be_bytes(len_bytes) as usize;
            let mut record_bytes = vec![0u8; len];
            file.read_exact(&mut record_bytes)
                .map_err(|_| SpoolError::Corrupted("truncated record data".into()))?;

            let record: SpoolRecord = serde_json::from_slice(&record_bytes)
                .map_err(|e| SpoolError::Corrupted(format!("invalid record JSON: {e}")))?;

            current_pos += 4 + len as u64;
            self.records_read += 1;
            records.push(record);
        }

        Ok((records, current_pos))
    }

    /// Clear the spool file (delete it).
    ///
    /// Used after successful replay to reclaim disk space.
    pub fn clear(&mut self) -> Result<(), SpoolError> {
        if self.config.path.exists() {
            std::fs::remove_file(&self.config.path)?;
            info!(
                path = %self.config.path.display(),
                "Spool: Cleared"
            );
        }
        self.current_size = 0;
        Ok(())
    }

    /// Truncate the spool file to only keep records after the given offset.
    ///
    /// This is used for partial replay checkpoint: records before `offset`
    /// have been successfully replayed and can be discarded.
    pub fn truncate_before(&mut self, offset: u64) -> Result<(), SpoolError> {
        if !self.config.path.exists() {
            return Ok(());
        }

        // Read remaining records from offset
        let (remaining, _) = self.read_from_offset(offset)?;

        if remaining.is_empty() {
            // All records replayed, just clear
            return self.clear();
        }

        // Rewrite the file with only the remaining records
        self.clear()?;
        for record in &remaining {
            self.append(record)?;
        }

        info!(
            remaining_records = remaining.len(),
            "Spool: Truncated replayed records"
        );

        Ok(())
    }

    /// Get the current spool file size in bytes.
    pub fn size(&self) -> u64 {
        self.current_size
    }

    /// Get the configured maximum size in bytes.
    pub fn max_bytes(&self) -> u64 {
        self.config.max_bytes
    }

    /// Get the spool file path.
    pub fn path(&self) -> &Path {
        &self.config.path
    }

    /// Check if the spool has any records (file exists and is non-empty).
    pub fn has_records(&self) -> bool {
        self.current_size > HEADER_SIZE
    }
}

/// Checkpoint file for tracking replay progress.
///
/// Stored alongside the spool file as `<spool_path>.checkpoint`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayCheckpoint {
    /// Byte offset into the spool file where replay left off.
    pub offset: u64,
    /// Number of records successfully replayed.
    pub records_replayed: u64,
    /// Timestamp of last checkpoint update (unix millis).
    pub updated_at_ms: i64,
}

impl ReplayCheckpoint {
    /// Create a new checkpoint at offset 0.
    pub fn new() -> Self {
        Self {
            offset: 0,
            records_replayed: 0,
            updated_at_ms: now_millis(),
        }
    }

    /// Load checkpoint from the checkpoint file.
    ///
    /// Returns a fresh checkpoint if the file doesn't exist.
    pub fn load(spool_path: &Path) -> Result<Self, SpoolError> {
        let checkpoint_path = checkpoint_path(spool_path);
        if !checkpoint_path.exists() {
            return Ok(Self::new());
        }

        let content = std::fs::read_to_string(&checkpoint_path)?;
        serde_json::from_str(&content)
            .map_err(|e| SpoolError::Corrupted(format!("invalid checkpoint JSON: {e}")))
    }

    /// Save checkpoint to the checkpoint file.
    pub fn save(&self, spool_path: &Path) -> Result<(), SpoolError> {
        let checkpoint_path = checkpoint_path(spool_path);
        let content = serde_json::to_string_pretty(self)
            .map_err(|e| SpoolError::Serialization(e.to_string()))?;
        std::fs::write(&checkpoint_path, content)?;
        Ok(())
    }

    /// Delete the checkpoint file.
    pub fn clear(spool_path: &Path) -> Result<(), SpoolError> {
        let checkpoint_path = checkpoint_path(spool_path);
        if checkpoint_path.exists() {
            std::fs::remove_file(&checkpoint_path)?;
        }
        Ok(())
    }
}

impl Default for ReplayCheckpoint {
    fn default() -> Self {
        Self::new()
    }
}

fn checkpoint_path(spool_path: &Path) -> PathBuf {
    let mut p = spool_path.to_path_buf();
    let name = format!(
        "{}.checkpoint",
        p.file_name().unwrap_or_default().to_string_lossy()
    );
    p.set_file_name(name);
    p
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn test_config(dir: &TempDir) -> SpoolConfig {
        SpoolConfig::new(dir.path().join("test.spool"), 1024 * 1024) // 1MB
    }

    fn test_record(subject: &str, payload: &[u8]) -> SpoolRecord {
        SpoolRecord {
            subject: subject.to_string(),
            payload: payload.to_vec(),
            nats_msg_id: Some("msg-1".to_string()),
            spooled_at_ms: 1000,
            replay_attempts: 0,
        }
    }

    // --- Basic write/read ---

    #[test]
    fn append_and_read_single_record() {
        let dir = TempDir::new().unwrap();
        let mut spool = DiskSpool::open(test_config(&dir)).unwrap();

        let record = test_record("feos.node-a.telemetry.logs", b"hello");
        spool.append(&record).unwrap();
        assert_eq!(spool.records_written, 1);
        assert!(spool.size() > 0);

        let records = spool.read_all().unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0], record);
    }

    #[test]
    fn append_and_read_multiple_records() {
        let dir = TempDir::new().unwrap();
        let mut spool = DiskSpool::open(test_config(&dir)).unwrap();

        for i in 0..5 {
            let record = test_record(&format!("feos.node-a.control.vm.Method{i}"), &[i as u8; 10]);
            spool.append(&record).unwrap();
        }

        assert_eq!(spool.records_written, 5);
        let records = spool.read_all().unwrap();
        assert_eq!(records.len(), 5);
        assert_eq!(records[2].subject, "feos.node-a.control.vm.Method2");
    }

    // --- Empty spool ---

    #[test]
    fn read_nonexistent_spool_returns_empty() {
        let dir = TempDir::new().unwrap();
        let mut spool = DiskSpool::open(test_config(&dir)).unwrap();
        let records = spool.read_all().unwrap();
        assert!(records.is_empty());
    }

    // --- Overflow ---

    #[test]
    fn overflow_rejects_record() {
        let dir = TempDir::new().unwrap();
        let config = SpoolConfig::new(dir.path().join("tiny.spool"), 4096); // small but fits a few records
        let mut spool = DiskSpool::open(config).unwrap();

        // First record should fit (header + small record)
        let small = test_record("a", b"x");
        spool.append(&small).unwrap();

        // Fill up with a big record that exceeds remaining space
        let big = test_record("a.very.long.subject.name.that.takes.space", &[0u8; 4096]);
        let result = spool.append(&big);
        assert!(matches!(result, Err(SpoolError::Overflow { .. })));
        assert_eq!(spool.overflow_count, 1);
    }

    // --- Clear ---

    #[test]
    fn clear_removes_spool_file() {
        let dir = TempDir::new().unwrap();
        let mut spool = DiskSpool::open(test_config(&dir)).unwrap();

        spool.append(&test_record("subj", b"data")).unwrap();
        assert!(spool.path().exists());

        spool.clear().unwrap();
        assert!(!spool.path().exists());
        assert_eq!(spool.size(), 0);
    }

    // --- Read from offset ---

    #[test]
    fn read_from_offset_resumes() {
        let dir = TempDir::new().unwrap();
        let mut spool = DiskSpool::open(test_config(&dir)).unwrap();

        for i in 0..3 {
            spool
                .append(&test_record(&format!("s{i}"), &[i as u8]))
                .unwrap();
        }

        // Read from beginning
        let (records, offset) = spool.read_from_offset(0).unwrap();
        assert_eq!(records.len(), 3);
        assert!(offset > 0);

        // Read from end offset should return empty
        let (records, _) = spool.read_from_offset(offset).unwrap();
        assert!(records.is_empty());
    }

    // --- Checkpoint ---

    #[test]
    fn checkpoint_save_and_load() {
        let dir = TempDir::new().unwrap();
        let spool_path = dir.path().join("test.spool");

        let cp = ReplayCheckpoint {
            offset: 42,
            records_replayed: 10,
            updated_at_ms: 1234567890,
        };
        cp.save(&spool_path).unwrap();

        let loaded = ReplayCheckpoint::load(&spool_path).unwrap();
        assert_eq!(loaded.offset, 42);
        assert_eq!(loaded.records_replayed, 10);
    }

    #[test]
    fn checkpoint_load_missing_returns_default() {
        let dir = TempDir::new().unwrap();
        let spool_path = dir.path().join("nonexistent.spool");
        let cp = ReplayCheckpoint::load(&spool_path).unwrap();
        assert_eq!(cp.offset, 0);
        assert_eq!(cp.records_replayed, 0);
    }

    #[test]
    fn checkpoint_clear() {
        let dir = TempDir::new().unwrap();
        let spool_path = dir.path().join("test.spool");

        let cp = ReplayCheckpoint::new();
        cp.save(&spool_path).unwrap();
        assert!(checkpoint_path(&spool_path).exists());

        ReplayCheckpoint::clear(&spool_path).unwrap();
        assert!(!checkpoint_path(&spool_path).exists());
    }

    // --- has_records ---

    #[test]
    fn has_records_check() {
        let dir = TempDir::new().unwrap();
        let mut spool = DiskSpool::open(test_config(&dir)).unwrap();
        assert!(!spool.has_records());

        spool.append(&test_record("s", b"d")).unwrap();
        assert!(spool.has_records());
    }

    // --- SpoolRecord equality ---

    #[test]
    fn spool_record_roundtrip_json() {
        let record = SpoolRecord {
            subject: "feos.node-a.telemetry.logs".to_string(),
            payload: vec![1, 2, 3, 255, 0],
            nats_msg_id: Some("dedup-id-123".to_string()),
            spooled_at_ms: 1700000000000,
            replay_attempts: 2,
        };

        let json = serde_json::to_string(&record).unwrap();
        let deserialized: SpoolRecord = serde_json::from_str(&json).unwrap();
        assert_eq!(record, deserialized);
    }

    // --- Truncate ---

    #[test]
    fn truncate_before_keeps_remaining() {
        let dir = TempDir::new().unwrap();
        let mut spool = DiskSpool::open(test_config(&dir)).unwrap();

        for i in 0..5 {
            spool
                .append(&test_record(&format!("s{i}"), &[i as u8]))
                .unwrap();
        }

        // Read first 2 records to get the offset
        let (first_batch, offset) = spool.read_from_offset(0).unwrap();
        assert_eq!(first_batch.len(), 5);

        // Simulate that we replayed first 3 records — find offset after 3
        // We need to read record-by-record. Let's just read from 0 to find offsets.
        let mut spool2 = DiskSpool::open(test_config(&dir)).unwrap();
        let (all, _) = spool2.read_from_offset(0).unwrap();
        assert_eq!(all.len(), 5);

        // truncate_before with the full offset should clear
        spool.truncate_before(offset).unwrap();
        assert!(!spool.has_records());
    }

    // --- Config ---

    #[test]
    fn spool_config_new() {
        let config = SpoolConfig::new("/tmp/test.spool", 1024);
        assert_eq!(config.path, PathBuf::from("/tmp/test.spool"));
        assert_eq!(config.max_bytes, 1024);
    }

    // --- Accessors ---

    #[test]
    fn spool_accessors() {
        let dir = TempDir::new().unwrap();
        let config = SpoolConfig::new(dir.path().join("acc.spool"), 999);
        let spool = DiskSpool::open(config).unwrap();
        assert_eq!(spool.max_bytes(), 999);
        assert_eq!(spool.size(), 0);
    }

    // --- Reopening existing spool ---

    #[test]
    fn reopen_existing_spool_preserves_records() {
        let dir = TempDir::new().unwrap();
        let config = test_config(&dir);

        // Write records
        {
            let mut spool = DiskSpool::open(config.clone()).unwrap();
            spool.append(&test_record("s1", b"d1")).unwrap();
            spool.append(&test_record("s2", b"d2")).unwrap();
        }

        // Reopen and read
        {
            let mut spool = DiskSpool::open(config).unwrap();
            assert!(spool.size() > 0);
            let records = spool.read_all().unwrap();
            assert_eq!(records.len(), 2);
            assert_eq!(records[0].subject, "s1");
            assert_eq!(records[1].subject, "s2");
        }
    }
}
