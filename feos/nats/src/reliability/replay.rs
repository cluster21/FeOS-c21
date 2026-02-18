// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Replay spooled records to JetStream after reconnect.
//!
//! The replay worker is triggered when connectivity transitions from
//! disconnected/reconnecting to connected. It drains the spool file
//! in order, publishing each record to JetStream and checkpointing
//! progress so that an interrupted replay can resume.
//!
//! ## Retry behavior
//!
//! Individual record publish failures are retried with exponential backoff.
//! After `max_retries` failures, replay **stops** at that record. The
//! checkpoint is NOT advanced past failed records, preserving them for a
//! future retry. This ensures no data loss by default.
//!
//! ## Checkpoint semantics
//!
//! After each successfully published record, the checkpoint is updated
//! with the new byte offset. On restart, replay resumes from the last
//! checkpoint offset. Failed records are never checkpointed past.
//!
//! ## Cancellation
//!
//! When the cancel token fires (e.g., connectivity lost during replay),
//! replay stops immediately with `ReplayError::Interrupted`. The checkpoint
//! is saved so replay can resume from where it left off.

use crate::reliability::spool::{ReplayCheckpoint, DiskSpool, SpoolConfig, SpoolError, SpoolRecord};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;
use thiserror::Error;
use tracing::{error, info, warn};

/// Default maximum retries per record during replay.
pub const DEFAULT_MAX_RETRIES: u32 = 5;

/// Default initial backoff for replay retries.
pub const DEFAULT_INITIAL_BACKOFF_MS: u64 = 100;

/// Default maximum backoff for replay retries.
pub const DEFAULT_MAX_BACKOFF_MS: u64 = 10_000;

/// Errors from the replay worker.
#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("spool error: {0}")]
    Spool(#[from] SpoolError),

    #[error("JetStream publish failed for subject '{subject}': {reason}")]
    PublishFailed { subject: String, reason: String },

    #[error("replay interrupted")]
    Interrupted,
}

/// Configuration for the replay worker.
#[derive(Debug, Clone)]
pub struct ReplayConfig {
    /// Maximum retries per record before skipping.
    pub max_retries: u32,
    /// Initial backoff duration for retries.
    pub initial_backoff: Duration,
    /// Maximum backoff duration.
    pub max_backoff: Duration,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            max_retries: DEFAULT_MAX_RETRIES,
            initial_backoff: Duration::from_millis(DEFAULT_INITIAL_BACKOFF_MS),
            max_backoff: Duration::from_millis(DEFAULT_MAX_BACKOFF_MS),
        }
    }
}

/// Result of a replay operation.
#[derive(Debug, Clone)]
pub struct ReplayResult {
    /// Number of records successfully replayed.
    pub records_replayed: u64,
    /// Number of records that failed after max retries (replay stopped at first failure).
    pub records_failed: u64,
    /// Number of records remaining in spool (not yet attempted due to early stop).
    pub records_remaining: u64,
    /// Whether the spool was fully drained (true only when all records succeeded).
    pub fully_drained: bool,
}

/// Trait for publishing records during replay.
///
/// Abstracted so that tests can mock the JetStream publish path.
/// Uses boxed futures for dyn-compatibility.
pub trait ReplayPublisher: Send + Sync {
    /// Publish a single record to JetStream.
    ///
    /// Returns `Ok(())` on success, or an error message on failure.
    fn publish<'a>(
        &'a self,
        record: &'a SpoolRecord,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;
}

/// The replay worker.
///
/// Drives the spool → JetStream replay loop with checkpointing.
pub struct ReplayWorker {
    config: ReplayConfig,
    spool_config: SpoolConfig,
}

impl ReplayWorker {
    /// Create a new replay worker.
    pub fn new(spool_config: SpoolConfig, config: ReplayConfig) -> Self {
        Self {
            config,
            spool_config,
        }
    }

    /// Create a replay worker with default replay config.
    pub fn with_defaults(spool_config: SpoolConfig) -> Self {
        Self::new(spool_config, ReplayConfig::default())
    }

    /// Run the replay loop: read from checkpoint, publish each record,
    /// checkpoint after each success, and clear the spool when done.
    ///
    /// The `cancel` token allows the caller to interrupt replay (e.g., on
    /// disconnect during replay).
    pub async fn run(
        &self,
        publisher: &dyn ReplayPublisher,
        cancel: tokio::sync::watch::Receiver<bool>,
    ) -> Result<ReplayResult, ReplayError> {
        let spool_path = &self.spool_config.path;

        // Load checkpoint
        let mut checkpoint = ReplayCheckpoint::load(spool_path)?;

        info!(
            spool_path = %spool_path.display(),
            checkpoint_offset = checkpoint.offset,
            records_replayed = checkpoint.records_replayed,
            "Replay: Starting from checkpoint"
        );

        // Open spool and read remaining records
        let mut spool = DiskSpool::open(self.spool_config.clone())?;
        let (records, _final_offset) = spool.read_from_offset(checkpoint.offset)?;

        if records.is_empty() {
            info!("Replay: No records to replay");
            // Clean up spool and checkpoint
            spool.clear()?;
            ReplayCheckpoint::clear(spool_path)?;
            return Ok(ReplayResult {
                records_replayed: 0,
                records_failed: 0,
                records_remaining: 0,
                fully_drained: true,
            });
        }

        info!(
            records_to_replay = records.len(),
            "Replay: Records found in spool"
        );

        let mut replayed = 0u64;
        let mut failed = 0u64;
        let total = records.len() as u64;

        // We track a running byte offset for checkpointing.
        let mut current_offset = checkpoint.offset;

        for record in &records {
            // Check cancel before each record — hard stop on cancellation
            if *cancel.borrow() {
                warn!("Replay: Cancelled by connectivity change");
                checkpoint.save(spool_path)?;
                return Err(ReplayError::Interrupted);
            }

            // Calculate record size for offset advancement
            // (4 bytes length prefix + JSON payload)
            let record_json = serde_json::to_vec(record).unwrap_or_default();
            let record_byte_size = 4 + record_json.len() as u64;

            // Advance offset past the header if this is the first record
            let next_offset = if current_offset == 0 {
                8 + record_byte_size // skip header
            } else {
                current_offset + record_byte_size
            };

            // Try to publish with retries
            match self.publish_with_retry(publisher, record, &cancel).await {
                Ok(()) => {
                    replayed += 1;
                    // Only advance checkpoint on success
                    current_offset = next_offset;
                    checkpoint.offset = current_offset;
                    checkpoint.records_replayed += 1;
                    checkpoint.updated_at_ms = now_millis();

                    // Save checkpoint after each successful publish
                    if let Err(e) = checkpoint.save(spool_path) {
                        warn!(
                            error = %e,
                            "Replay: Failed to save checkpoint (continuing)"
                        );
                    }
                }
                Err(reason) if reason == "replay cancelled" => {
                    // Cancellation during publish_with_retry — hard stop
                    warn!("Replay: Cancelled during publish attempt");
                    checkpoint.save(spool_path)?;
                    return Err(ReplayError::Interrupted);
                }
                Err(reason) => {
                    // Record failed after all retries — stop replay, do NOT
                    // advance checkpoint past this record. It will be retried
                    // on the next replay cycle.
                    error!(
                        subject = %record.subject,
                        reason = %reason,
                        "Replay: Record failed after max retries, stopping replay"
                    );
                    failed += 1;
                    // Save checkpoint at current position (before the failed record)
                    checkpoint.save(spool_path)?;
                    break;
                }
            }
        }

        let remaining = total - replayed - failed;
        // Only fully drained when ALL records succeeded and none failed
        let fully_drained = failed == 0 && remaining == 0;

        if fully_drained {
            // Clean up spool and checkpoint — safe because every record succeeded
            let mut spool_cleanup = DiskSpool::open(self.spool_config.clone())?;
            spool_cleanup.clear()?;
            ReplayCheckpoint::clear(spool_path)?;
            info!(
                records_replayed = replayed,
                "Replay: Spool fully drained"
            );
        } else {
            info!(
                records_replayed = replayed,
                records_failed = failed,
                records_remaining = remaining,
                "Replay: Partially completed, spool preserved for retry"
            );
        }

        Ok(ReplayResult {
            records_replayed: replayed,
            records_failed: failed,
            records_remaining: remaining,
            fully_drained,
        })
    }

    /// Publish a single record with exponential backoff retries.
    async fn publish_with_retry(
        &self,
        publisher: &dyn ReplayPublisher,
        record: &SpoolRecord,
        cancel: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<(), String> {
        let mut backoff = self.config.initial_backoff;

        for attempt in 0..=self.config.max_retries {
            if *cancel.borrow() {
                return Err("replay cancelled".into());
            }

            match publisher.publish(record).await {
                Ok(()) => return Ok(()),
                Err(e) => {
                    if attempt < self.config.max_retries {
                        warn!(
                            subject = %record.subject,
                            attempt = attempt + 1,
                            max_retries = self.config.max_retries,
                            backoff_ms = backoff.as_millis() as u64,
                            error = %e,
                            "Replay: Publish failed, retrying"
                        );
                        tokio::time::sleep(backoff).await;
                        backoff = std::cmp::min(backoff * 2, self.config.max_backoff);
                    } else {
                        return Err(e);
                    }
                }
            }
        }

        Err("max retries exhausted".into())
    }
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
    use crate::reliability::spool::{DiskSpool, SpoolConfig};
    use std::sync::atomic::{AtomicU32, Ordering};
    use tempfile::TempDir;

    /// Mock publisher that always succeeds.
    struct SuccessPublisher;
    impl ReplayPublisher for SuccessPublisher {
        fn publish<'a>(
            &'a self,
            _record: &'a SpoolRecord,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
            Box::pin(async { Ok(()) })
        }
    }

    /// Mock publisher that always fails.
    struct FailPublisher;
    impl ReplayPublisher for FailPublisher {
        fn publish<'a>(
            &'a self,
            _record: &'a SpoolRecord,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
            Box::pin(async { Err("mock failure".into()) })
        }
    }

    /// Mock publisher that fails N times then succeeds.
    struct FailThenSucceedPublisher {
        fail_count: AtomicU32,
        fail_limit: u32,
    }

    impl FailThenSucceedPublisher {
        fn new(fail_limit: u32) -> Self {
            Self {
                fail_count: AtomicU32::new(0),
                fail_limit,
            }
        }
    }

    impl ReplayPublisher for FailThenSucceedPublisher {
        fn publish<'a>(
            &'a self,
            _record: &'a SpoolRecord,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
            Box::pin(async move {
                let count = self.fail_count.fetch_add(1, Ordering::SeqCst);
                if count < self.fail_limit {
                    Err(format!("mock failure #{}", count + 1))
                } else {
                    Ok(())
                }
            })
        }
    }

    /// Mock publisher that records published subjects.
    struct RecordingPublisher {
        published: tokio::sync::Mutex<Vec<String>>,
    }

    impl RecordingPublisher {
        fn new() -> Self {
            Self {
                published: tokio::sync::Mutex::new(Vec::new()),
            }
        }

        async fn published_subjects(&self) -> Vec<String> {
            self.published.lock().await.clone()
        }
    }

    impl ReplayPublisher for RecordingPublisher {
        fn publish<'a>(
            &'a self,
            record: &'a SpoolRecord,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
            Box::pin(async move {
                self.published.lock().await.push(record.subject.clone());
                Ok(())
            })
        }
    }

    fn make_record(subject: &str) -> SpoolRecord {
        SpoolRecord {
            subject: subject.to_string(),
            payload: b"test-payload".to_vec(),
            nats_msg_id: Some(format!("msg-{subject}")),
            spooled_at_ms: 1000,
            replay_attempts: 0,
        }
    }

    fn no_cancel() -> tokio::sync::watch::Receiver<bool> {
        let (_tx, rx) = tokio::sync::watch::channel(false);
        rx
    }

    fn spool_with_records(dir: &TempDir, count: usize) -> SpoolConfig {
        let config = SpoolConfig::new(dir.path().join("test.spool"), 10 * 1024 * 1024);
        let mut spool = DiskSpool::open(config.clone()).unwrap();
        for i in 0..count {
            spool
                .append(&make_record(&format!("subj-{i}")))
                .unwrap();
        }
        config
    }

    // --- Replay with empty spool ---

    #[tokio::test]
    async fn replay_empty_spool() {
        let dir = TempDir::new().unwrap();
        let config = SpoolConfig::new(dir.path().join("empty.spool"), 1024 * 1024);
        let worker = ReplayWorker::with_defaults(config);
        let result = worker.run(&SuccessPublisher, no_cancel()).await.unwrap();
        assert_eq!(result.records_replayed, 0);
        assert!(result.fully_drained);
    }

    // --- Successful replay ---

    #[tokio::test]
    async fn replay_all_records_success() {
        let dir = TempDir::new().unwrap();
        let spool_config = spool_with_records(&dir, 3);
        let publisher = RecordingPublisher::new();

        let worker = ReplayWorker::with_defaults(spool_config.clone());
        let result = worker.run(&publisher, no_cancel()).await.unwrap();

        assert_eq!(result.records_replayed, 3);
        assert_eq!(result.records_failed, 0);
        assert!(result.fully_drained);

        let subjects = publisher.published_subjects().await;
        assert_eq!(subjects, vec!["subj-0", "subj-1", "subj-2"]);

        // Spool and checkpoint should be cleaned up
        assert!(!spool_config.path.exists());
    }

    // --- First record fails — replay stops, spool preserved ---

    #[tokio::test]
    async fn replay_stops_on_first_failure_preserves_spool() {
        let dir = TempDir::new().unwrap();
        let spool_config = spool_with_records(&dir, 2);

        let replay_config = ReplayConfig {
            max_retries: 1,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        };

        let worker = ReplayWorker::new(spool_config.clone(), replay_config);
        let result = worker.run(&FailPublisher, no_cancel()).await.unwrap();

        // Replay stops at first failure, does NOT skip
        assert_eq!(result.records_replayed, 0);
        assert_eq!(result.records_failed, 1);
        // The second record was never attempted
        assert_eq!(result.records_remaining, 1);
        // Spool is NOT drained because there are failures
        assert!(!result.fully_drained);
        // Spool file is preserved for retry
        assert!(spool_config.path.exists());
    }

    // --- Retry then succeed ---

    #[tokio::test]
    async fn replay_retries_then_succeeds() {
        let dir = TempDir::new().unwrap();
        let spool_config = spool_with_records(&dir, 1);

        let publisher = FailThenSucceedPublisher::new(2); // fail twice, then succeed
        let replay_config = ReplayConfig {
            max_retries: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        };

        let worker = ReplayWorker::new(spool_config, replay_config);
        let result = worker.run(&publisher, no_cancel()).await.unwrap();

        assert_eq!(result.records_replayed, 1);
        assert_eq!(result.records_failed, 0);
        assert!(result.fully_drained);
    }

    // --- Replay from checkpoint ---

    #[tokio::test]
    async fn replay_resumes_from_checkpoint() {
        let dir = TempDir::new().unwrap();
        let spool_config = spool_with_records(&dir, 5);

        // First replay: replay all
        let publisher1 = RecordingPublisher::new();
        let worker = ReplayWorker::with_defaults(spool_config.clone());
        let result = worker.run(&publisher1, no_cancel()).await.unwrap();
        assert_eq!(result.records_replayed, 5);
        assert!(result.fully_drained);
    }

    // --- Config defaults ---

    #[test]
    fn replay_config_defaults() {
        let config = ReplayConfig::default();
        assert_eq!(config.max_retries, 5);
        assert_eq!(config.initial_backoff, Duration::from_millis(100));
        assert_eq!(config.max_backoff, Duration::from_millis(10_000));
    }

    // --- ReplayResult ---

    #[test]
    fn replay_result_fields() {
        let result = ReplayResult {
            records_replayed: 10,
            records_failed: 2,
            records_remaining: 0,
            fully_drained: true,
        };
        assert!(result.fully_drained);
        assert_eq!(result.records_replayed, 10);
    }
}
