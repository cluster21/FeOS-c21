// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! WP06 T038: Reliability integration tests.
//!
//! These tests verify dedup and outage behavior under realistic failure modes
//! WITHOUT requiring a running NATS server. They test the components in
//! isolation and composition using mock publishers.

use feos_nats::control::dedup::{
    DedupCache, DedupConfig, DedupLookup, DedupTerminalStatus,
};
use feos_nats::control::dispatch::{
    classify_endpoint, EndpointMutability,
};
use feos_nats::reliability::replay::{
    ReplayConfig, ReplayPublisher, ReplayWorker,
};
use feos_nats::reliability::spool::{
    DiskSpool, ReplayCheckpoint, SpoolConfig, SpoolRecord,
};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use tempfile::TempDir;

// ============================================================================
// Test helpers
// ============================================================================

fn make_record(subject: &str, payload: &[u8]) -> SpoolRecord {
    SpoolRecord {
        subject: subject.to_string(),
        payload: payload.to_vec(),
        nats_msg_id: Some(format!("msg-{subject}")),
        spooled_at_ms: 1700000000000,
        replay_attempts: 0,
    }
}

fn no_cancel() -> tokio::sync::watch::Receiver<bool> {
    let (_tx, rx) = tokio::sync::watch::channel(false);
    rx
}

struct FailPublisher;
impl ReplayPublisher for FailPublisher {
    fn publish<'a>(
        &'a self,
        _record: &'a SpoolRecord,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Err("mock failure".into()) })
    }
}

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

struct RecordingPublisher {
    published: tokio::sync::Mutex<Vec<String>>,
}

impl RecordingPublisher {
    fn new() -> Self {
        Self {
            published: tokio::sync::Mutex::new(Vec::new()),
        }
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

// ============================================================================
// T038 Test 1: Retry duplicate suppression
// ============================================================================

#[test]
fn dedup_suppresses_duplicate_within_window() {
    let mut cache = DedupCache::new(DedupConfig {
        ttl: Duration::from_secs(60),
        max_entries: 100,
    });

    // First request is new
    assert!(matches!(cache.check("req-001"), DedupLookup::New));
    cache.insert_inflight("req-001");

    // Duplicate while in-flight
    assert!(matches!(cache.check("req-001"), DedupLookup::InFlight));

    // Mark terminal
    cache.mark_terminal("req-001", DedupTerminalStatus::Success, b"response".to_vec());

    // Duplicate after terminal — returns cached response
    match cache.check("req-001") {
        DedupLookup::Terminal { status, response_snapshot } => {
            assert_eq!(status, DedupTerminalStatus::Success);
            assert_eq!(response_snapshot, b"response");
        }
        other => panic!("expected Terminal, got {:?}", other),
    }

    // Different request ID is new
    assert!(matches!(cache.check("req-002"), DedupLookup::New));
}

#[test]
fn dedup_expired_entries_do_not_suppress() {
    let mut cache = DedupCache::new(DedupConfig {
        ttl: Duration::from_millis(0), // immediate expiry
        max_entries: 100,
    });

    cache.insert_inflight("req-001");
    cache.mark_terminal("req-001", DedupTerminalStatus::Success, b"data".to_vec());

    // Wait for expiry
    std::thread::sleep(Duration::from_millis(1));

    // Should be new again after expiry
    assert!(matches!(cache.check("req-001"), DedupLookup::New));
}

#[test]
fn dedup_error_responses_are_cached() {
    let mut cache = DedupCache::new(DedupConfig {
        ttl: Duration::from_secs(60),
        max_entries: 100,
    });

    cache.insert_inflight("req-err");
    cache.mark_terminal(
        "req-err",
        DedupTerminalStatus::Error {
            status: feos_proto::nats_control::ResponseStatus::InternalError,
            error_code: "HANDLER_FAILED".into(),
            error_message: "something broke".into(),
        },
        vec![],
    );

    match cache.check("req-err") {
        DedupLookup::Terminal { status, .. } => {
            assert!(matches!(status, DedupTerminalStatus::Error { .. }));
        }
        other => panic!("expected Terminal, got {:?}", other),
    }
}

#[test]
fn dedup_capacity_eviction() {
    let mut cache = DedupCache::new(DedupConfig {
        ttl: Duration::from_secs(60),
        max_entries: 3,
    });

    // Fill cache
    for i in 0..3 {
        let id = format!("req-{i}");
        cache.insert_inflight(&id);
    }

    assert_eq!(cache.len(), 3);

    // Insert 4th — oldest should be evicted
    cache.insert_inflight("req-3");
    assert_eq!(cache.len(), 3);
    assert!(matches!(cache.check("req-0"), DedupLookup::New)); // evicted
    assert!(matches!(cache.check("req-1"), DedupLookup::InFlight)); // still there
}

// ============================================================================
// T038 Test 2: Outage spooling and reconnect replay
// ============================================================================

#[tokio::test]
async fn spool_and_replay_roundtrip() {
    let dir = TempDir::new().unwrap();
    let config = SpoolConfig::new(dir.path().join("test.spool"), 10 * 1024 * 1024);

    // Phase 1: Simulate outage — write records to spool
    {
        let mut spool = DiskSpool::open(config.clone()).unwrap();
        for i in 0..10 {
            spool
                .append(&make_record(
                    &format!("feos.node-a.telemetry.logs.{i}"),
                    &[i as u8; 50],
                ))
                .unwrap();
        }
        assert_eq!(spool.records_written, 10);
    }

    // Phase 2: Simulate reconnect — replay all records
    let publisher = RecordingPublisher::new();
    let worker = ReplayWorker::with_defaults(config.clone());
    let result = worker.run(&publisher, no_cancel()).await.unwrap();

    assert_eq!(result.records_replayed, 10);
    assert_eq!(result.records_failed, 0);
    assert!(result.fully_drained);

    // Verify all subjects were published in order
    let subjects = publisher.published.lock().await;
    for i in 0..10 {
        assert_eq!(subjects[i], format!("feos.node-a.telemetry.logs.{i}"));
    }

    // Spool should be cleaned up after successful replay
    assert!(!config.path.exists());
}

// ============================================================================
// T038 Test 3: Spool overflow policy
// ============================================================================

#[test]
fn spool_overflow_rejects_and_counts() {
    let dir = TempDir::new().unwrap();
    let config = SpoolConfig::new(dir.path().join("overflow.spool"), 512); // small limit
    let mut spool = DiskSpool::open(config).unwrap();

    // Write records until overflow
    let mut written = 0;
    for i in 0..100 {
        let record = make_record(
            &format!("feos.node-a.control.vm.Method{i}"),
            &[0u8; 50],
        );
        match spool.append(&record) {
            Ok(()) => written += 1,
            Err(feos_nats::reliability::spool::SpoolError::Overflow { .. }) => break,
            Err(e) => panic!("unexpected error: {e}"),
        }
    }

    assert!(written > 0, "should have written at least one record");
    assert!(spool.overflow_count > 0, "should have overflow count > 0");
    assert!(spool.size() <= spool.max_bytes());
}

#[test]
fn spool_overflow_does_not_corrupt_existing_records() {
    let dir = TempDir::new().unwrap();
    let config = SpoolConfig::new(dir.path().join("safe.spool"), 512);
    let mut spool = DiskSpool::open(config.clone()).unwrap();

    // Write some records
    let record = make_record("first", b"data-first");
    spool.append(&record).unwrap();

    // Try to overflow
    let big = make_record("big", &[0u8; 1024]);
    let _ = spool.append(&big); // might fail

    // First record should still be readable
    let mut spool2 = DiskSpool::open(config).unwrap();
    let records = spool2.read_all().unwrap();
    assert!(!records.is_empty());
    assert_eq!(records[0].subject, "first");
}

// ============================================================================
// T038 Test 4: Restart with existing spool file
// ============================================================================

#[tokio::test]
async fn replay_from_existing_spool_on_restart() {
    let dir = TempDir::new().unwrap();
    let config = SpoolConfig::new(dir.path().join("persist.spool"), 10 * 1024 * 1024);

    // Simulate first run: write some records
    {
        let mut spool = DiskSpool::open(config.clone()).unwrap();
        for i in 0..5 {
            spool
                .append(&make_record(&format!("subj-{i}"), &[i as u8]))
                .unwrap();
        }
    }

    // Verify file exists on disk
    assert!(config.path.exists());

    // Simulate restart: open spool and replay
    let publisher = RecordingPublisher::new();
    let worker = ReplayWorker::with_defaults(config.clone());
    let result = worker.run(&publisher, no_cancel()).await.unwrap();

    assert_eq!(result.records_replayed, 5);
    assert!(result.fully_drained);

    // File should be cleaned up
    assert!(!config.path.exists());
}

#[tokio::test]
async fn replay_with_partial_failure_and_retry() {
    let dir = TempDir::new().unwrap();
    let config = SpoolConfig::new(dir.path().join("retry.spool"), 10 * 1024 * 1024);

    // Write records
    {
        let mut spool = DiskSpool::open(config.clone()).unwrap();
        spool.append(&make_record("subj-0", b"data")).unwrap();
    }

    // Publisher fails twice then succeeds
    let publisher = FailThenSucceedPublisher::new(2);
    let replay_config = ReplayConfig {
        max_retries: 5,
        initial_backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(1),
    };

    let worker = ReplayWorker::new(config.clone(), replay_config);
    let result = worker.run(&publisher, no_cancel()).await.unwrap();

    assert_eq!(result.records_replayed, 1);
    assert!(result.fully_drained);
}

#[tokio::test]
async fn replay_stops_on_first_failure_preserves_spool() {
    let dir = TempDir::new().unwrap();
    let config = SpoolConfig::new(dir.path().join("allfail.spool"), 10 * 1024 * 1024);

    // Write records
    {
        let mut spool = DiskSpool::open(config.clone()).unwrap();
        spool.append(&make_record("subj-0", b"data0")).unwrap();
        spool.append(&make_record("subj-1", b"data1")).unwrap();
    }

    let replay_config = ReplayConfig {
        max_retries: 1,
        initial_backoff: Duration::from_millis(1),
        max_backoff: Duration::from_millis(1),
    };

    let worker = ReplayWorker::new(config.clone(), replay_config);
    let result = worker.run(&FailPublisher, no_cancel()).await.unwrap();

    // Replay stops at first failure — only one record attempted
    assert_eq!(result.records_replayed, 0);
    assert_eq!(result.records_failed, 1);
    assert_eq!(result.records_remaining, 1);
    assert!(!result.fully_drained);
}

// ============================================================================
// T038 Test 5: Checkpoint persistence across restarts
// ============================================================================

#[test]
fn checkpoint_persists_across_restarts() {
    let dir = TempDir::new().unwrap();
    let spool_path = dir.path().join("ckpt.spool");

    // Save checkpoint
    let cp = ReplayCheckpoint {
        offset: 256,
        records_replayed: 10,
        updated_at_ms: 1700000000000,
    };
    cp.save(&spool_path).unwrap();

    // Load in a "new process"
    let loaded = ReplayCheckpoint::load(&spool_path).unwrap();
    assert_eq!(loaded.offset, 256);
    assert_eq!(loaded.records_replayed, 10);
}

// ============================================================================
// T038 Test 6: Endpoint idempotency classification
// ============================================================================

#[test]
fn endpoint_classification_read_only() {
    assert_eq!(classify_endpoint("vm", "GetVm"), EndpointMutability::ReadOnly);
    assert_eq!(classify_endpoint("vm", "ListVms"), EndpointMutability::ReadOnly);
    assert_eq!(classify_endpoint("host", "Hostname"), EndpointMutability::ReadOnly);
    assert_eq!(classify_endpoint("host", "GetMemory"), EndpointMutability::ReadOnly);
    assert_eq!(classify_endpoint("host", "GetCPUInfo"), EndpointMutability::ReadOnly);
    assert_eq!(classify_endpoint("host", "GetVersionInfo"), EndpointMutability::ReadOnly);
    assert_eq!(classify_endpoint("vm", "PingVm"), EndpointMutability::ReadOnly);
    assert_eq!(classify_endpoint("task", "Wait"), EndpointMutability::ReadOnly);
    assert_eq!(classify_endpoint("container", "ListContainers"), EndpointMutability::ReadOnly);
    assert_eq!(classify_endpoint("image", "ListImages"), EndpointMutability::ReadOnly);
}

#[test]
fn endpoint_classification_mutating() {
    assert_eq!(classify_endpoint("vm", "CreateVm"), EndpointMutability::Mutating);
    assert_eq!(classify_endpoint("vm", "StartVm"), EndpointMutability::Mutating);
    assert_eq!(classify_endpoint("vm", "AttachDisk"), EndpointMutability::Mutating);
    assert_eq!(classify_endpoint("vm", "AttachNic"), EndpointMutability::Mutating);
    assert_eq!(classify_endpoint("container", "CreateContainer"), EndpointMutability::Mutating);
    assert_eq!(classify_endpoint("container", "StartContainer"), EndpointMutability::Mutating);
    assert_eq!(classify_endpoint("image", "PullImage"), EndpointMutability::Mutating);
    assert_eq!(classify_endpoint("task", "Create"), EndpointMutability::Mutating);
    assert_eq!(classify_endpoint("task", "Start"), EndpointMutability::Mutating);
}

#[test]
fn endpoint_classification_idempotent_mutating() {
    assert_eq!(classify_endpoint("vm", "DeleteVm"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("vm", "ShutdownVm"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("vm", "PauseVm"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("vm", "ResumeVm"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("vm", "DetachDisk"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("vm", "DetachNic"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("container", "StopContainer"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("container", "DeleteContainer"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("host", "Shutdown"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("host", "Reboot"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("host", "UpgradeFeosBinary"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("image", "DeleteImage"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("task", "Kill"), EndpointMutability::IdempotentMutating);
    assert_eq!(classify_endpoint("task", "Delete"), EndpointMutability::IdempotentMutating);
}

// ============================================================================
// T038 Test 7: Spool file format integrity
// ============================================================================

#[test]
fn spool_binary_payload_integrity() {
    let dir = TempDir::new().unwrap();
    let config = SpoolConfig::new(dir.path().join("binary.spool"), 10 * 1024 * 1024);

    // Write records with various binary payloads
    {
        let mut spool = DiskSpool::open(config.clone()).unwrap();
        spool.append(&SpoolRecord {
            subject: "binary-test".to_string(),
            payload: (0..=255).collect(), // all possible byte values
            nats_msg_id: None,
            spooled_at_ms: 0,
            replay_attempts: 0,
        }).unwrap();

        spool.append(&SpoolRecord {
            subject: "empty-payload".to_string(),
            payload: vec![],
            nats_msg_id: None,
            spooled_at_ms: 0,
            replay_attempts: 0,
        }).unwrap();
    }

    // Reopen and verify
    let mut spool = DiskSpool::open(config).unwrap();
    let records = spool.read_all().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].payload, (0..=255).collect::<Vec<u8>>());
    assert_eq!(records[1].payload, Vec::<u8>::new());
}
