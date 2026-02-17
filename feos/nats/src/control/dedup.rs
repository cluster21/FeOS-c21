// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Transport-level duplicate suppression keyed by `request_id`.
//!
//! Maintains a bounded in-memory cache of recent request results. When a
//! duplicate request arrives within the TTL window, the cached terminal
//! response is returned immediately without re-dispatching.
//!
//! ## Design decisions
//!
//! - **TTL-based expiration**: entries expire after a configurable window
//!   (default: 120 seconds, matching the JetStream dedup window).
//! - **Bounded capacity**: cache is capped at `max_entries` (default: 10_000).
//!   When full, the oldest entry is evicted regardless of TTL.
//! - **Response snapshot**: for terminal (completed) requests, the serialized
//!   response bytes are stored so duplicate retries can replay the prior answer.

use feos_proto::nats_control::ResponseStatus;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Default TTL for dedup cache entries.
pub const DEFAULT_DEDUP_TTL_SECS: u64 = 120;

/// Default max entries in the dedup cache.
pub const DEFAULT_DEDUP_MAX_ENTRIES: usize = 10_000;

/// Terminal status of a completed request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DedupTerminalStatus {
    /// Request completed successfully.
    Success,
    /// Request completed with an error.
    Error {
        status: ResponseStatus,
        error_code: String,
        error_message: String,
    },
}

/// A cached dedup record for a previously-seen request.
#[derive(Debug, Clone)]
pub struct DedupRecord {
    /// The request_id that identifies this request.
    pub request_id: String,
    /// When this record was first inserted.
    pub created_at: Instant,
    /// When this record expires (created_at + ttl).
    pub expires_at: Instant,
    /// Terminal status of the request (None if still in-flight).
    pub terminal_status: Option<DedupTerminalStatus>,
    /// Serialized response payload snapshot (empty if still in-flight or no payload).
    pub response_snapshot: Vec<u8>,
}

impl DedupRecord {
    /// Check if this record has expired.
    pub fn is_expired(&self) -> bool {
        Instant::now() >= self.expires_at
    }

    /// Check if this record has a terminal (completed) result.
    pub fn is_terminal(&self) -> bool {
        self.terminal_status.is_some()
    }
}

/// Configuration for the dedup cache.
#[derive(Debug, Clone)]
pub struct DedupConfig {
    /// Time-to-live for cache entries.
    pub ttl: Duration,
    /// Maximum number of entries in the cache.
    pub max_entries: usize,
}

impl Default for DedupConfig {
    fn default() -> Self {
        Self {
            ttl: Duration::from_secs(DEFAULT_DEDUP_TTL_SECS),
            max_entries: DEFAULT_DEDUP_MAX_ENTRIES,
        }
    }
}

/// Result of a dedup lookup.
#[derive(Debug, Clone)]
pub enum DedupLookup {
    /// Request ID not seen before (or expired). Proceed with dispatch.
    New,
    /// Duplicate detected; request is still in-flight (no terminal result yet).
    InFlight,
    /// Duplicate detected with a terminal result available for replay.
    Terminal {
        status: DedupTerminalStatus,
        response_snapshot: Vec<u8>,
    },
}

/// Bounded, TTL-based dedup cache.
///
/// Thread-safety: this struct is NOT internally synchronized. Callers must
/// wrap it in a `Mutex` or `RwLock` for concurrent access (the ingress
/// pipeline uses `tokio::sync::Mutex`).
pub struct DedupCache {
    /// Map from request_id to record.
    entries: HashMap<String, DedupRecord>,
    /// Insertion-ordered queue for eviction (oldest first).
    insertion_order: VecDeque<String>,
    /// Configuration.
    config: DedupConfig,
    /// Counter: total duplicate hits.
    pub hits: u64,
    /// Counter: total new (non-duplicate) inserts.
    pub inserts: u64,
    /// Counter: total evictions (capacity or TTL).
    pub evictions: u64,
}

impl DedupCache {
    /// Create a new dedup cache with the given configuration.
    pub fn new(config: DedupConfig) -> Self {
        Self {
            entries: HashMap::new(),
            insertion_order: VecDeque::new(),
            config,
            hits: 0,
            inserts: 0,
            evictions: 0,
        }
    }

    /// Create a dedup cache with default configuration.
    pub fn with_defaults() -> Self {
        Self::new(DedupConfig::default())
    }

    /// Look up a request_id in the cache.
    ///
    /// - Returns `DedupLookup::New` if the ID is not present or has expired.
    /// - Returns `DedupLookup::InFlight` if the ID is present but has no terminal result.
    /// - Returns `DedupLookup::Terminal` if the ID is present with a cached response.
    ///
    /// Expired entries are cleaned up lazily during lookup.
    pub fn check(&mut self, request_id: &str) -> DedupLookup {
        // Lazy expiration: remove if expired
        if let Some(record) = self.entries.get(request_id) {
            if record.is_expired() {
                self.remove(request_id);
                return DedupLookup::New;
            }

            self.hits += 1;

            if let Some(ref status) = record.terminal_status {
                DedupLookup::Terminal {
                    status: status.clone(),
                    response_snapshot: record.response_snapshot.clone(),
                }
            } else {
                DedupLookup::InFlight
            }
        } else {
            DedupLookup::New
        }
    }

    /// Insert a new in-flight record for the given request_id.
    ///
    /// If the cache is at capacity, the oldest entry is evicted first.
    /// If the request_id already exists, this is a no-op.
    pub fn insert_inflight(&mut self, request_id: &str) {
        if self.entries.contains_key(request_id) {
            return;
        }

        // Evict oldest if at capacity
        self.evict_if_needed();

        let now = Instant::now();
        let record = DedupRecord {
            request_id: request_id.to_string(),
            created_at: now,
            expires_at: now + self.config.ttl,
            terminal_status: None,
            response_snapshot: Vec::new(),
        };

        self.entries.insert(request_id.to_string(), record);
        self.insertion_order.push_back(request_id.to_string());
        self.inserts += 1;
    }

    /// Mark an existing record as terminal with the given status and response snapshot.
    ///
    /// If the request_id is not present (e.g., already expired/evicted), this is a no-op.
    pub fn mark_terminal(
        &mut self,
        request_id: &str,
        status: DedupTerminalStatus,
        response_snapshot: Vec<u8>,
    ) {
        if let Some(record) = self.entries.get_mut(request_id) {
            record.terminal_status = Some(status);
            record.response_snapshot = response_snapshot;
        }
    }

    /// Remove a specific entry from the cache.
    fn remove(&mut self, request_id: &str) {
        if self.entries.remove(request_id).is_some() {
            self.insertion_order.retain(|id| id != request_id);
            self.evictions += 1;
        }
    }

    /// Evict entries if the cache is at or over capacity.
    fn evict_if_needed(&mut self) {
        // First, try to evict expired entries from the front
        while self.entries.len() >= self.config.max_entries {
            if let Some(oldest_id) = self.insertion_order.pop_front() {
                if self.entries.remove(&oldest_id).is_some() {
                    self.evictions += 1;
                }
            } else {
                break;
            }
        }
    }

    /// Purge all expired entries. Can be called periodically for hygiene.
    pub fn purge_expired(&mut self) {
        let now = Instant::now();
        let expired_ids: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, r)| now >= r.expires_at)
            .map(|(id, _)| id.clone())
            .collect();

        for id in &expired_ids {
            self.entries.remove(id);
            self.evictions += 1;
        }

        self.insertion_order.retain(|id| !expired_ids.contains(id));
    }

    /// Return the number of entries currently in the cache.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Return true if the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Return the configured TTL.
    pub fn ttl(&self) -> Duration {
        self.config.ttl
    }

    /// Return the configured max entries.
    pub fn max_entries(&self) -> usize {
        self.config.max_entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn small_cache() -> DedupCache {
        DedupCache::new(DedupConfig {
            ttl: Duration::from_secs(60),
            max_entries: 3,
        })
    }

    // --- Basic lookup tests ---

    #[test]
    fn new_request_returns_new() {
        let mut cache = small_cache();
        assert!(matches!(cache.check("req-1"), DedupLookup::New));
    }

    #[test]
    fn inflight_duplicate_detected() {
        let mut cache = small_cache();
        cache.insert_inflight("req-1");
        assert!(matches!(cache.check("req-1"), DedupLookup::InFlight));
    }

    #[test]
    fn terminal_duplicate_returns_snapshot() {
        let mut cache = small_cache();
        cache.insert_inflight("req-1");
        cache.mark_terminal(
            "req-1",
            DedupTerminalStatus::Success,
            b"response-data".to_vec(),
        );

        match cache.check("req-1") {
            DedupLookup::Terminal {
                status,
                response_snapshot,
            } => {
                assert_eq!(status, DedupTerminalStatus::Success);
                assert_eq!(response_snapshot, b"response-data");
            }
            other => panic!("expected Terminal, got {:?}", other),
        }
    }

    #[test]
    fn terminal_error_duplicate_returns_error_info() {
        let mut cache = small_cache();
        cache.insert_inflight("req-err");
        cache.mark_terminal(
            "req-err",
            DedupTerminalStatus::Error {
                status: ResponseStatus::InternalError,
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

    // --- Capacity eviction ---

    #[test]
    fn oldest_evicted_at_capacity() {
        let mut cache = small_cache(); // max 3
        cache.insert_inflight("req-1");
        cache.insert_inflight("req-2");
        cache.insert_inflight("req-3");
        assert_eq!(cache.len(), 3);

        // Inserting a 4th should evict req-1
        cache.insert_inflight("req-4");
        assert_eq!(cache.len(), 3);
        assert!(matches!(cache.check("req-1"), DedupLookup::New));
        assert!(matches!(cache.check("req-2"), DedupLookup::InFlight));
    }

    // --- TTL expiration ---

    #[test]
    fn expired_entry_returns_new() {
        let mut cache = DedupCache::new(DedupConfig {
            ttl: Duration::from_millis(0), // immediate expiry
            max_entries: 10,
        });
        cache.insert_inflight("req-1");
        // The entry should be expired immediately
        std::thread::sleep(Duration::from_millis(1));
        assert!(matches!(cache.check("req-1"), DedupLookup::New));
    }

    #[test]
    fn purge_expired_removes_old_entries() {
        let mut cache = DedupCache::new(DedupConfig {
            ttl: Duration::from_millis(0),
            max_entries: 10,
        });
        cache.insert_inflight("req-1");
        cache.insert_inflight("req-2");
        std::thread::sleep(Duration::from_millis(1));
        cache.purge_expired();
        assert_eq!(cache.len(), 0);
    }

    // --- Idempotent insert ---

    #[test]
    fn duplicate_insert_is_noop() {
        let mut cache = small_cache();
        cache.insert_inflight("req-1");
        cache.insert_inflight("req-1"); // should not increase count
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.inserts, 1);
    }

    // --- mark_terminal on missing key ---

    #[test]
    fn mark_terminal_on_missing_key_is_noop() {
        let mut cache = small_cache();
        cache.mark_terminal("nonexistent", DedupTerminalStatus::Success, vec![]);
        assert_eq!(cache.len(), 0);
    }

    // --- Counters ---

    #[test]
    fn counters_track_operations() {
        let mut cache = small_cache();

        cache.insert_inflight("req-1");
        assert_eq!(cache.inserts, 1);
        assert_eq!(cache.hits, 0);

        cache.check("req-1");
        assert_eq!(cache.hits, 1);

        cache.check("req-nonexistent");
        assert_eq!(cache.hits, 1); // no hit for new request

        cache.insert_inflight("req-2");
        cache.insert_inflight("req-3");
        cache.insert_inflight("req-4"); // evicts req-1
        assert!(cache.evictions >= 1);
    }

    // --- Config defaults ---

    #[test]
    fn default_config_values() {
        let config = DedupConfig::default();
        assert_eq!(config.ttl, Duration::from_secs(120));
        assert_eq!(config.max_entries, 10_000);
    }

    #[test]
    fn cache_accessors() {
        let cache = DedupCache::with_defaults();
        assert_eq!(cache.ttl(), Duration::from_secs(120));
        assert_eq!(cache.max_entries(), 10_000);
        assert!(cache.is_empty());
        assert_eq!(cache.len(), 0);
    }

    // --- DedupRecord methods ---

    #[test]
    fn record_is_terminal() {
        let mut record = DedupRecord {
            request_id: "r1".into(),
            created_at: Instant::now(),
            expires_at: Instant::now() + Duration::from_secs(60),
            terminal_status: None,
            response_snapshot: vec![],
        };
        assert!(!record.is_terminal());
        record.terminal_status = Some(DedupTerminalStatus::Success);
        assert!(record.is_terminal());
    }

    #[test]
    fn record_expiry() {
        let record = DedupRecord {
            request_id: "r1".into(),
            created_at: Instant::now(),
            expires_at: Instant::now() - Duration::from_secs(1), // already expired
            terminal_status: None,
            response_snapshot: vec![],
        };
        assert!(record.is_expired());

        let record = DedupRecord {
            request_id: "r2".into(),
            created_at: Instant::now(),
            expires_at: Instant::now() + Duration::from_secs(60),
            terminal_status: None,
            response_snapshot: vec![],
        };
        assert!(!record.is_expired());
    }
}
