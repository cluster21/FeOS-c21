---
work_package_id: WP05
title: NATS Configuration, Subject Builder, and Replay Buffer
lane: planned
dependencies: []
subtasks: [T024, T025, T026, T027, T028, T029, T030, T031]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP05: NATS Configuration, Subject Builder, and Replay Buffer

**Objective**: Implement the NATS backend configuration (`[nats]` TOML section), the `SubjectBuilder` that constructs all NATS subject strings, and the bounded in-memory `ReplayBuffer` for outage resilience. These are the foundational building blocks for all NATS functionality.

**Implementation command**: `spec-kitty implement WP05 --base WP01`

## Context

This WP can run **in parallel** with the OTel track (WP02-WP04) since it has no OTel dependencies — only WP01's crate scaffold is needed. The config, subjects, and replay buffer are used by every downstream NATS work package.

**Key files**:
- `feos/nats/src/lib.rs` — module declarations from WP01
- `kitty-specs/001-optional-nats-telemetry-and-control/data-model.md` — NatsBackendConfig, SubjectBuilder, ReplayBuffer entities
- `kitty-specs/001-optional-nats-telemetry-and-control/contracts/README.md` — full subject mapping table

## Subtasks

### T024: Implement `NatsBackendConfig`

**File**: `feos/nats/src/config.rs`

**Steps**:
```rust
#[derive(Debug, Clone, Deserialize)]
pub struct NatsBackendConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub servers: Vec<String>,
    #[serde(default = "default_prefix")]
    pub subject_prefix: String,
    #[serde(default = "default_node_id")]
    pub node_id: String,
    #[serde(default = "default_stream")]
    pub jetstream_stream: String,
    #[serde(default = "default_replay_max")]
    pub replay_buffer_max_bytes: u64,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(default)]
    pub authz: AuthzConfig,
}
```

Defaults: `subject_prefix="feos"`, `node_id=hostname()`, `jetstream_stream="FEOS"`, `replay_buffer_max_bytes=268435456` (256 MiB).

For `node_id` default, use `gethostname::gethostname()` or `hostname::get()` — check what's available in the workspace. Fall back to `"unknown"` if hostname retrieval fails.

### T025: Implement nested config structs

**File**: `feos/nats/src/config.rs`

**Steps**:
```rust
#[derive(Debug, Clone, Default, Deserialize)]
pub struct AuthConfig {
    #[serde(default)]
    pub mode: AuthMode,
    pub nkey_seed_path: Option<PathBuf>,
    pub jwt_credentials_path: Option<PathBuf>,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthMode { #[default] Disabled, Nkey, Jwt, Userpass }

#[derive(Debug, Clone, Default, Deserialize)]
pub struct TlsConfig {
    #[serde(default)]
    pub enabled: bool,
    pub ca_path: Option<PathBuf>,
    pub client_cert_path: Option<PathBuf>,
    pub client_key_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct AuthzConfig {
    #[serde(default)]
    pub mode: AuthzMode,
    pub policy_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthzMode { #[default] Disabled, PrincipalRequired, Policy }
```

### T026: Implement config validation

**File**: `feos/nats/src/config.rs`

**Steps**:
```rust
impl NatsBackendConfig {
    pub fn validate(&self) -> Result<(), Vec<String>> {
        let mut errors = Vec::new();
        if self.enabled && self.servers.is_empty() {
            errors.push("nats.servers must not be empty when enabled".into());
        }
        if self.subject_prefix.is_empty() {
            errors.push("nats.subject_prefix must not be empty".into());
        }
        if self.node_id.is_empty() {
            errors.push("nats.node_id must not be empty".into());
        }
        if self.replay_buffer_max_bytes == 0 {
            errors.push("nats.replay_buffer_max_bytes must be > 0".into());
        }
        if self.replay_buffer_max_bytes > 1_073_741_824 {
            errors.push("nats.replay_buffer_max_bytes must be <= 1 GiB".into());
        }
        // Auth mode validation
        match self.auth.mode {
            AuthMode::Nkey if self.auth.nkey_seed_path.is_none() =>
                errors.push("nats.auth.nkey_seed_path required for nkey mode".into()),
            AuthMode::Jwt if self.auth.jwt_credentials_path.is_none() =>
                errors.push("nats.auth.jwt_credentials_path required for jwt mode".into()),
            AuthMode::Userpass if self.auth.username.is_none() || self.auth.password.is_none() =>
                errors.push("nats.auth.username and password required for userpass mode".into()),
            _ => {}
        }
        // TLS validation
        if self.tls.enabled && self.tls.ca_path.is_none() {
            errors.push("nats.tls.ca_path required when TLS enabled".into());
        }
        if self.tls.client_cert_path.is_some() != self.tls.client_key_path.is_some() {
            errors.push("nats.tls: client_cert_path and client_key_path must both be set or both absent".into());
        }
        // Authz validation
        if matches!(self.authz.mode, AuthzMode::Policy) && self.authz.policy_path.is_none() {
            errors.push("nats.authz.policy_path required for policy mode".into());
        }
        if errors.is_empty() { Ok(()) } else { Err(errors) }
    }
}
```

### T027: Implement `SubjectBuilder`

**File**: `feos/nats/src/subjects.rs`

**Steps**:
```rust
pub struct SubjectBuilder {
    prefix: String,
    node_id: String,
}

impl SubjectBuilder {
    pub fn new(prefix: &str, node_id: &str) -> Self {
        Self { prefix: prefix.to_string(), node_id: node_id.to_string() }
    }

    // Telemetry subjects
    pub fn telemetry_logs(&self) -> String {
        format!("{}.{}.telemetry.logs", self.prefix, self.node_id)
    }
    pub fn telemetry_lifecycle_vm(&self, vm_id: &str) -> String {
        format!("{}.{}.telemetry.lifecycle.vm.{vm_id}", self.prefix, self.node_id)
    }
    pub fn telemetry_lifecycle_container(&self, container_id: &str) -> String {
        format!("{}.{}.telemetry.lifecycle.container.{container_id}", self.prefix, self.node_id)
    }
    pub fn telemetry_audit(&self) -> String {
        format!("{}.{}.telemetry.audit", self.prefix, self.node_id)
    }
    pub fn telemetry_health(&self) -> String {
        format!("{}.{}.telemetry.health", self.prefix, self.node_id)
    }

    // Control subjects
    pub fn control(&self, service: &str, rpc: &str) -> String {
        format!("{}.{}.control.{service}.{rpc}", self.prefix, self.node_id)
    }

    // Streaming subjects
    pub fn stream(&self, correlation_id: &str) -> String {
        format!("{}.{}.stream.{correlation_id}", self.prefix, self.node_id)
    }

    // Wildcards for subscriptions
    pub fn wildcard_all_telemetry(&self) -> String {
        format!("{}.{}.telemetry.>", self.prefix, self.node_id)
    }
    pub fn wildcard_all_nodes_telemetry(&self) -> String {
        format!("{}.*.telemetry.>", self.prefix)
    }
    pub fn wildcard_control(&self, service: &str) -> String {
        format!("{}.{}.control.{service}.>", self.prefix, self.node_id)
    }
}
```

### T028: Implement `ReplayBuffer`

**File**: `feos/nats/src/replay_buffer.rs`

**Steps**:
```rust
use std::collections::VecDeque;
use chrono::{DateTime, Utc};

pub struct BufferedEvent {
    pub subject: String,
    pub data: Vec<u8>,      // pre-serialized protobuf bytes
    pub timestamp: DateTime<Utc>,
}

pub struct ReplayBuffer {
    buffer: VecDeque<BufferedEvent>,
    current_bytes: u64,
    max_bytes: u64,
    overflow_count: u64,  // total events evicted since startup
}

impl ReplayBuffer {
    pub fn new(max_bytes: u64) -> Self { /* ... */ }

    /// Push a new event. Returns number of events evicted (0 if no overflow).
    pub fn push(&mut self, event: BufferedEvent) -> u64 {
        let event_size = (event.data.len() + event.subject.len()) as u64;
        let mut evicted = 0u64;
        while self.current_bytes + event_size > self.max_bytes && !self.buffer.is_empty() {
            if let Some(old) = self.buffer.pop_front() {
                self.current_bytes -= (old.data.len() + old.subject.len()) as u64;
                evicted += 1;
            }
        }
        self.overflow_count += evicted;
        self.current_bytes += event_size;
        self.buffer.push_back(event);
        evicted
    }

    /// Drain up to `n` events from the front for replay.
    pub fn drain_batch(&mut self, n: usize) -> Vec<BufferedEvent> {
        let count = n.min(self.buffer.len());
        let batch: Vec<_> = self.buffer.drain(..count).collect();
        for event in &batch {
            self.current_bytes -= (event.data.len() + event.subject.len()) as u64;
        }
        batch
    }

    /// Requeue events at the front (for retry after partial replay failure).
    pub fn requeue_front(&mut self, events: Vec<BufferedEvent>) {
        for event in events.into_iter().rev() {
            self.current_bytes += (event.data.len() + event.subject.len()) as u64;
            self.buffer.push_front(event);
        }
    }

    pub fn len(&self) -> usize { self.buffer.len() }
    pub fn is_empty(&self) -> bool { self.buffer.is_empty() }
    pub fn current_bytes(&self) -> u64 { self.current_bytes }
    pub fn overflow_count(&self) -> u64 { self.overflow_count }
}
```

### T029: Unit tests for SubjectBuilder

**File**: `feos/nats/src/subjects.rs` (tests module)

**Steps** — golden tests:
1. `test_telemetry_logs` — `SubjectBuilder::new("feos", "node1").telemetry_logs()` == `"feos.node1.telemetry.logs"`
2. `test_telemetry_lifecycle_vm` — `...telemetry_lifecycle_vm("vm-abc")` == `"feos.node1.telemetry.lifecycle.vm.vm-abc"`
3. `test_control` — `...control("vm", "create_vm")` == `"feos.node1.control.vm.create_vm"`
4. `test_stream` — `...stream("corr-123")` == `"feos.node1.stream.corr-123"`
5. `test_custom_prefix` — `SubjectBuilder::new("myapp", "host-2")` prefixes correctly
6. `test_wildcard_all_nodes` — `...wildcard_all_nodes_telemetry()` == `"feos.*.telemetry.>"`

### T030: Unit tests for ReplayBuffer

**File**: `feos/nats/src/replay_buffer.rs` (tests module)

**Steps**:
1. `test_push_and_drain` — push 3 events, drain_batch(2), verify 2 returned, 1 remaining
2. `test_fifo_eviction` — buffer with max 100 bytes, push events until eviction, verify oldest evicted first
3. `test_requeue_front` — drain 2 events, requeue them, drain again, verify same order
4. `test_overflow_count` — push until overflow, verify overflow_count increments correctly
5. `test_empty_buffer` — drain_batch on empty buffer returns empty vec
6. `test_current_bytes_tracking` — push/drain, verify current_bytes stays accurate

### T031: Unit tests for NatsBackendConfig

**File**: `feos/nats/src/config.rs` (tests module)

**Steps**:
1. `test_valid_minimal` — `enabled=true, servers=["nats://localhost:4222"]` validates OK
2. `test_disabled_no_servers` — `enabled=false, servers=[]` validates OK (disabled doesn't need servers)
3. `test_enabled_no_servers` — fails validation
4. `test_empty_prefix` — fails validation
5. `test_replay_buffer_too_large` — `replay_buffer_max_bytes = 2 GiB` fails
6. `test_auth_nkey_missing_path` — `auth.mode=nkey` without `nkey_seed_path` fails
7. `test_toml_deserialization` — full TOML round-trip with all sections

## Definition of Done

- [ ] `NatsBackendConfig` deserializes from TOML with correct defaults (prefix="feos", stream="FEOS", buffer=256MiB)
- [ ] Config validation catches all invalid combinations per FR-006
- [ ] `SubjectBuilder` produces correct subjects matching contracts/README.md
- [ ] `ReplayBuffer` correctly implements FIFO eviction, drain, and requeue
- [ ] All unit tests pass
- [ ] `cargo check --features nats` passes

## Risks

- **Hostname retrieval**: Getting the default node_id from hostname may require a crate dependency (`gethostname` or `hostname`). Check workspace deps first. If unavailable, use `"unknown"` as fallback.
- **Buffer size accounting**: The byte tracking in ReplayBuffer uses `data.len() + subject.len()`. This doesn't account for struct overhead — acceptable for approximate sizing.
