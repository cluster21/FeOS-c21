---
work_package_id: WP02
title: Configuration and Subject Builder
lane: planned
dependencies: []
subtasks: [T007, T008, T009, T010, T011, T012]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP02: Configuration and Subject Builder

**Objective**: Implement the NATS backend configuration model with TOML deserialization, validation, and the SubjectBuilder that constructs all NATS subject strings from config values.

**Implementation command**: `spec-kitty implement WP02 --base WP01`

## Context

All NATS functionality is configured via a `[nats]` section in a TOML config file. The config drives everything: connection URLs, auth, TLS, subject prefix, node_id, buffer sizes. The SubjectBuilder is used by every other module to construct NATS subject strings.

**Reference**: `kitty-specs/001-optional-nats-telemetry-and-control/data-model.md` — Configuration Entities section.

## Subtasks

### T007: Implement `NatsBackendConfig`

**Purpose**: Top-level config struct for the NATS backend.

**File**: `feos/nats/src/config.rs`

**Steps**:
1. Define the struct with `#[derive(Debug, Clone, Deserialize)]`:
```rust
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct NatsBackendConfig {
    pub enabled: bool,
    pub servers: Vec<String>,
    pub subject_prefix: String,
    pub node_id: String,
    pub jetstream_stream: String,
    pub kv_bucket: String,
    pub replay_buffer_max_bytes: u64,
    pub auth: AuthConfig,
    pub tls: TlsConfig,
    pub authz: AuthzConfig,
}
```
2. Implement `Default` with sensible defaults:
   - `enabled: false`
   - `servers: vec![]`
   - `subject_prefix: "feos".to_string()`
   - `node_id`: call `gethostname()` or `"unknown".to_string()`
   - `jetstream_stream: "FEOS".to_string()`
   - `kv_bucket: "FEOS_STATE".to_string()`
   - `replay_buffer_max_bytes: 268_435_456` (256 MiB)
3. Add `pub fn load_from_file(path: &Path) -> Result<Self>` that reads TOML and deserializes
4. Add `pub fn load_from_str(s: &str) -> Result<Self>` for testing

### T008: Implement nested config structs

**Purpose**: Auth, TLS, and AuthZ configuration sub-structs.

**File**: `feos/nats/src/config.rs`

**Steps**:
1. `AuthConfig`:
```rust
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct AuthConfig {
    pub mode: AuthMode,
    pub nkey_seed_path: Option<PathBuf>,
    pub jwt_credentials_path: Option<PathBuf>,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum AuthMode {
    #[default]
    Disabled,
    Nkey,
    Jwt,
    Userpass,
}
```
2. `TlsConfig`:
```rust
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct TlsConfig {
    pub enabled: bool,
    pub ca_path: Option<PathBuf>,
    pub client_cert_path: Option<PathBuf>,
    pub client_key_path: Option<PathBuf>,
}
```
3. `AuthzConfig`:
```rust
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub struct AuthzConfig {
    pub mode: AuthzMode,
    pub policy_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum AuthzMode {
    #[default]
    Disabled,
    #[serde(rename = "principal_required")]
    PrincipalRequired,
    Policy,
}
```

### T009: Config validation

**Purpose**: Reject invalid config combinations at load time (FR-006).

**File**: `feos/nats/src/config.rs`

**Steps**:
1. Add `pub fn validate(&self) -> Result<()>` to `NatsBackendConfig`
2. Validation rules:
   - If `enabled` and `servers.is_empty()`: error "NATS enabled but no servers configured"
   - If `subject_prefix.is_empty()`: error
   - If `node_id.is_empty()` or contains chars other than `[a-zA-Z0-9._-]`: error
   - If `jetstream_stream.is_empty()`: error
   - If `replay_buffer_max_bytes == 0`: error
   - If `replay_buffer_max_bytes > 1_073_741_824` (1 GiB): error
   - If `auth.mode == Nkey` and `auth.nkey_seed_path.is_none()`: error
   - If `auth.mode == Jwt` and `auth.jwt_credentials_path.is_none()`: error
   - If `auth.mode == Userpass` and (`auth.username.is_none()` or `auth.password.is_none()`): error
   - If `tls.enabled` and `tls.ca_path.is_none()`: error
   - If `tls.client_cert_path.is_some()` and `tls.client_key_path.is_none()`: error
   - If `authz.mode == Policy` and `authz.policy_path.is_none()`: error
3. Call `validate()` inside `load_from_file()` after deserialization

### T010: CLI flag for config file

**Purpose**: Allow FeOS to load NATS config from a file path.

**File**: `feos/src/main.rs`

**Steps**:
1. Read current `main.rs` to understand the clap CLI structure
2. Add a `--config` flag (feature-gated with `#[cfg(feature = "nats")]`):
```rust
#[cfg(feature = "nats")]
#[arg(long, env = "FEOS_CONFIG")]
config: Option<std::path::PathBuf>,
```
3. If provided, load config and pass to `run_server()`
4. The `run_server()` signature will be modified in WP12; for now just parse and log

### T011: Implement `SubjectBuilder`

**Purpose**: Centralized subject string construction for all NATS subjects.

**File**: `feos/nats/src/subjects.rs`

**Steps**:
1. Define:
```rust
pub struct SubjectBuilder {
    prefix: String,
    node_id: String,
}
```
2. Constructor: `pub fn new(prefix: &str, node_id: &str) -> Self`
3. Telemetry subjects:
   - `pub fn telemetry_logs(&self) -> String` → `"{prefix}.{node_id}.telemetry.logs"`
   - `pub fn telemetry_lifecycle_vm(&self, vm_id: &str) -> String` → `"{prefix}.{node_id}.telemetry.lifecycle.vm.{vm_id}"`
   - `pub fn telemetry_lifecycle_container(&self, container_id: &str) -> String`
   - `pub fn telemetry_audit(&self) -> String`
   - `pub fn telemetry_health(&self) -> String`
4. Control subjects:
   - `pub fn control(&self, service: &str, rpc: &str) -> String` → `"{prefix}.{node_id}.control.{service}.{rpc}"`
5. Streaming subjects:
   - `pub fn stream(&self, correlation_id: &str) -> String` → `"{prefix}.{node_id}.stream.{correlation_id}"`
   - `pub fn stream_done(&self, correlation_id: &str) -> String`
6. Wildcard subjects:
   - `pub fn wildcard_telemetry(&self) -> String` → `"{prefix}.{node_id}.telemetry.>"`
   - `pub fn wildcard_control(&self) -> String` → `"{prefix}.{node_id}.control.>"`
   - `pub fn wildcard_all_nodes_telemetry(&self) -> String` → `"{prefix}.*.telemetry.>"`

### T012: Unit tests for SubjectBuilder

**Purpose**: Golden tests ensuring subject strings are stable.

**File**: `feos/nats/src/subjects.rs` (inline `#[cfg(test)]` module)

**Steps**:
1. Test with default prefix "feos" and node_id "node1":
   - `telemetry_logs()` == `"feos.node1.telemetry.logs"`
   - `control("vm", "create_vm")` == `"feos.node1.control.vm.create_vm"`
   - `stream("abc-123")` == `"feos.node1.stream.abc-123"`
2. Test with custom prefix "myorg.prod" and node_id "hypervisor-42"
3. Test wildcard subjects

## Definition of Done

- [ ] `NatsBackendConfig` deserializes from TOML with all fields and defaults
- [ ] Config validation rejects all invalid combinations listed in T009
- [ ] `--config` CLI flag is available when compiled with `nats` feature
- [ ] `SubjectBuilder` constructs all subject patterns correctly
- [ ] Golden tests pass for subject strings
- [ ] `cargo check --features nats` passes
