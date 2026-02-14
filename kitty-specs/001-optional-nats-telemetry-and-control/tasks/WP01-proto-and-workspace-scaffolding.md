---
work_package_id: WP01
title: Proto Definitions and Workspace Feature Scaffolding
lane: "doing"
dependencies: []
base_branch: master
base_commit: 2f8e0db9ee69cc731eb8db59f46a6f4a973b5fdc
created_at: '2026-02-14T02:33:32.656302+00:00'
subtasks: [T001, T002, T003, T004, T005, T006, T007, T008]
shell_pid: "3594144"
agent: "claude-opus"
history:
- date: '2026-02-14'
  action: created
  agent: claude
- date: '2026-02-14'
  action: updated
  agent: claude
  note: Restructured for otel/nats feature split
---

# WP01: Proto Definitions and Workspace Feature Scaffolding

**Objective**: Create the NATS proto files, set up `feos-otel` and `feos-nats` crate skeletons, and wire two Cargo features (`otel` and `nats`) across the workspace so that all three compilation modes pass: `cargo check`, `cargo check --features otel`, `cargo check --features nats`.

**Implementation command**: `spec-kitty implement WP01`

## Context

FeOS is a multi-crate Rust workspace with 9 members. Proto files live in `proto/v1/` and are compiled by `feos-proto/build.rs` using `tonic-build`. This WP creates the foundation for the entire feature: two new proto files, two new crates, and two feature flags wired through the workspace. The `nats` feature depends on `otel` (enabling nats automatically enables otel).

**Key files to read first**:
- `Cargo.toml` (workspace root — see `[workspace.members]` and `[workspace.dependencies]`)
- `feos/Cargo.toml` (binary crate — see `[features]` and `[dependencies]`)
- `feos/proto/Cargo.toml`, `feos/proto/build.rs`, `feos/proto/src/lib.rs`

## Subtasks

### T001: Create `proto/v1/nats_telemetry.proto`

**Purpose**: Define the TelemetryEvent protobuf contract for all telemetry. Used by both the standalone OTel layer and NATS transport.

**Steps**:
1. Copy the proto definition from `kitty-specs/001-optional-nats-telemetry-and-control/contracts/telemetry-v1.proto`
2. Place at `proto/v1/nats_telemetry.proto`
3. Verify the package is `feos.nats.telemetry.v1`
4. Verify the go_package option matches existing patterns: `github.com/ironcore-dev/feos/go/feos-go/gen/feos/nats/telemetry/v1`

**Messages**: TelemetryEvent, TelemetryEventKind (enum), LogPayload, LifecyclePayload, AuditPayload, HealthPayload, BufferOverflowPayload

**Validation**: `protoc --proto_path=proto/v1 proto/v1/nats_telemetry.proto` compiles without errors.

### T002: Create `proto/v1/nats_control.proto`

**Purpose**: Define the ControlEnvelope, ControlResponse, StreamSetupResponse, and StreamItem for gRPC-over-NATS transport.

**Steps**:
1. Copy from `kitty-specs/001-optional-nats-telemetry-and-control/contracts/nats-control-v1.proto`
2. Place at `proto/v1/nats_control.proto`
3. Verify the package is `feos.nats.control.v1`

**Messages**: ControlEnvelope, ControlResponse, StreamSetupResponse, StreamItem, ControlStatus (enum)

**Validation**: `protoc --proto_path=proto/v1 proto/v1/nats_control.proto` compiles without errors.

### T003: Feature-gate proto compilation in `feos-proto`

**Purpose**: Compile telemetry proto when `otel` feature is enabled, control proto when `nats` feature is enabled.

**Steps**:
1. Edit `feos/proto/Cargo.toml`: add `[features]` section with `otel = []` and `nats = []`
2. Edit `feos/proto/build.rs`:
   - Keep existing 5 proto compilations unchanged
   - Add `nats_telemetry.proto` compilation gated behind `otel` feature
   - Add `nats_control.proto` compilation gated behind `nats` feature

**Example build.rs additions** (after existing protos):
```rust
// Telemetry proto — gated on otel feature
#[cfg(feature = "otel")]
tonic_build::configure()
    .protoc_arg("--experimental_allow_proto3_optional")
    .compile_protos(
        &[format!("{proto_dir}/nats_telemetry.proto")],
        &[proto_dir],
    )?;

// Control proto — gated on nats feature
#[cfg(feature = "nats")]
tonic_build::configure()
    .protoc_arg("--experimental_allow_proto3_optional")
    .compile_protos(
        &[format!("{proto_dir}/nats_control.proto")],
        &[proto_dir],
    )?;
```

### T004: Conditional module declarations in `feos-proto/src/lib.rs`

**Purpose**: Expose generated proto types based on feature flags.

**Steps**:
Add to `feos/proto/src/lib.rs`:
```rust
#[cfg(feature = "otel")]
pub mod nats_telemetry {
    tonic::include_proto!("feos.nats.telemetry.v1");
}

#[cfg(feature = "nats")]
pub mod nats_control {
    tonic::include_proto!("feos.nats.control.v1");
}
```

### T005: Create `feos-otel` crate scaffold

**Purpose**: Create the standalone OTel observability crate. Zero async-nats dependencies.

**Steps**:
1. Create directory `feos/otel/`
2. Create `feos/otel/Cargo.toml`:
```toml
[package]
name = "feos-otel"
version.workspace = true
edition.workspace = true

[lints]
workspace = true

[dependencies]
feos-proto = { workspace = true, features = ["otel"] }
prost = { workspace = true }
prost-types = { workspace = true }
tokio = { workspace = true }
log = { workspace = true }
chrono = { workspace = true }
uuid = { workspace = true }
serde = { workspace = true }
serde_json = { workspace = true }
anyhow = { workspace = true }
async-trait = { workspace = true }
```
3. Create `feos/otel/src/lib.rs` with placeholder modules:
```rust
pub mod attributes;
pub mod config;
pub mod consumer;
pub mod events;
pub mod exporter;
pub mod sender;
pub mod stdout;
```
4. Create stub files for each module (empty file or minimal `// TODO` content to compile)

### T006: Create `feos-nats` crate scaffold

**Purpose**: Create the NATS transport crate. Depends on `feos-otel`.

**Steps**:
1. Create directory `feos/nats/`
2. Create `feos/nats/Cargo.toml`:
```toml
[package]
name = "feos-nats"
version.workspace = true
edition.workspace = true

[lints]
workspace = true

[dependencies]
feos-otel = { path = "../otel" }
feos-proto = { workspace = true, features = ["otel", "nats"] }
async-nats = { workspace = true }
tokio = { workspace = true }
prost = { workspace = true }
prost-types = { workspace = true }
log = { workspace = true }
chrono = { workspace = true }
anyhow = { workspace = true }
serde = { workspace = true }
uuid = { workspace = true }
toml = { workspace = true }
glob-match = { workspace = true }
async-trait = { workspace = true }
```
3. Create `feos/nats/src/lib.rs` with placeholder modules:
```rust
pub mod authz;
pub mod config;
pub mod connectivity;
pub mod control;
pub mod nats_exporter;
pub mod proxy;
pub mod replay_buffer;
pub mod streaming;
pub mod subjects;
```
4. Create stub files for each module

### T007: Wire workspace and features

**Steps**:
1. Edit root `Cargo.toml` — add to `[workspace.members]`:
   - `"feos/otel"`
   - `"feos/nats"`
2. Add to `[workspace.dependencies]` (check existing entries, only add missing ones):
   - `async-nats = "0.38"`
   - `serde_json = "1"`
   - `async-trait = "0.1"`
   - `toml = "0.8"`
   - `glob-match = "0.2"`
3. Edit `feos/Cargo.toml`:
   - Add to `[dependencies]`:
     - `feos-otel = { path = "otel", optional = true }`
     - `feos-nats = { path = "nats", optional = true }`
   - Add to `[features]`:
     - `otel = ["dep:feos-otel", "feos-proto/otel"]`
     - `nats = ["otel", "dep:feos-nats", "feos-proto/nats"]`

### T008: Verify compilation

**Steps**:
1. `cargo check` — no features, must pass with zero changes to existing behavior
2. `cargo check --features otel` — must compile feos-otel + telemetry proto
3. `cargo check --features nats` — must compile both crates + both protos
4. Verify `cargo tree --features nats` shows no unexpected dependency conflicts

## Definition of Done

- [ ] `proto/v1/nats_telemetry.proto` and `proto/v1/nats_control.proto` exist and compile
- [ ] `feos-proto` compiles existing protos without features (no regression)
- [ ] `feos-otel` crate exists with stub modules
- [ ] `feos-nats` crate exists with stub modules, depends on feos-otel
- [ ] `nats` feature automatically enables `otel`
- [ ] `cargo check` (no features), `cargo check --features otel`, and `cargo check --features nats` all pass

## Risks

- **Proto compilation conflicts**: Multiple `tonic_build` calls might have issues with shared include paths. If so, combine into a single call with feature-gated file lists.
- **Dependency version conflicts**: `async-nats` may pull in conflicting versions of `tokio` or `rustls`. Check with `cargo tree --features nats -d` (duplicates only).
- **Workspace dependency resolution**: Some workspace deps (serde_json, uuid) may already exist — check before adding duplicates.

## Activity Log

- 2026-02-14T02:33:32Z – claude-opus – shell_pid=3594144 – lane=doing – Assigned agent via workflow command
