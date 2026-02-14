---
work_package_id: "WP01"
title: "Proto Definitions and Workspace Feature Scaffolding"
lane: "planned"
dependencies: []
subtasks: ["T001", "T002", "T003", "T004", "T005", "T006"]
history:
  - date: "2026-02-14"
    action: "created"
    agent: "claude"
---

# WP01: Proto Definitions and Workspace Feature Scaffolding

**Objective**: Create the NATS-specific proto files, set up the `feos-nats` crate skeleton, and wire Cargo feature gates across the workspace so that `cargo check --features nats` compiles cleanly.

**Implementation command**: `spec-kitty implement WP01`

## Context

FeOS is a multi-crate Rust workspace with 9 members. Proto files live in `proto/v1/` and are compiled by `feos-proto/build.rs` using `tonic-build`. This WP creates the foundation: two new proto files for NATS telemetry and control, a new `feos-nats` crate, and feature gates wired through the workspace.

**Key files to read first**:
- `Cargo.toml` (workspace root)
- `feos/Cargo.toml` (binary crate)
- `feos/proto/Cargo.toml`, `feos/proto/build.rs`, `feos/proto/src/lib.rs`

## Subtasks

### T001: Create `proto/v1/nats_telemetry.proto`

**Purpose**: Define the TelemetryEvent protobuf contract for all telemetry published over NATS.

**Steps**:
1. Copy the proto definition from `kitty-specs/001-optional-nats-telemetry-and-control/contracts/telemetry-v1.proto`
2. Place at `proto/v1/nats_telemetry.proto`
3. Package: `feos.nats.telemetry.v1`
4. Go option: `github.com/ironcore-dev/feos/go/feos-go/gen/feos/nats/telemetry/v1`

**Messages**: TelemetryEvent, TelemetryEventKind (enum), LogPayload, LifecyclePayload, AuditPayload, HealthPayload, BufferOverflowPayload

**Validation**: `protoc --proto_path=proto/v1 proto/v1/nats_telemetry.proto` compiles without errors.

### T002: Create `proto/v1/nats_control.proto`

**Purpose**: Define the ControlEnvelope, ControlResponse, StreamSetupResponse, and StreamItem for gRPC-over-NATS transport.

**Steps**:
1. Copy from `kitty-specs/001-optional-nats-telemetry-and-control/contracts/nats-control-v1.proto`
2. Place at `proto/v1/nats_control.proto`
3. Package: `feos.nats.control.v1`

**Messages**: ControlEnvelope, ControlResponse, StreamSetupResponse, StreamItem, ControlStatus (enum)

**Validation**: protoc compiles without errors.

### T003: Feature-gate proto compilation in `feos-proto`

**Purpose**: Only compile NATS protos when the `nats` feature is enabled.

**Steps**:
1. Edit `feos/proto/Cargo.toml`: add `[features]` section with `nats = []`
2. Edit `feos/proto/build.rs`:
   - Keep existing 5 proto compilations unchanged
   - Add a second `tonic_build::configure().compile_protos()` call gated on `#[cfg(feature = "nats")]`
   - This second call compiles `nats_telemetry.proto` and `nats_control.proto`
   - Use the same `proto_dir` and `protoc_arg`

**Example build.rs structure**:
```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_dir = "../../proto/v1";

    // Existing protos (always compiled)
    tonic_build::configure()
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_protos(
            &[
                format!("{proto_dir}/vm.proto"),
                format!("{proto_dir}/host.proto"),
                format!("{proto_dir}/image.proto"),
                format!("{proto_dir}/container.proto"),
                format!("{proto_dir}/task.proto"),
            ],
            &[proto_dir],
        )?;

    // NATS protos (feature-gated)
    #[cfg(feature = "nats")]
    tonic_build::configure()
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_protos(
            &[
                format!("{proto_dir}/nats_telemetry.proto"),
                format!("{proto_dir}/nats_control.proto"),
            ],
            &[proto_dir],
        )?;

    Ok(())
}
```

### T004: Conditional module declarations in `feos-proto/src/lib.rs`

**Purpose**: Expose generated NATS proto types only when feature is enabled.

**Steps**:
1. Add to `feos/proto/src/lib.rs`:
```rust
#[cfg(feature = "nats")]
pub mod nats_telemetry {
    tonic::include_proto!("feos.nats.telemetry.v1");
}

#[cfg(feature = "nats")]
pub mod nats_control {
    tonic::include_proto!("feos.nats.control.v1");
}
```

### T005: Create `feos-nats` crate scaffold

**Purpose**: Create the new crate that will hold all NATS-related logic.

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
feos-proto = { workspace = true, features = ["nats"] }
async-nats = "0.38"
tokio = { workspace = true }
prost = { workspace = true }
prost-types = { workspace = true }
log = { workspace = true }
chrono = { workspace = true }
anyhow = { workspace = true }
serde = { workspace = true }
uuid = { workspace = true }
toml = "0.8"
glob-match = "0.2"
```
3. Create `feos/nats/src/lib.rs` with placeholder module declarations:
```rust
pub mod config;
pub mod subjects;
pub mod replay_buffer;
pub mod connectivity;
pub mod telemetry;
pub mod otel_mapping;
pub mod control;
pub mod proxy;
pub mod streaming;
pub mod authz;
```
4. Create stub files for each module (empty `pub` structs or functions to make it compile)

### T006: Wire workspace and verify compilation

**Purpose**: Connect everything so `cargo check --features nats` passes.

**Steps**:
1. Edit root `Cargo.toml`:
   - Add `"feos/nats"` to `[workspace.members]`
   - Add `async-nats = "0.38"` to `[workspace.dependencies]`
   - Add `toml = "0.8"` to `[workspace.dependencies]`
   - Add `glob-match = "0.2"` to `[workspace.dependencies]`
2. Edit `feos/Cargo.toml`:
   - Add `feos-nats = { path = "nats", optional = true }` to `[dependencies]`
   - Add to `[features]`: `nats = ["dep:feos-nats", "feos-proto/nats"]`
3. Run `cargo check` (without features) — must pass with zero changes to existing behavior
4. Run `cargo check --features nats` — must pass with new crate compiled

## Definition of Done

- [ ] `proto/v1/nats_telemetry.proto` and `proto/v1/nats_control.proto` exist and compile
- [ ] `feos-proto` compiles existing protos without `nats` feature (no regression)
- [ ] `feos-proto` compiles NATS protos with `nats` feature
- [ ] `feos-nats` crate exists with stub modules
- [ ] `cargo check` passes without `--features nats`
- [ ] `cargo check --features nats` passes

## Risks

- **Proto compilation conflicts**: The two `tonic_build` calls might have issues with shared include paths. If so, combine into a single call with feature-gated file list.
- **Dependency version conflicts**: `async-nats` may pull in a conflicting version of `tokio` or `rustls`. Check dependency tree with `cargo tree --features nats`.
