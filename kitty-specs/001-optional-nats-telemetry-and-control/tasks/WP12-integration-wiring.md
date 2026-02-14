---
work_package_id: WP12
title: Integration Wiring in lib.rs and Feature Gate Verification
lane: planned
dependencies: []
subtasks: [T061, T062, T063, T064, T065, T066]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP12: Integration Wiring in lib.rs and Feature Gate Verification

**Objective**: Wire all NATS components together in `feos/src/lib.rs`, connect the telemetry sender to the logger, connect service handles to the control ingress, wire lifecycle event capture, implement graceful shutdown, and verify the feature gate produces zero overhead when disabled.

**Implementation command**: `spec-kitty implement WP12 --base WP10`

## Context

This is the final integration WP. All individual components (telemetry, control, auth, streaming, audit) are built. Now they need to be wired into FeOS's main `run_server()` function in `feos/src/lib.rs`.

The current `run_server()` function:
1. Initializes `feos_logger`
2. Performs first-boot init (if PID 1)
3. Sets up databases
4. Initializes all 5 services (each returns a tonic `*ServiceServer<*ApiHandler>`)
5. Starts 3 tonic servers (TCP, image Unix socket, task Unix socket)
6. Runs in `tokio::select!` until one exits or upgrade signal received

We need to insert NATS initialization between steps 4 and 5 (feature-gated), and modify the `tokio::select!` to include the NATS backend.

**Key files**:
- `feos/src/lib.rs` — main `run_server()`
- `feos/src/setup.rs` — service initialization functions
- `feos/src/main.rs` — CLI args

## Subtasks

### T061: Wire NATS backend initialization

**File**: `feos/src/lib.rs`

**Steps**:
1. Add feature-gated imports at the top:
```rust
#[cfg(feature = "nats")]
use feos_nats::{
    config::NatsBackendConfig,
    telemetry::{TelemetrySender, TelemetryPublisher, run_telemetry_consumer},
    control::ControlIngress,
    connectivity::monitor_connection,
    authz::Authorizer,
    subjects::SubjectBuilder,
    otel_mapping,
};
```
2. In `run_server()`, after service initialization but before server startup:
```rust
#[cfg(feature = "nats")]
let (telemetry_sender, nats_handles) = {
    if let Some(config_path) = config_path {
        let config = NatsBackendConfig::load_from_file(&config_path)?;
        if config.enabled {
            let client = /* build async-nats client with auth/TLS from config */;
            let subjects = SubjectBuilder::new(&config.subject_prefix, &config.node_id);
            
            // Telemetry pipeline
            let (telem_tx, telem_rx) = mpsc::channel(4096);
            let telemetry_sender = TelemetrySender::new(telem_tx);
            let publisher = TelemetryPublisher::new(&client, &config.jetstream_stream, &subjects).await?;
            let replay_buffer = ReplayBuffer::new(config.replay_buffer_max_bytes);
            
            // Connectivity monitor
            let connectivity = Arc::new(Mutex::new(ConnectivityState::new()));
            let (health_tx, health_rx) = mpsc::channel(64);
            tokio::spawn(monitor_connection(client.clone(), connectivity.clone(), health_tx));
            
            // Telemetry consumer
            let consumer_handle = tokio::spawn(run_telemetry_consumer(telem_rx, publisher, replay_buffer, health_rx, subjects.clone(), config.node_id.clone()));
            
            // Authorization
            let authorizer = /* build from config.authz */;
            
            // Control ingress (wired in T062)
            // ...
            
            (telemetry_sender, Some((client, consumer_handle, /* ... */)))
        } else {
            (TelemetrySender::noop(), None)
        }
    } else {
        (TelemetrySender::noop(), None)
    }
};

#[cfg(not(feature = "nats"))]
let telemetry_sender = (); // unused, zero-size type
```
3. Modify `feos_logger::Builder` init to pass telemetry sender:
```rust
let log_handle = feos_utils::feos_logger::Builder::new()
    .filter_level(log::LevelFilter::Info)
    .max_history(150)
    #[cfg(feature = "nats")]
    .telemetry_sender(/* create mpsc channel, pass receiver to feos-nats */)
    .init()
    .expect("Failed to initialize feos_logger");
```

**Note**: Logger init happens BEFORE NATS init (we need logging to debug NATS). The logger telemetry channel is created early, but the NATS consumer that reads from it starts after NATS connects. Events are buffered in the channel until the consumer starts.

### T062: Wire `ControlIngress`

**Steps**:
1. Create `ControlIngress` with the NATS client and authorizer
2. Pass service handles to the control ingress. We need the `mpsc::Sender` for each service (or the `ApiHandler` instances). The current code creates these in `setup.rs` — we need to extract the senders.
3. Options:
   - **Option A**: Modify `initialize_*_service()` functions to also return the command sender
   - **Option B**: Clone the `ApiHandler` (which holds the sender) and pass it to the proxy
4. **Recommended**: Option A — modify `initialize_vm_service()` to return `(VmServiceServer<VmApiHandler>, VmApiHandler)` or just clone the `VmApiHandler` before wrapping in `VmServiceServer`
5. Wire each proxy:
```rust
#[cfg(feature = "nats")]
{
    let mut ingress = ControlIngress::new(client.clone(), subjects.clone(), authorizer);
    ingress.set_vm_proxy(VmProxy::new(vm_api_handler.clone()));
    ingress.set_container_proxy(ContainerProxy::new(container_api_handler.clone()));
    ingress.set_host_proxy(HostProxy::new(host_api_handler.clone()));
    ingress.set_image_proxy(ImageProxy::new(image_api_handler.clone()));
    tokio::spawn(async move { ingress.start().await });
}
```

### T063: Wire lifecycle event capture

**Purpose**: Subscribe to VM and container event channels and forward lifecycle transitions as telemetry.

**Steps**:
1. The VM and container services use `broadcast::Sender` for event distribution (used by StreamVmEvents/StreamContainerEvents). We need to subscribe to these same channels.
2. Examine how `StreamVmEvents` and `StreamContainerEvents` get their event streams — likely through the dispatcher's event broadcast channel.
3. Create a subscriber in the NATS module:
```rust
#[cfg(feature = "nats")]
{
    // VM lifecycle events
    let vm_event_rx = /* subscribe to VM event broadcast */;
    tokio::spawn(async move {
        while let Ok(event) = vm_event_rx.recv().await {
            // Parse VmStateChangedEvent from VmEvent.data (google.protobuf.Any)
            // Build lifecycle TelemetryEvent
            telemetry_sender.try_send(build_lifecycle_telemetry_event(...));
        }
    });
    // Similar for container events
}
```
4. If the event channels aren't directly accessible, modify the service initialization to expose them (minimal change — just return the broadcast sender alongside the service).

### T064: Graceful shutdown

**Steps**:
1. In the `tokio::select!` block, add NATS shutdown handling:
```rust
#[cfg(feature = "nats")]
if let Some((client, consumer_handle, ingress_handle)) = nats_handles {
    // Wait briefly for telemetry to drain
    tokio::time::sleep(Duration::from_secs(2)).await;
    // Close NATS connection
    client.close().await;
    // Cancel spawned tasks
    consumer_handle.abort();
    ingress_handle.abort();
}
```
2. This should run after the main select exits (server shutdown, upgrade signal, etc.)

### T065: Verify zero overhead without feature

**Steps**:
1. Build without `--features nats`:
```bash
cargo build --release
ls -la target/release/feos
```
2. Compare binary size with a known baseline (from before this feature)
3. Run `cargo tree` (without features) — verify no `async-nats`, no NATS-related crates
4. Run existing tests: `cargo test` — all must pass
5. Check that `#[cfg(feature = "nats")]` blocks are absent from the compiled binary (no dead code)

### T066: Verify full feature compilation

**Steps**:
1. Build with `--features nats`:
```bash
cargo build --features nats
cargo check --features nats
```
2. Run `cargo tree --features nats` — verify `async-nats` appears in dependency tree
3. Run any NATS-specific tests: `cargo test --features nats`
4. Verify the binary starts without a config file (NATS disabled by default) — should behave identically to non-NATS build
5. Verify the binary starts with a config file where `enabled = false` — should behave identically

## Definition of Done

- [ ] NATS backend initializes correctly when config file provided and `enabled = true`
- [ ] Logger telemetry sink is connected to the NATS pipeline
- [ ] ControlIngress receives and dispatches requests for all 4 services
- [ ] Lifecycle events from VM/container dispatchers are forwarded as telemetry
- [ ] Graceful shutdown drains telemetry and closes NATS connection
- [ ] `cargo build` (no nats feature) produces identical binary to baseline
- [ ] `cargo build --features nats` compiles cleanly
- [ ] `cargo test` passes without nats feature
- [ ] `cargo test --features nats` passes
- [ ] Binary with nats feature starts correctly with `enabled = false` (no-op mode)

## Risks

- **Service handle sharing**: The biggest challenge is getting service handles (ApiHandler instances or command senders) shared between the tonic server and the NATS control ingress. This requires modifying `setup.rs` to expose these handles. Changes must be minimal and backward-compatible.
- **Logger init ordering**: Logger must init before NATS (to log NATS connection). The telemetry channel bridges the gap — logger sends to channel immediately, NATS consumer reads from channel when ready.
- **Async runtime**: All NATS operations run on the same tokio runtime as the gRPC servers. Monitor for contention under high load.
