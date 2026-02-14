---
work_package_id: WP14
title: Integration Wiring in lib.rs and Feature Gate Verification
lane: planned
dependencies: []
subtasks: [T038, T075, T076, T077, T078, T079]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP14: Integration Wiring in lib.rs and Feature Gate Verification

**Objective**: Wire all OTel and NATS components together in the `feos` binary crate's `lib.rs`. This includes loading config, initializing the OTel pipeline, optionally initializing the NATS backend, wiring lifecycle event capture, and verifying all three compilation modes (no features, otel only, nats) work correctly.

**Implementation command**: `spec-kitty implement WP14 --base WP12`

## Context

This is the final integration WP that brings everything together. The `feos/src/lib.rs` `run_server()` function is the main entry point where services are initialized. We add feature-gated blocks that initialize the OTel pipeline and NATS backend, passing the correct handles to each component.

**Key files to read first**:
- `feos/src/lib.rs` — `run_server()` function (main init and service wiring)
- `feos/src/setup.rs` — service initialization functions
- `feos/src/main.rs` — CLI argument parsing

## Subtasks

### T038: Add `--config` CLI flag

**File**: `feos/src/main.rs`

**Steps**:
1. Read the existing CLI argument parsing (likely `clap` or manual parsing)
2. Add a `--config` flag for the TOML config file path:
```rust
#[cfg(any(feature = "otel", feature = "nats"))]
#[arg(long, value_name = "FILE")]
config: Option<PathBuf>,
```
3. Pass the config path through to `run_server()`

**Note**: If feos uses a different argument parsing approach, adapt accordingly. The key point is that the config file path needs to reach the init code in `lib.rs`.

### T075: Wire OTel layer initialization (`otel` feature)

**File**: `feos/src/lib.rs`

**Steps** (inside `run_server()`, feature-gated):
```rust
#[cfg(feature = "otel")]
let (telemetry_sender, _telemetry_consumer_handle) = {
    use feos_otel::{config::OtelConfig, consumer::TelemetryConsumer, sender::TelemetrySender, stdout::StdoutJsonExporter, attributes::base_attributes};

    // 1. Load OTel config
    let otel_config = if let Some(ref config_path) = config_path {
        // Parse [otel] section from TOML
        load_otel_config(config_path)?
    } else {
        OtelConfig::default()
    };

    if otel_config.enabled {
        otel_config.validate().map_err(|errs| anyhow::anyhow!("OTel config errors: {}", errs.join(", ")))?;

        // 2. Create telemetry channel
        let (tx, rx) = tokio::sync::mpsc::channel(4096);
        let sender = TelemetrySender::new(tx);

        // 3. Create consumer with exporters
        let mut consumer = TelemetryConsumer::new(rx);

        if otel_config.exporters.contains(&"stdout".to_string()) {
            consumer.register_exporter(Box::new(StdoutJsonExporter));
        }

        // 4. Wire logger: create log entry channel, pass to feos_logger
        let (log_tx, mut log_rx) = tokio::sync::mpsc::channel(4096);
        // Pass log_tx to logger builder (see below where logger is initialized)

        // 5. Spawn log entry → TelemetryEvent converter
        let log_sender = sender.clone();
        let node_id = /* from config */;
        let hostname = gethostname().to_string_lossy().to_string();
        let version = env!("CARGO_PKG_VERSION");
        let base_attrs = base_attributes(&node_id, &hostname, version);
        let log_subject = /* subjects.telemetry_logs() or a default */;

        tokio::spawn(async move {
            while let Some(log_entry) = log_rx.recv().await {
                let payload = feos_otel::events::build_log_telemetry_event(
                    &log_entry.level.to_string(), &log_entry.target,
                    &log_entry.message, log_entry.seq,
                    &node_id, &base_attrs, &log_subject,
                );
                log_sender.try_send(payload);
            }
        });

        // 6. Spawn consumer loop
        let consumer_handle = tokio::spawn(consumer.run());

        (sender, Some(consumer_handle))
    } else {
        (TelemetrySender::noop(), None)
    }
};

#[cfg(not(feature = "otel"))]
let telemetry_sender = (); // placeholder, not used
```

**Logger wiring**: Modify the existing logger initialization to pass the `log_tx`:
```rust
let logger = feos_logger::Builder::new()
    // ... existing config ...
    #[cfg(feature = "otel")]
    .telemetry_sender(log_tx)
    .init()?;
```

### T076: Wire NATS backend initialization (`nats` feature)

**File**: `feos/src/lib.rs`

**Steps** (inside `run_server()`, feature-gated, AFTER otel init):
```rust
#[cfg(feature = "nats")]
{
    use feos_nats::{config::NatsBackendConfig, nats_exporter::NatsJetStreamExporter, connectivity, control::ControlIngress, subjects::SubjectBuilder, authz::Authorizer};

    // 1. Load NATS config
    let nats_config = if let Some(ref config_path) = config_path {
        load_nats_config(config_path)?
    } else {
        NatsBackendConfig::default()
    };

    if nats_config.enabled {
        nats_config.validate().map_err(|errs| anyhow::anyhow!("NATS config errors: {}", errs.join(", ")))?;

        // 2. Connect to NATS
        let nats_client = async_nats::ConnectOptions::new()
            // ... auth, TLS config from nats_config ...
            .connect(&nats_config.servers)
            .await?;
        log::info!("Connected to NATS: {:?}", nats_config.servers);

        // 3. Create SubjectBuilder
        let subjects = SubjectBuilder::new(&nats_config.subject_prefix, &nats_config.node_id);

        // 4. Create NatsJetStreamExporter and register with OTel consumer
        let nats_exporter = NatsJetStreamExporter::new(
            &nats_client, &nats_config, subjects.clone(),
            telemetry_sender.clone(), base_attrs.clone(),
        ).await?;
        // Note: need to register with consumer BEFORE consumer.run() is spawned,
        // or use a mechanism to register after spawn

        // 5. Start connectivity monitor (WP08)
        let conn_state = Arc::new(Mutex::new(connectivity::ConnectivityState::new()));
        let events = nats_client.events();
        tokio::spawn(connectivity::monitor_connection(
            events, conn_state.clone(), telemetry_sender.clone(),
            base_attrs.clone(), subjects.telemetry_health(), nats_config.node_id.clone(),
        ));

        // 6. Create Authorizer (WP09)
        let authorizer = Arc::new(Authorizer::new(&nats_config.authz)?);

        // 7. Start ControlIngress (WP10-12)
        let ingress = ControlIngress::new(nats_client.clone(), subjects.clone(), authorizer);
        ingress.start(
            vm_service.clone(),
            container_service.clone(),
            host_service.clone(),
            image_service.clone(),
        ).await?;
        log::info!("NATS control ingress started");
    }
}
```

### T077: Wire lifecycle event capture

**File**: `feos/src/lib.rs`

**Steps**:
Subscribe to VM and container event broadcast channels and forward lifecycle events to the TelemetrySender:

```rust
#[cfg(feature = "otel")]
if telemetry_sender.is_active() {
    // VM lifecycle events
    let vm_events_rx = /* get broadcast receiver from VM service dispatcher */;
    let sender = telemetry_sender.clone();
    tokio::spawn(async move {
        while let Ok(event) = vm_events_rx.recv().await {
            // Extract state change from VmEvent
            if let Some(state_change) = extract_vm_state_change(&event) {
                let payload = build_lifecycle_telemetry_event(
                    "vm", &state_change.vm_id,
                    &state_change.previous_state, &state_change.current_state,
                    &state_change.reason, &node_id, &base_attrs,
                    &subjects.telemetry_lifecycle_vm(&state_change.vm_id),
                );
                sender.try_send(payload);
            }
        }
    });

    // Container lifecycle events — same pattern
    // ...
}
```

**Note**: The exact API for subscribing to VM/Container events depends on the existing dispatcher/event infrastructure. Read `feos/services/vm/` and the event broadcast mechanisms to understand how `StreamVmEvents` gets its data.

### T078: Wire graceful shutdown

**File**: `feos/src/lib.rs`

**Steps**:
In the existing shutdown handling (likely a `tokio::select!` with signal handlers):

```rust
// On shutdown signal:
#[cfg(feature = "nats")]
{
    log::info!("Shutting down NATS backend...");
    // 1. Stop control ingress (unsubscribe from control subjects)
    ingress.stop().await;
    // 2. Drop telemetry sender (closes channel, consumer drains remaining events)
    drop(telemetry_sender);
    // 3. Wait for consumer to finish draining
    if let Some(handle) = telemetry_consumer_handle {
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    }
    // 4. Close NATS connection
    nats_client.close().await;
    log::info!("NATS backend shut down");
}
```

### T079: Verify all compilation modes

**Steps**:
1. `cargo build` — no features, binary must be identical to baseline (compare size, run basic smoke test)
2. `cargo build --features otel` — OTel-only mode, verify:
   - StdoutJsonExporter outputs JSON when enabled
   - Logger works normally
   - No NATS code compiled (`cargo tree --features otel` has no `async-nats`)
3. `cargo build --features nats` — full mode, verify:
   - Both OTel and NATS are initialized
   - NATS connection works
   - Control ingress subscribes to subjects
   - Telemetry events are published

## Definition of Done

- [ ] `--config` CLI flag loads TOML config file
- [ ] OTel layer initializes when `otel` feature enabled: config → channel → consumer → StdoutJsonExporter → logger sink
- [ ] NATS backend initializes when `nats` feature enabled: config → connect → NatsJetStreamExporter → ControlIngress
- [ ] Lifecycle events forwarded from VM/Container dispatchers to TelemetrySender
- [ ] Graceful shutdown drains telemetry and closes NATS
- [ ] `cargo build` (no features) — no regressions, no new code paths
- [ ] `cargo build --features otel` — compiles and runs with OTel-only
- [ ] `cargo build --features nats` — compiles and runs with full NATS + OTel

## Risks

- **Initialization order**: The OTel consumer must be created and exporters registered BEFORE the consumer loop is spawned. The current design creates the consumer, registers exporters, then spawns. If NATS init (which creates the NatsJetStreamExporter) happens after the consumer is spawned, we need a mechanism to register exporters dynamically. Options:
  - Create consumer, register all exporters (including NATS), THEN spawn
  - Use `Arc<Mutex<Vec<Box<dyn OtelExporter>>>>` for dynamic registration
  - Simplest: do all registration before spawning the consumer
- **Service handle types**: The exact types passed to `ControlIngress::start()` depend on how services are instantiated in `setup.rs`. This is the main integration challenge — read the code carefully.
- **Feature gate complexity**: The `#[cfg]` blocks in lib.rs can get complex. Keep them at the module boundary level. Use helper functions to minimize inline `#[cfg]` scatter.
