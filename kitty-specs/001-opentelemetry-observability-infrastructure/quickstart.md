# Quickstart: OpenTelemetry Observability Infrastructure

**Feature**: 001-opentelemetry-observability-infrastructure

---

## Prerequisites

- Rust toolchain (edition 2021)
- FeOS workspace builds successfully (`cargo build`)

## Building with OTel

```bash
# Default build (Console Layer only, no OTel SDK)
cargo build

# With OTel + stdout JSON exporter
cargo build --features otel

# With OTel + OTLP exporter
cargo build --features otlp
```

## Configuration

Add to your FeOS config file:

```toml
[telemetry]
enabled = true
service_name = "feos"
node_id = ""  # defaults to hostname

[telemetry.logging]
level = "info"
console_output = true
console_format = "pretty"  # or "json"

[telemetry.metrics]
enabled = true
collection_interval_seconds = 15

[telemetry.spans]
enabled = true

[telemetry.exporters]
stdout_json = true
otlp_enabled = false
otlp_endpoint = "http://localhost:4317"
```

## Verifying It Works

### Structured Logging

With `console_format = "json"`, FeOS emits one JSON object per log line:

```json
{"timestamp":"2026-02-14T12:00:00Z","level":"INFO","target":"feos::setup","message":"VM Service is configured.","fields":{},"spans":[]}
```

### Metrics

With OTLP enabled, metrics are exported to the configured collector. Verify with:

```bash
# Start an OTel collector (example with Docker)
docker run -p 4317:4317 otel/opentelemetry-collector

# Build and run FeOS with OTLP
cargo build --features otlp
# Run FeOS with telemetry.exporters.otlp_enabled = true
```

### Using tracing in Application Code

```rust
// Structured log event
tracing::info!(vm_id = %vm_id, entity_type = "vm", "VM created successfully");

// Operation span
let _span = tracing::info_span!("create_vm", vm_id = %vm_id).entered();

// Metrics (via OTel API)
let meter = opentelemetry::global::meter("feos.vm-service");
let counter = meter.u64_counter("feos.vm.created.total").build();
counter.add(1, &[]);
```

## Migration Guide (log → tracing)

During the migration period, both `log::` and `tracing::` macros work simultaneously:

```rust
// Old (still works during migration)
log::info!("Starting service");

// New (preferred)
tracing::info!("Starting service");

// New with structured fields
tracing::info!(service = "vm", port = 1337, "Service listening");
```

The `tracing` crate's `log` feature bridges `log::` calls into the tracing pipeline automatically.
