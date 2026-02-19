# Contracts: OpenTelemetry Observability Infrastructure

This feature does not introduce new external API contracts (no new proto files, REST endpoints, or wire formats).

The telemetry pipeline is internal infrastructure. The only "contract" is OTel semantic convention compliance for exported signals:

- **Logs**: OTel Log Data Model via `opentelemetry-appender-tracing`
- **Metrics**: OTel Metrics Data Model via `opentelemetry` metrics API
- **Traces**: OTel Trace Data Model via `tracing-opentelemetry`

All exported data follows OTel semantic conventions as defined in the spec (Section 4.3, "Data Model Changes").

The gRPC `LogHandle`/`LogReader` API for log streaming is preserved (internal interface, unchanged).
