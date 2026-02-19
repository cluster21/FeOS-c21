# Feature Specification: NATS Control Transport for gRPC Protos

**Feature ID**: 002-nats-control-transport-for-grpc-protos  
**Mission**: software-dev  
**Status**: Draft  
**Priority**: P1

## Overview

Introduce a feature-gated NATS transport that runs alongside the existing gRPC transport. The new transport reuses existing gRPC protobuf contracts for request and response payloads and enables trusted external control-plane clients, plus internal services, to interact through NATS request/reply.

This first phase covers request/response operations only and adds NATS delivery of logging and metrics data. Existing gRPC behavior remains available and unchanged when NATS is disabled.

## Goals

- Provide an additional NATS control plane without replacing existing gRPC access.
- Reuse existing protobuf definitions rather than creating parallel business payload contracts.
- Make NATS transport optional and feature-gated.
- Deliver logs and metrics through NATS for centralized observability.
- Support reliable request handling with retry-safe behavior.

## Non-Goals

- Replacing or removing gRPC transports.
- Full streaming parity in this phase.
- Public multi-tenant exposure to untrusted clients.
- Redefining core domain models or RPC semantics.

## User Scenarios & Testing

### Scenario 1: Trusted control-plane client issues operations over NATS

As a trusted control-plane client, I can invoke existing service operations over NATS and receive responses matching existing gRPC contract behavior.

Acceptance test:
- Given NATS transport is enabled and authorized credentials are provided
- When the client sends a valid request using the mapped NATS request/reply contract
- Then the service returns a contract-valid response equivalent in meaning to the gRPC behavior
- And the operation result is observable through standard status/reporting surfaces

### Scenario 2: Existing gRPC clients remain unaffected

As an existing gRPC client, I can continue using gRPC endpoints with no functional regression whether NATS is enabled or disabled.

Acceptance test:
- Given existing gRPC clients and baseline workflows
- When NATS transport is enabled
- Then gRPC workflows complete successfully with unchanged functional outcomes

### Scenario 3: Request retries do not create uncontrolled duplicate effects

As a control-plane client, I can retry timed-out requests and get safe behavior under at-least-once delivery.

Acceptance test:
- Given a request that times out and is retried with the same request identity metadata
- When the server receives duplicate delivery attempts
- Then duplicate processing is prevented or safely reconciled according to endpoint semantics
- And the final observable state is correct

### Scenario 4: Logs and metrics are delivered to NATS

As an operator, I can consume log and metrics events from NATS to monitor system behavior.

Acceptance test:
- Given NATS transport is enabled
- When supervised workloads and service calls generate logs/metrics
- Then corresponding events are published to configured NATS subjects
- And event consumers can read them within 5 seconds under normal operating conditions

### Scenario 5: Feature gate disables all NATS behavior cleanly

As a platform operator, I can run without NATS and get baseline behavior.

Acceptance test:
- Given NATS feature is disabled at build or runtime
- When services start and requests are handled
- Then no NATS control or observability publishing is attempted
- And baseline gRPC behavior remains intact

## Functional Requirements

### Transport Scope and Behavior

- **FR-001**: The system SHALL provide NATS as an additional transport alongside gRPC; gRPC remains available.
- **FR-002**: NATS transport SHALL be feature-gated and disabled by default.
- **FR-003**: Phase-1 NATS transport SHALL support request/response operations only.
- **FR-004**: The transport SHALL be limited to internal services and trusted external control-plane clients.

### Contract Reuse

- **FR-005**: Request and response payloads over NATS SHALL use the existing protobuf message definitions currently used by gRPC APIs.
- **FR-006**: Any NATS metadata envelope SHALL carry transport metadata only (for example request identity/correlation/deadline) and SHALL NOT redefine business payload schemas.
- **FR-007**: Contract mapping rules from gRPC methods to NATS request/reply subjects SHALL be documented and deterministic.

### Reliability and Idempotency

- **FR-008**: NATS request handling SHALL follow at-least-once delivery assumptions.
- **FR-009**: Clients SHALL be able to retry requests with stable request identity metadata.
- **FR-010**: Endpoints with side effects SHALL enforce safe duplicate handling behavior under retries, where "safe" means no unintended state mutation beyond the first accepted execution for a given request identity. Phase 1 provides a transport-level dedup cache and an idempotency guard trait framework; per-endpoint idempotency key logic is deferred to a follow-up phase.
- **FR-011**: Timeout and retry outcomes SHALL be surfaced with clear, machine-readable error semantics.

### Observability Transport

- **FR-012**: Logging events SHALL be publishable to NATS when the feature is enabled.
- **FR-013**: Metrics events SHALL be publishable to NATS when the feature is enabled.
- **FR-014**: NATS observability events SHALL include enough context to correlate control requests and resulting telemetry.

### Compatibility and Access Control

- **FR-015**: Existing gRPC workflows SHALL remain functionally unchanged when NATS is enabled.
- **FR-016**: Unauthorized NATS control requests SHALL be rejected and auditable.
- **FR-017**: Request authorization decisions SHALL be consistently enforced for internal and trusted external clients.

## Edge Cases

- **EC-001**: NATS unavailable at startup; services must still start and gRPC remain functional.
- **EC-002**: NATS disconnect during in-flight request/reply.
- **EC-003**: Duplicate request deliveries after client retry.
- **EC-004**: Unknown or unsupported method mapping requested over NATS.
- **EC-005**: Large response payload near transport limits. The implementation enforces a 4 MiB request payload guardrail (`MAX_CONTROL_PAYLOAD_BYTES`). Responses exceeding the NATS server's `max_payload` setting (default 1 MiB) will fail at the transport layer; operators should size their NATS server accordingly or ensure responses stay within limits.
- **EC-006**: Partial observability publish failure while control operation succeeds.

## Success Criteria

"Normal operating conditions" for SC-003 and SC-005 means: NATS broker is reachable, network latency is below 100ms, and the system is operating within its designed concurrency limits (no broker partition, no resource exhaustion).

- **SC-001**: 100% of in-scope request/response operations defined for phase 1 are invocable via NATS and produce contract-valid responses.
- **SC-002**: 0 critical regressions in baseline gRPC user flows after enabling NATS transport.
- **SC-003**: At least 99% of accepted NATS control requests receive a terminal response (success or explicit error) within the defined request timeout window under normal operating conditions.
- **SC-004**: Duplicate retries with the same request identity do not produce unintended duplicate side effects in validation scenarios.
- **SC-005**: At least 95% of produced log and metrics events are observable by subscribed NATS consumers within 5 seconds under normal operating conditions.
- **SC-006**: With NATS feature disabled, startup and baseline workflows complete with no NATS publishing attempts and no user-visible behavior change.

## Key Entities

- **ControlRequestEnvelope** (`nats_control.proto`): Transport-level request carrying method mapping, business payload (`request_id`, `correlation_id`, `deadline_unix_ms`), and deadline metadata.
- **ControlResponseEnvelope** (`nats_control.proto`): Transport-level response carrying result payload, `ResponseStatus`, or explicit failure details.
- **Request Identity**: Stable metadata (`request_id` field on `ControlRequestEnvelope`) used for retries, correlation, and duplicate-safety handling. Not a separate type; it is a field-level concept.
- **TrustedClientPrincipal**: Authenticated/authorized internal service or external control-plane identity allowed to use NATS control transport. Represented by the `principal_id` field on `ControlRequestEnvelope`.
- **LogTransportEvent** / **MetricTransportEvent** (`nats_observability.proto`): Log or metrics events published to NATS and linked to request context via `correlation_id` where applicable.
- **MethodMapping**: Canonical mapping between a gRPC method contract and NATS subject routing, implemented via `SubjectBuilder` and `normalize_grpc_service()`.

## Assumptions

- Existing protobuf contracts already cover in-scope request/response payload needs for phase 1.
- Trusted external clients are managed through existing organizational trust and credential distribution processes.
- Streaming RPC parity is intentionally deferred to a later phase.
- Planning artifacts are authored in this new feature while implementation may reuse context from the prior observability effort.
