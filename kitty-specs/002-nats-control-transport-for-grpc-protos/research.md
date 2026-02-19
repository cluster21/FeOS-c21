# Research: NATS Control Transport for gRPC Protos

## Decision 1: Runtime architecture

**Decision**: Use an in-process NATS adapter in the FeOS runtime.

**Rationale**:
- Keeps behavior close to existing gRPC service logic.
- Avoids introducing an additional deployable gateway component.
- Reduces cross-process translation latency and operational overhead.

**Alternatives considered**:
- Separate NATS gateway service: clearer isolation, but adds deployment complexity and failure modes.
- gRPC loopback proxy from a separate process: duplicates transport overhead and increases coupling.

## Decision 2: Contract strategy

**Decision**: Reuse all existing gRPC protobuf request/response definitions as business payloads over NATS.

**Rationale**:
- Avoids schema drift and duplicate domain contracts.
- Preserves payload compatibility across gRPC and NATS paths.
- Enables phased transport expansion without redefining service semantics.

**Alternatives considered**:
- Define new NATS-native request/response messages per endpoint: high maintenance and mismatch risk.
- Use JSON payloads over NATS: weak typing and divergence from proto ecosystem.

## Decision 3: Scope boundary for phase 1

**Decision**: Implement request/response only in phase 1; streaming parity is deferred.

**Rationale**:
- Matches stakeholder direction and limits rollout risk.
- Allows early value for control-plane operations without solving stream fanout/backpressure now.

**Alternatives considered**:
- Full unary + streaming parity now: significantly larger scope and longer stabilization period.

## Decision 4: Access control model

**Decision**: Authenticated-only access for phase 1 (no method-level policy engine yet).

**Rationale**:
- Meets immediate trust-boundary requirement for internal services and trusted external control clients.
- Reduces first-release complexity while enforcing a clear security minimum.

**Alternatives considered**:
- Full policy-driven authorization now: stronger granularity, but increased design and rollout effort.
- Open/unauthenticated mode: rejected for control-plane security risk.

## Decision 5: Reliability and offline behavior

**Decision**: Use JetStream as primary durable transport and a local disk spool file when disconnected.

**Rationale**:
- JetStream provides durable delivery and replay while connected.
- Local disk spool prevents data loss during broker/network outages.
- Enables controlled replay after reconnection.

**Alternatives considered**:
- JetStream only with no local spool: loses events/requests while offline.
- In-memory-only buffer: vulnerable to process restarts and memory pressure.

## Decision 6: Retry duplicate safety

**Decision**: Hybrid approach: short-window transport dedup plus endpoint-level idempotency safeguards.

**Rationale**:
- Transport dedup suppresses immediate redeliveries/retries.
- Endpoint safeguards protect mutating operations where timing windows or restarts bypass transport cache.

**Alternatives considered**:
- Transport-only dedup: fragile across process restarts and long retry windows.
- Endpoint-only safeguards: repeats boilerplate and can miss cross-cutting consistency.

## Decision 7: Observability transport payloads

**Decision**: Add dedicated NATS observability transport contracts for logs and metrics, including correlation metadata.

**Rationale**:
- Keeps observability semantics explicit and stable for subscribers.
- Supports linking telemetry events to control request identity.

**Alternatives considered**:
- Ad hoc unversioned subjects/payloads: brittle for clients and migration.
- Transporting raw internal structs: leaks implementation details and weakens compatibility.

## Decision 8: Baseline branch strategy

**Decision**: Implement from the 001 observability baseline before integrating NATS transport.

**Rationale**:
- Required by stakeholder direction.
- Leverages existing observability primitives needed for NATS log/metric transport.

**Alternatives considered**:
- Build directly from `main` baseline: duplicates or conflicts with in-flight observability work.
