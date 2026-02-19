// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! NATS control ingress: subscribe to control subjects, decode
//! [`ControlRequestEnvelope`] messages, enforce authentication, check dedup,
//! dispatch to service handlers, and return response envelopes.
//!
//! The ingress loop runs as a background task spawned during NATS adapter
//! initialization. It processes requests sequentially per subscription
//! message, applying the pipeline:
//!
//! 1. Decode envelope from raw bytes
//! 2. Authenticate (reject unauthenticated)
//! 3. Check dedup cache (suppress duplicates)
//! 4. Check deadline
//! 5. Dispatch to registered handler
//! 6. Record terminal result in dedup cache
//! 7. Encode and publish response

use crate::control::auth::{self, AuthResult};
use crate::control::dedup::{DedupCache, DedupConfig, DedupLookup, DedupTerminalStatus};
use crate::control::dispatch::{ControlDispatcher, DispatchContext, DispatchResult};
use crate::subjects::SubjectBuilder;
use feos_proto::nats_control::{ControlRequestEnvelope, ControlResponseEnvelope, ResponseStatus};
use prost::Message;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use futures::StreamExt;
use tokio::sync::Mutex;
use tracing::{error, info, warn};

/// Maximum allowed request payload size (4 MiB).
///
/// Requests exceeding this limit are rejected before decode to prevent
/// resource exhaustion. See spec EC-005.
pub const MAX_CONTROL_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;

/// Configuration for the ingress pipeline.
#[derive(Debug, Clone)]
pub struct IngressConfig {
    /// Default request timeout in milliseconds (used when deadline_unix_ms == 0).
    pub default_timeout_ms: u64,
    /// Dedup cache configuration.
    pub dedup: DedupConfig,
    /// Maximum raw message payload size in bytes before decode.
    /// Messages exceeding this limit are rejected with `PAYLOAD_TOO_LARGE`.
    /// Default: [`crate::MAX_CONTROL_PAYLOAD_BYTES`] (4 MiB).
    pub max_payload_bytes: usize,
}

impl Default for IngressConfig {
    fn default() -> Self {
        Self {
            default_timeout_ms: 5000,
            dedup: DedupConfig::default(),
            max_payload_bytes: crate::MAX_CONTROL_PAYLOAD_BYTES,
        }
    }
}

/// The control ingress pipeline.
///
/// Subscribes to NATS control subjects and processes incoming request
/// envelopes through authentication, dedup, dispatch, and response encoding.
pub struct ControlIngress {
    /// NATS client for subscriptions and response publishing.
    client: async_nats::Client,
    /// Subject builder for deriving subscription subjects.
    subject_builder: SubjectBuilder,
    /// Request dispatcher.
    dispatcher: Arc<dyn ControlDispatcher>,
    /// Pipeline config.
    config: IngressConfig,
    /// Dedup cache (shared across requests in this ingress loop).
    dedup_cache: Arc<Mutex<DedupCache>>,
}

impl ControlIngress {
    /// Create a new control ingress pipeline.
    pub fn new(
        client: async_nats::Client,
        subject_builder: SubjectBuilder,
        dispatcher: Arc<dyn ControlDispatcher>,
        config: IngressConfig,
    ) -> Self {
        let dedup_cache = Arc::new(Mutex::new(DedupCache::new(config.dedup.clone())));
        Self {
            client,
            subject_builder,
            dispatcher,
            config,
            dedup_cache,
        }
    }

    /// Start the ingress loop, subscribing to the node's control wildcard
    /// subject and processing messages until the subscription ends.
    ///
    /// This method runs indefinitely. Callers should spawn it as a
    /// background task via `tokio::spawn`.
    pub async fn run(&self) {
        let subject = self.subject_builder.control_node_wildcard();
        info!(
            subject = %subject,
            "NATS ingress: Subscribing to control subjects"
        );

        let mut subscriber: async_nats::Subscriber = match self.client.subscribe(subject.clone()).await {
            Ok(sub) => sub,
            Err(e) => {
                error!(
                    subject = %subject,
                    error = %e,
                    "NATS ingress: Failed to subscribe to control subjects"
                );
                return;
            }
        };

        info!(
            subject = %subject,
            "NATS ingress: Listening for control requests"
        );

        while let Some(msg) = subscriber.next().await {
            self.process_message(msg).await;
        }

        warn!("NATS ingress: Subscription ended, control loop exiting");
    }

    /// Process a single inbound NATS message through the ingress pipeline.
    async fn process_message(&self, msg: async_nats::Message) {
        let reply_subject: Option<String> = msg.reply.as_ref().map(|s: &async_nats::Subject| s.to_string());

        // Step 0: Payload size guardrail (T046)
        // Reject oversized messages before attempting decode to prevent
        // memory exhaustion from malformed or malicious payloads.
        if msg.payload.len() > self.config.max_payload_bytes {
            warn!(
                payload_size = msg.payload.len(),
                max_size = self.config.max_payload_bytes,
                subject = %msg.subject,
                "NATS ingress: Payload exceeds maximum size limit"
            );

            audit_event(
                "payload_too_large",
                "",
                "",
                "",
                "",
                "",
                ResponseStatus::InvalidRequest,
            );

            if let Some(ref reply) = reply_subject {
                let response = make_error_response(
                    "",
                    "",
                    ResponseStatus::InvalidRequest,
                    "PAYLOAD_TOO_LARGE",
                    &format!(
                        "message payload ({} bytes) exceeds maximum allowed size ({} bytes)",
                        msg.payload.len(),
                        self.config.max_payload_bytes
                    ),
                );
                send_response(&self.client, reply, &response).await;
            }
            return;
        }

        // Step 1: Decode envelope
        let envelope = match ControlRequestEnvelope::decode(msg.payload.as_ref()) {
            Ok(env) => env,
            Err(e) => {
                warn!(
                    error = %e,
                    subject = %msg.subject,
                    "NATS ingress: Failed to decode ControlRequestEnvelope"
                );

                // Emit audit telemetry for decode failure
                audit_event(
                    "decode_failed",
                    "",
                    "",
                    "",
                    "",
                    "",
                    ResponseStatus::InvalidRequest,
                );

                // Try to send error response if we have a reply subject
                if let Some(ref reply) = reply_subject {
                    let response = make_error_response(
                        "",
                        "",
                        ResponseStatus::InvalidRequest,
                        "DECODE_FAILED",
                        &format!("failed to decode ControlRequestEnvelope: {e}"),
                    );
                    send_response(&self.client, reply, &response).await;
                }
                return;
            }
        };

        let request_id = envelope.request_id.clone();
        let correlation_id = envelope.correlation_id.clone();
        let grpc_service = envelope.grpc_service.clone();
        let grpc_method = envelope.grpc_method.clone();

        // Step 2: Authenticate
        let auth_result = auth::check_authentication(&envelope);
        match &auth_result {
            AuthResult::Rejected { reason } => {
                warn!(
                    request_id = %request_id,
                    service = %grpc_service,
                    method = %grpc_method,
                    "NATS ingress: Unauthenticated request rejected: {reason}"
                );

                // Emit audit telemetry for auth rejection
                audit_event(
                    "auth_rejected",
                    &request_id,
                    &correlation_id,
                    &grpc_service,
                    &grpc_method,
                    "",
                    ResponseStatus::Unauthenticated,
                );

                if let Some(ref reply) = reply_subject {
                    let response = make_error_response(
                        &request_id,
                        &correlation_id,
                        ResponseStatus::Unauthenticated,
                        "UNAUTHENTICATED",
                        reason,
                    );
                    send_response(&self.client, reply, &response).await;
                }
                return;
            }
            AuthResult::Accepted { .. } => {}
        }

        let principal_id = auth_result.principal_id().unwrap().to_string();

        // Step 3: Check dedup cache (after auth, before expensive dispatch)
        if !request_id.is_empty() {
            let mut dedup = self.dedup_cache.lock().await;
            match dedup.check(&request_id) {
                DedupLookup::InFlight => {
                    // Duplicate of an in-flight request — suppress
                    warn!(
                        request_id = %request_id,
                        "NATS ingress: Duplicate request (in-flight), suppressing"
                    );

                    audit_event(
                        "duplicate_suppressed_inflight",
                        &request_id,
                        &correlation_id,
                        &grpc_service,
                        &grpc_method,
                        &principal_id,
                        ResponseStatus::Ok,
                    );

                    if let Some(ref reply) = reply_subject {
                        let response = make_duplicate_response(
                            &request_id,
                            &correlation_id,
                            ResponseStatus::Ok,
                            "",
                            "duplicate request suppressed (original still in-flight)",
                            &[],
                        );
                        send_response(&self.client, reply, &response).await;
                    }
                    return;
                }
                DedupLookup::Terminal {
                    status,
                    response_snapshot,
                } => {
                    // Duplicate with a cached terminal result — replay
                    info!(
                        request_id = %request_id,
                        "NATS ingress: Duplicate request (terminal), replaying cached response"
                    );

                    audit_event(
                        "duplicate_suppressed_terminal",
                        &request_id,
                        &correlation_id,
                        &grpc_service,
                        &grpc_method,
                        &principal_id,
                        ResponseStatus::Ok,
                    );

                    if let Some(ref reply) = reply_subject {
                        let (resp_status, error_code, error_message) = match &status {
                            DedupTerminalStatus::Success => {
                                (ResponseStatus::Ok, String::new(), String::new())
                            }
                            DedupTerminalStatus::Error {
                                status,
                                error_code,
                                error_message,
                            } => (*status, error_code.clone(), error_message.clone()),
                        };
                        let response = make_duplicate_response(
                            &request_id,
                            &correlation_id,
                            resp_status,
                            &error_code,
                            &error_message,
                            &response_snapshot,
                        );
                        send_response(&self.client, reply, &response).await;
                    }
                    return;
                }
                DedupLookup::New => {
                    // New request — record as in-flight
                    dedup.insert_inflight(&request_id);
                }
            }
        }

        // Step 4: Check deadline
        if is_deadline_exceeded(envelope.deadline_unix_ms) {
            warn!(
                request_id = %request_id,
                deadline_unix_ms = envelope.deadline_unix_ms,
                "NATS ingress: Request arrived past deadline"
            );

            audit_event(
                "deadline_exceeded",
                &request_id,
                &correlation_id,
                &grpc_service,
                &grpc_method,
                &principal_id,
                ResponseStatus::Timeout,
            );

            // Mark as terminal in dedup cache
            if !request_id.is_empty() {
                let mut dedup = self.dedup_cache.lock().await;
                dedup.mark_terminal(
                    &request_id,
                    DedupTerminalStatus::Error {
                        status: ResponseStatus::Timeout,
                        error_code: "DEADLINE_EXCEEDED".into(),
                        error_message: "request deadline exceeded before processing".into(),
                    },
                    vec![],
                );
            }

            if let Some(ref reply) = reply_subject {
                let response = make_error_response(
                    &request_id,
                    &correlation_id,
                    ResponseStatus::Timeout,
                    "DEADLINE_EXCEEDED",
                    "request deadline exceeded before processing",
                );
                send_response(&self.client, reply, &response).await;
            }
            return;
        }

        // Build effective timeout for dispatch
        let timeout = effective_timeout(envelope.deadline_unix_ms, self.config.default_timeout_ms);

        // Step 5: Dispatch with timeout
        let ctx = DispatchContext {
            request_id: request_id.clone(),
            correlation_id: correlation_id.clone(),
            grpc_service: grpc_service.clone(),
            grpc_method: grpc_method.clone(),
            principal_id: principal_id.clone(),
            deadline_unix_ms: envelope.deadline_unix_ms,
            payload: envelope.payload.clone(),
        };

        let dispatch_result =
            match tokio::time::timeout(timeout, self.dispatcher.dispatch(ctx.clone())).await {
                Ok(result) => result,
                Err(_elapsed) => {
                    warn!(
                        request_id = %request_id,
                        service = %grpc_service,
                        method = %grpc_method,
                        "NATS ingress: Dispatch timed out"
                    );

                    audit_event(
                        "dispatch_timeout",
                        &request_id,
                        &correlation_id,
                        &grpc_service,
                        &grpc_method,
                        &principal_id,
                        ResponseStatus::Timeout,
                    );

                    DispatchResult::timeout()
                }
            };

        // Step 6: Record terminal result in dedup cache
        let response = dispatch_result.into_response(&ctx);
        if !request_id.is_empty() {
            let terminal_status = if response.status() == ResponseStatus::Ok {
                DedupTerminalStatus::Success
            } else {
                DedupTerminalStatus::Error {
                    status: response.status(),
                    error_code: response.error_code.clone(),
                    error_message: response.error_message.clone(),
                }
            };
            let mut dedup = self.dedup_cache.lock().await;
            dedup.mark_terminal(&request_id, terminal_status, response.payload.clone());
        }

        // Step 7: Emit audit telemetry and send response
        audit_event(
            if response.status() == ResponseStatus::Ok {
                "request_completed"
            } else {
                "request_failed"
            },
            &request_id,
            &correlation_id,
            &grpc_service,
            &grpc_method,
            &principal_id,
            response.status(),
        );

        if let Some(ref reply) = reply_subject {
            send_response(&self.client, reply, &response).await;
        } else {
            warn!(
                request_id = %request_id,
                "NATS ingress: No reply subject; response dropped"
            );
        }
    }
}

/// Process a raw request payload through decode + auth + deadline + dispatch pipeline.
///
/// This function is intentionally public to enable ingress integration tests
/// without requiring a live NATS subscriber loop.
pub async fn process_raw_payload(
    payload: &[u8],
    dispatcher: Arc<dyn ControlDispatcher>,
    config: IngressConfig,
) -> ControlResponseEnvelope {
    if payload.len() > MAX_CONTROL_PAYLOAD_BYTES {
        warn!(
            payload_bytes = payload.len(),
            max_bytes = MAX_CONTROL_PAYLOAD_BYTES,
            "NATS ingress: Request payload exceeds maximum size"
        );
        audit_event(
            "payload_too_large",
            "",
            "",
            "",
            "",
            "",
            ResponseStatus::InvalidRequest,
        );
        return make_error_response(
            "",
            "",
            ResponseStatus::InvalidRequest,
            "PAYLOAD_TOO_LARGE",
            &format!(
                "request payload size {} exceeds maximum {} bytes",
                payload.len(),
                MAX_CONTROL_PAYLOAD_BYTES,
            ),
        );
    }

    let envelope = match ControlRequestEnvelope::decode(payload) {
        Ok(env) => env,
        Err(e) => {
            warn!(error = %e, "NATS ingress: Failed to decode ControlRequestEnvelope");
            audit_event(
                "decode_failed",
                "",
                "",
                "",
                "",
                "",
                ResponseStatus::InvalidRequest,
            );
            return make_error_response(
                "",
                "",
                ResponseStatus::InvalidRequest,
                "DECODE_FAILED",
                &format!("failed to decode ControlRequestEnvelope: {e}"),
            );
        }
    };

    process_envelope(envelope, dispatcher, config).await
}

/// Process a decoded envelope through auth + deadline + dispatch pipeline.
///
/// This function is intentionally public to enable ingress integration tests
/// without requiring a live NATS subscriber loop.
pub async fn process_envelope(
    envelope: ControlRequestEnvelope,
    dispatcher: Arc<dyn ControlDispatcher>,
    config: IngressConfig,
) -> ControlResponseEnvelope {
    let request_id = envelope.request_id.clone();
    let correlation_id = envelope.correlation_id.clone();
    let grpc_service = envelope.grpc_service.clone();
    let grpc_method = envelope.grpc_method.clone();

    let auth_result = auth::check_authentication(&envelope);
    let principal_id = match auth_result {
        AuthResult::Accepted { principal_id } => principal_id,
        AuthResult::Rejected { reason } => {
            warn!(
                request_id = %request_id,
                service = %grpc_service,
                method = %grpc_method,
                "NATS ingress: Unauthenticated request rejected: {reason}"
            );
            audit_event(
                "auth_rejected",
                &request_id,
                &correlation_id,
                &grpc_service,
                &grpc_method,
                "",
                ResponseStatus::Unauthenticated,
            );
            return make_error_response(
                &request_id,
                &correlation_id,
                ResponseStatus::Unauthenticated,
                "UNAUTHENTICATED",
                &reason,
            );
        }
    };

    if is_deadline_exceeded(envelope.deadline_unix_ms) {
        warn!(
            request_id = %request_id,
            deadline_unix_ms = envelope.deadline_unix_ms,
            "NATS ingress: Request arrived past deadline"
        );
        audit_event(
            "deadline_exceeded",
            &request_id,
            &correlation_id,
            &grpc_service,
            &grpc_method,
            &principal_id,
            ResponseStatus::Timeout,
        );
        return make_error_response(
            &request_id,
            &correlation_id,
            ResponseStatus::Timeout,
            "DEADLINE_EXCEEDED",
            "request deadline exceeded before processing",
        );
    }

    let timeout = effective_timeout(envelope.deadline_unix_ms, config.default_timeout_ms);
    let ctx = DispatchContext {
        request_id: request_id.clone(),
        correlation_id: correlation_id.clone(),
        grpc_service: grpc_service.clone(),
        grpc_method: grpc_method.clone(),
        principal_id: principal_id.clone(),
        deadline_unix_ms: envelope.deadline_unix_ms,
        payload: envelope.payload.clone(),
    };

    let dispatch_result = match tokio::time::timeout(timeout, dispatcher.dispatch(ctx.clone())).await {
        Ok(result) => result,
        Err(_elapsed) => {
            warn!(
                request_id = %request_id,
                service = %grpc_service,
                method = %grpc_method,
                "NATS ingress: Dispatch timed out"
            );
            audit_event(
                "dispatch_timeout",
                &request_id,
                &correlation_id,
                &grpc_service,
                &grpc_method,
                &principal_id,
                ResponseStatus::Timeout,
            );
            DispatchResult::timeout()
        }
    };

    let response = dispatch_result.into_response(&ctx);
    audit_event(
        if response.status() == ResponseStatus::Ok {
            "request_completed"
        } else {
            "request_failed"
        },
        &request_id,
        &correlation_id,
        &grpc_service,
        &grpc_method,
        &principal_id,
        response.status(),
    );

    response
}

/// Send an encoded response envelope to the given reply subject.
async fn send_response(
    client: &async_nats::Client,
    reply_subject: &str,
    response: &ControlResponseEnvelope,
) {
    let encoded = response.encode_to_vec();
    if let Err(e) = client
        .publish(reply_subject.to_string(), encoded.into())
        .await
    {
        error!(
            reply_subject = %reply_subject,
            request_id = %response.request_id,
            error = %e,
            "NATS ingress: Failed to publish response"
        );
    }
}

/// Build an error response envelope with the given status and message.
pub(crate) fn make_error_response(
    request_id: &str,
    correlation_id: &str,
    status: ResponseStatus,
    error_code: &str,
    error_message: &str,
) -> ControlResponseEnvelope {
    ControlResponseEnvelope {
        request_id: request_id.to_string(),
        correlation_id: correlation_id.to_string(),
        status: status.into(),
        error_code: error_code.to_string(),
        error_message: error_message.to_string(),
        payload: Vec::new(),
        duplicate_suppressed: false,
        responded_at: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
    }
}

/// Build a response envelope for a duplicate-suppressed request.
pub(crate) fn make_duplicate_response(
    request_id: &str,
    correlation_id: &str,
    status: ResponseStatus,
    error_code: &str,
    error_message: &str,
    payload: &[u8],
) -> ControlResponseEnvelope {
    ControlResponseEnvelope {
        request_id: request_id.to_string(),
        correlation_id: correlation_id.to_string(),
        status: status.into(),
        error_code: error_code.to_string(),
        error_message: error_message.to_string(),
        payload: payload.to_vec(),
        duplicate_suppressed: true,
        responded_at: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
    }
}

/// Check if the request deadline has already been exceeded.
///
/// Returns `false` if deadline_unix_ms is 0 or negative (no deadline).
pub(crate) fn is_deadline_exceeded(deadline_unix_ms: i64) -> bool {
    if deadline_unix_ms <= 0 {
        return false;
    }
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    now_ms > deadline_unix_ms
}

/// Calculate the effective timeout for dispatch based on deadline or config default.
pub(crate) fn effective_timeout(deadline_unix_ms: i64, default_timeout_ms: u64) -> Duration {
    if deadline_unix_ms <= 0 {
        return Duration::from_millis(default_timeout_ms);
    }

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    let remaining = deadline_unix_ms - now_ms;

    if remaining <= 0 {
        // Should have been caught by is_deadline_exceeded, but be safe
        Duration::from_millis(1)
    } else {
        Duration::from_millis(remaining as u64)
    }
}

/// Emit an audit telemetry event for a control ingress outcome.
///
/// Uses structured tracing so that events are captured by any configured
/// tracing subscriber (and can be forwarded to NATS observability in WP07).
pub(crate) fn audit_event(
    event: &str,
    request_id: &str,
    correlation_id: &str,
    service: &str,
    method: &str,
    principal_id: &str,
    status: ResponseStatus,
) {
    info!(
        target: "nats.control.audit",
        event = %event,
        request_id = %request_id,
        correlation_id = %correlation_id,
        service = %service,
        method = %method,
        principal_id = %principal_id,
        status = %status.as_str_name(),
        "NATS control audit"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- make_error_response tests ---

    #[test]
    fn error_response_preserves_identity() {
        let resp = make_error_response(
            "req-123",
            "corr-abc",
            ResponseStatus::Unauthenticated,
            "UNAUTHENTICATED",
            "missing principal",
        );
        assert_eq!(resp.request_id, "req-123");
        assert_eq!(resp.correlation_id, "corr-abc");
        assert_eq!(resp.status(), ResponseStatus::Unauthenticated);
        assert_eq!(resp.error_code, "UNAUTHENTICATED");
        assert_eq!(resp.error_message, "missing principal");
        assert!(!resp.duplicate_suppressed);
        assert!(resp.responded_at.is_some());
    }

    #[test]
    fn error_response_handles_empty_identity() {
        let resp = make_error_response(
            "",
            "",
            ResponseStatus::InvalidRequest,
            "DECODE_FAILED",
            "bad bytes",
        );
        assert_eq!(resp.request_id, "");
        assert_eq!(resp.status(), ResponseStatus::InvalidRequest);
    }

    #[test]
    fn error_response_all_status_codes() {
        let statuses = [
            ResponseStatus::Ok,
            ResponseStatus::InvalidRequest,
            ResponseStatus::Unauthenticated,
            ResponseStatus::Timeout,
            ResponseStatus::TransportUnavailable,
            ResponseStatus::InternalError,
        ];
        for status in statuses {
            let resp = make_error_response("r", "c", status, "code", "msg");
            assert_eq!(resp.status(), status);
        }
    }

    // --- make_duplicate_response tests ---

    #[test]
    fn duplicate_response_has_flag_set() {
        let resp = make_duplicate_response(
            "req-dup",
            "corr-dup",
            ResponseStatus::Ok,
            "",
            "cached response",
            b"cached-payload",
        );
        assert!(resp.duplicate_suppressed);
        assert_eq!(resp.request_id, "req-dup");
        assert_eq!(resp.payload, b"cached-payload");
    }

    #[test]
    fn duplicate_response_error_preserves_info() {
        let resp = make_duplicate_response(
            "req-dup",
            "corr-dup",
            ResponseStatus::InternalError,
            "HANDLER_FAILED",
            "something broke",
            &[],
        );
        assert!(resp.duplicate_suppressed);
        assert_eq!(resp.status(), ResponseStatus::InternalError);
        assert_eq!(resp.error_code, "HANDLER_FAILED");
    }

    // --- IngressConfig tests ---

    #[test]
    fn ingress_config_defaults() {
        let config = IngressConfig::default();
        assert_eq!(config.default_timeout_ms, 5000);
    }

    // --- Deadline check tests ---

    #[test]
    fn deadline_zero_not_exceeded() {
        assert!(!is_deadline_exceeded(0));
    }

    #[test]
    fn deadline_negative_not_exceeded() {
        assert!(!is_deadline_exceeded(-1));
    }

    #[test]
    fn deadline_in_past_is_exceeded() {
        // 1000ms after epoch — definitely in the past
        assert!(is_deadline_exceeded(1000));
    }

    #[test]
    fn deadline_far_future_not_exceeded() {
        // Year ~2100
        assert!(!is_deadline_exceeded(4_102_444_800_000));
    }

    // --- Effective timeout tests ---

    #[test]
    fn timeout_uses_default_when_no_deadline() {
        let timeout = effective_timeout(0, 5000);
        assert_eq!(timeout, Duration::from_millis(5000));
    }

    #[test]
    fn timeout_uses_default_when_negative_deadline() {
        let timeout = effective_timeout(-1, 3000);
        assert_eq!(timeout, Duration::from_millis(3000));
    }

    #[test]
    fn timeout_uses_remaining_from_future_deadline() {
        let future_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            + 10_000;
        let timeout = effective_timeout(future_ms, 5000);
        // Should be roughly 10 seconds (with tolerance for test execution)
        assert!(timeout.as_millis() > 9000);
        assert!(timeout.as_millis() <= 10_100);
    }

    #[test]
    fn timeout_minimum_when_past_deadline() {
        let timeout = effective_timeout(1000, 5000);
        assert_eq!(timeout, Duration::from_millis(1));
    }

    // --- Audit event tests ---

    #[test]
    fn audit_event_does_not_panic() {
        // Just verify it doesn't panic with various inputs
        audit_event(
            "test_event",
            "req-1",
            "corr-1",
            "vm",
            "CreateVm",
            "admin",
            ResponseStatus::Ok,
        );
        audit_event(
            "test_reject",
            "",
            "",
            "",
            "",
            "",
            ResponseStatus::Unauthenticated,
        );
    }

    // --- Payload size guardrail tests (T046) ---

    #[test]
    fn ingress_config_max_payload_default() {
        let config = IngressConfig::default();
        assert_eq!(config.max_payload_bytes, crate::MAX_CONTROL_PAYLOAD_BYTES);
        assert_eq!(config.max_payload_bytes, 4 * 1024 * 1024);
    }

    #[test]
    fn ingress_config_custom_max_payload() {
        let config = IngressConfig {
            max_payload_bytes: 1024,
            ..Default::default()
        };
        assert_eq!(config.max_payload_bytes, 1024);
    }

    // --- Serialization roundtrip for error responses ---

    #[test]
    fn error_response_roundtrip() {
        let resp = make_error_response(
            "req-rt",
            "corr-rt",
            ResponseStatus::InternalError,
            "HANDLER_FAILED",
            "something went wrong",
        );
        let encoded = resp.encode_to_vec();
        let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.request_id, "req-rt");
        assert_eq!(decoded.correlation_id, "corr-rt");
        assert_eq!(decoded.status(), ResponseStatus::InternalError);
        assert_eq!(decoded.error_code, "HANDLER_FAILED");
        assert_eq!(decoded.error_message, "something went wrong");
        assert!(!decoded.duplicate_suppressed);
    }

    // --- Duplicate response roundtrip ---

    #[test]
    fn duplicate_response_roundtrip() {
        let resp = make_duplicate_response(
            "req-dup-rt",
            "corr-dup-rt",
            ResponseStatus::Ok,
            "",
            "",
            b"snapshot",
        );
        let encoded = resp.encode_to_vec();
        let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.request_id, "req-dup-rt");
        assert!(decoded.duplicate_suppressed);
        assert_eq!(decoded.payload, b"snapshot");
    }
}
