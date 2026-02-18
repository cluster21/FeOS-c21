use feos_nats::control::dispatch::{ControlDispatcher, DispatchContext, DispatchResult};
use feos_nats::control::ingress::{
    process_envelope, process_raw_payload, IngressConfig, MAX_CONTROL_PAYLOAD_BYTES,
};
use feos_proto::nats_control::{ControlRequestEnvelope, ResponseStatus};
use prost::Message;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy)]
enum StubMode {
    ImmediateOk,
    DelayedOk(Duration),
}

struct StubDispatcher {
    mode: StubMode,
    calls: Arc<AtomicUsize>,
}

impl StubDispatcher {
    fn new(mode: StubMode) -> Self {
        Self {
            mode,
            calls: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl ControlDispatcher for StubDispatcher {
    fn dispatch(
        &self,
        _ctx: DispatchContext,
    ) -> Pin<Box<dyn Future<Output = DispatchResult> + Send + '_>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            StubMode::ImmediateOk => Box::pin(async { DispatchResult::ok(b"ok".to_vec()) }),
            StubMode::DelayedOk(delay) => Box::pin(async move {
                tokio::time::sleep(delay).await;
                DispatchResult::ok(b"ok".to_vec())
            }),
        }
    }
}

fn valid_envelope() -> ControlRequestEnvelope {
    ControlRequestEnvelope {
        request_id: "req-123".to_string(),
        correlation_id: "corr-abc".to_string(),
        grpc_service: "feos.vm.vmm.api.v1.VMService".to_string(),
        grpc_method: "CreateVm".to_string(),
        principal_id: "svc:controller".to_string(),
        deadline_unix_ms: 0,
        payload: b"request".to_vec(),
        ..Default::default()
    }
}

#[tokio::test]
async fn valid_authenticated_flow_returns_ok_response() {
    let dispatcher = Arc::new(StubDispatcher::new(StubMode::ImmediateOk));
    let envelope = valid_envelope();

    let response = process_envelope(
        envelope,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 250,
        },
    )
    .await;

    assert_eq!(response.status(), ResponseStatus::Ok);
    assert_eq!(response.request_id, "req-123");
    assert_eq!(response.correlation_id, "corr-abc");
    assert_eq!(response.payload, b"ok");
    assert_eq!(dispatcher.call_count(), 1);
}

#[tokio::test]
async fn malformed_envelope_returns_invalid_request() {
    let dispatcher = Arc::new(StubDispatcher::new(StubMode::ImmediateOk));
    let raw = vec![0xff, 0x00, 0x42, 0x99];

    let response = process_raw_payload(
        &raw,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 250,
        },
    )
    .await;

    assert_eq!(response.status(), ResponseStatus::InvalidRequest);
    assert_eq!(response.error_code, "DECODE_FAILED");
    assert_eq!(dispatcher.call_count(), 0);
}

#[tokio::test]
async fn missing_principal_returns_unauthenticated() {
    let dispatcher = Arc::new(StubDispatcher::new(StubMode::ImmediateOk));
    let mut envelope = valid_envelope();
    envelope.principal_id = "   ".to_string();

    let response = process_envelope(
        envelope,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 250,
        },
    )
    .await;

    assert_eq!(response.status(), ResponseStatus::Unauthenticated);
    assert_eq!(response.error_code, "UNAUTHENTICATED");
    assert_eq!(dispatcher.call_count(), 0);
}

#[tokio::test]
async fn dispatch_timeout_maps_to_timeout_status() {
    let dispatcher = Arc::new(StubDispatcher::new(StubMode::DelayedOk(
        Duration::from_millis(100),
    )));
    let envelope = valid_envelope();

    let response = process_envelope(
        envelope,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 5,
        },
    )
    .await;

    assert_eq!(response.status(), ResponseStatus::Timeout);
    assert_eq!(response.error_code, "DEADLINE_EXCEEDED");
    assert_eq!(dispatcher.call_count(), 1);
}

#[tokio::test]
async fn oversized_payload_returns_invalid_request() {
    let dispatcher = Arc::new(StubDispatcher::new(StubMode::ImmediateOk));
    // Create a payload that exceeds MAX_CONTROL_PAYLOAD_BYTES
    let oversized = vec![0u8; MAX_CONTROL_PAYLOAD_BYTES + 1];

    let response = process_raw_payload(
        &oversized,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 250,
        },
    )
    .await;

    assert_eq!(response.status(), ResponseStatus::InvalidRequest);
    assert_eq!(response.error_code, "PAYLOAD_TOO_LARGE");
    assert!(response.error_message.contains("exceeds maximum"));
    assert_eq!(dispatcher.call_count(), 0);
}

#[tokio::test]
async fn payload_at_max_size_is_accepted() {
    // A payload exactly at MAX_CONTROL_PAYLOAD_BYTES should be accepted
    // (even though it won't decode as a valid protobuf, it should pass
    // the size check and fail at decode instead)
    let dispatcher = Arc::new(StubDispatcher::new(StubMode::ImmediateOk));
    let at_limit = vec![0u8; MAX_CONTROL_PAYLOAD_BYTES];

    let response = process_raw_payload(
        &at_limit,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 250,
        },
    )
    .await;

    // Should fail at decode, not at size check
    assert_eq!(response.status(), ResponseStatus::InvalidRequest);
    assert_eq!(response.error_code, "DECODE_FAILED");
}

#[tokio::test]
async fn empty_principal_not_dispatched() {
    let dispatcher = Arc::new(StubDispatcher::new(StubMode::ImmediateOk));
    let mut envelope = valid_envelope();
    envelope.principal_id = String::new();

    let response = process_envelope(
        envelope,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 250,
        },
    )
    .await;

    assert_eq!(response.status(), ResponseStatus::Unauthenticated);
    // Critically: dispatcher was never called
    assert_eq!(dispatcher.call_count(), 0);
}

#[tokio::test]
async fn deadline_in_past_returns_timeout() {
    let dispatcher = Arc::new(StubDispatcher::new(StubMode::ImmediateOk));
    let mut envelope = valid_envelope();
    // Set deadline to 1 second after epoch — definitely in the past
    envelope.deadline_unix_ms = 1000;

    let response = process_envelope(
        envelope,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 5000,
        },
    )
    .await;

    assert_eq!(response.status(), ResponseStatus::Timeout);
    assert_eq!(response.error_code, "DEADLINE_EXCEEDED");
    // Dispatcher should not be called for expired deadlines
    assert_eq!(dispatcher.call_count(), 0);
}

#[tokio::test]
async fn response_preserves_identity_on_all_paths() {
    let dispatcher = Arc::new(StubDispatcher::new(StubMode::ImmediateOk));

    // Valid path
    let envelope = valid_envelope();
    let response = process_envelope(
        envelope,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 250,
        },
    )
    .await;
    assert_eq!(response.request_id, "req-123");
    assert_eq!(response.correlation_id, "corr-abc");

    // Auth rejection path
    let mut envelope = valid_envelope();
    envelope.principal_id = String::new();
    let response = process_envelope(
        envelope,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 250,
        },
    )
    .await;
    assert_eq!(response.request_id, "req-123");
    assert_eq!(response.correlation_id, "corr-abc");
}

#[tokio::test]
async fn unknown_method_returns_invalid_request() {
    // RegistryDispatcher with no handlers registered
    let dispatcher = Arc::new(feos_nats::control::dispatch::RegistryDispatcher::new());
    let envelope = valid_envelope();

    let response = process_envelope(
        envelope,
        dispatcher,
        IngressConfig {
            default_timeout_ms: 250,
        },
    )
    .await;

    assert_eq!(response.status(), ResponseStatus::InvalidRequest);
    assert_eq!(response.error_code, "UNKNOWN_METHOD");
}

#[tokio::test]
async fn valid_envelope_roundtrip_through_raw_payload() {
    let dispatcher = Arc::new(StubDispatcher::new(StubMode::ImmediateOk));
    let envelope = valid_envelope();
    let encoded = envelope.encode_to_vec();

    let response = process_raw_payload(
        &encoded,
        dispatcher.clone(),
        IngressConfig {
            default_timeout_ms: 250,
        },
    )
    .await;

    assert_eq!(response.status(), ResponseStatus::Ok);
    assert_eq!(response.request_id, "req-123");
    assert_eq!(response.correlation_id, "corr-abc");
    assert_eq!(dispatcher.call_count(), 1);
}
