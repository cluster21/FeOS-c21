// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! WP08 T046: Integration tests for phase-1 guardrails.
//!
//! Tests explicit behavior for:
//! - Unknown service/method pairs
//! - Oversized payload rejection
//! - Streaming method rejection
//! - Unauthenticated request rejection

use feos_nats::control::dispatch::{
    register_streaming_unsupported, ControlDispatcher, DispatchContext, DispatchResult,
    RegistryDispatcher,
};
use feos_nats::control::adapters::registry;
use feos_proto::nats_control::ResponseStatus;

fn test_ctx(service: &str, method: &str) -> DispatchContext {
    DispatchContext {
        request_id: "guardrail-test".into(),
        correlation_id: "corr-guardrail".into(),
        grpc_service: service.into(),
        grpc_method: method.into(),
        principal_id: "admin@cluster".into(),
        deadline_unix_ms: 0,
        payload: vec![],
    }
}

// --- T046: Unknown method guardrails ---

#[tokio::test]
async fn unknown_service_returns_explicit_error() {
    let dispatcher = RegistryDispatcher::new();
    let ctx = test_ctx("com.example.Unknown", "DoSomething");
    let result = dispatcher.dispatch(ctx).await;

    assert_eq!(result.status, ResponseStatus::InvalidRequest);
    assert_eq!(result.error_code, "UNKNOWN_METHOD");
    assert!(result.error_message.contains("unknown"));
}

#[tokio::test]
async fn known_service_unknown_method_returns_explicit_error() {
    let dispatcher = RegistryDispatcher::new();
    let ctx = test_ctx("feos.vm.vmm.api.v1.VMService", "NonexistentRpc");
    let result = dispatcher.dispatch(ctx).await;

    assert_eq!(result.status, ResponseStatus::InvalidRequest);
    assert_eq!(result.error_code, "UNKNOWN_METHOD");
    assert!(result.error_message.contains("NonexistentRpc"));
}

#[tokio::test]
async fn empty_service_name_returns_unknown_method() {
    let dispatcher = RegistryDispatcher::new();
    let ctx = test_ctx("", "CreateVm");
    let result = dispatcher.dispatch(ctx).await;

    assert_eq!(result.status, ResponseStatus::InvalidRequest);
    assert_eq!(result.error_code, "UNKNOWN_METHOD");
}

// --- T046: Streaming method rejection guardrails ---

#[tokio::test]
async fn streaming_methods_return_explicit_unsupported_error() {
    let mut dispatcher = RegistryDispatcher::new();
    register_streaming_unsupported(&mut dispatcher, "vm");
    register_streaming_unsupported(&mut dispatcher, "container");
    register_streaming_unsupported(&mut dispatcher, "host");
    register_streaming_unsupported(&mut dispatcher, "image");

    // Test each streaming method gets explicit rejection
    for method in registry::streaming_methods() {
        let fq_service = match method.service {
            "vm" => "feos.vm.vmm.api.v1.VMService",
            "container" => "feos.container.v1.ContainerService",
            "host" => "feos.host.v1.HostService",
            "image" => "feos.image.vmm.api.v1.ImageService",
            _ => continue,
        };

        let ctx = test_ctx(fq_service, method.method);
        let result = dispatcher.dispatch(ctx).await;

        assert_eq!(
            result.status,
            ResponseStatus::InvalidRequest,
            "streaming method {}/{} should return InvalidRequest",
            method.service,
            method.method,
        );
        assert_eq!(
            result.error_code, "STREAMING_UNSUPPORTED",
            "streaming method {}/{} should have STREAMING_UNSUPPORTED error code",
            method.service,
            method.method,
        );
        assert!(
            result.error_message.contains("phase 1"),
            "streaming method {}/{} error message should mention phase 1",
            method.service,
            method.method,
        );
    }
}

#[tokio::test]
async fn all_streaming_methods_are_accounted_for() {
    let count = registry::streaming_methods().count();
    // VM: StreamVmEvents, StreamVmConsole (2)
    // Container: StreamContainerLogs, StreamContainerEvents (2)
    // Host: StreamKernelLogs, StreamFeOSLogs (2)
    // Image: WatchImageStatus (1)
    // Task: none (0)
    assert_eq!(count, 7, "Expected 7 streaming methods total");
}

// --- T046: Payload size limit constant ---

#[test]
fn max_payload_constant_is_4mib() {
    assert_eq!(feos_nats::MAX_CONTROL_PAYLOAD_BYTES, 4 * 1024 * 1024);
}

// --- T046: Auth guardrail (unauthenticated rejection) ---

#[test]
fn unauthenticated_request_is_rejected() {
    use feos_nats::control::auth::{check_authentication, AuthResult};
    use feos_proto::nats_control::ControlRequestEnvelope;

    let envelope = ControlRequestEnvelope {
        request_id: "req-unauth".into(),
        grpc_service: "feos.vm.vmm.api.v1.VMService".into(),
        grpc_method: "CreateVm".into(),
        principal_id: "".into(),
        ..Default::default()
    };

    let result = check_authentication(&envelope);
    assert!(matches!(result, AuthResult::Rejected { .. }));
}

#[test]
fn authenticated_request_is_accepted() {
    use feos_nats::control::auth::{check_authentication, AuthResult};
    use feos_proto::nats_control::ControlRequestEnvelope;

    let envelope = ControlRequestEnvelope {
        request_id: "req-auth".into(),
        grpc_service: "feos.vm.vmm.api.v1.VMService".into(),
        grpc_method: "CreateVm".into(),
        principal_id: "admin@cluster".into(),
        ..Default::default()
    };

    let result = check_authentication(&envelope);
    assert!(matches!(result, AuthResult::Accepted { .. }));
}

// --- T046: Dispatch completeness verification ---

#[test]
fn full_dispatcher_has_all_methods_covered() {
    let mut dispatcher = RegistryDispatcher::new();

    // Register all unary methods as stubs
    for method in registry::unary_methods() {
        dispatcher.register(method.service, method.method, |_ctx| async {
            DispatchResult::ok(vec![])
        });
    }

    // Register all streaming methods as unsupported
    register_streaming_unsupported(&mut dispatcher, "vm");
    register_streaming_unsupported(&mut dispatcher, "container");
    register_streaming_unsupported(&mut dispatcher, "host");
    register_streaming_unsupported(&mut dispatcher, "image");

    let report = registry::check_completeness(&dispatcher);
    assert!(
        report.is_complete(),
        "Missing unary: {:?}, Missing streaming: {:?}",
        report.missing_unary,
        report.missing_streaming,
    );
    assert_eq!(report.total_unary, 36);
    assert_eq!(report.total_streaming, 7);
}

// --- T048: gRPC additive behavior validation ---

#[test]
fn disabled_nats_config_produces_no_behavior() {
    let config = feos_nats::config::NatsTransportConfig::default();
    assert!(!config.enabled);
    assert!(config.validate().is_empty());
}

#[tokio::test]
async fn disabled_nats_adapter_returns_none() {
    let config = feos_nats::config::NatsTransportConfig::default();
    let adapter = feos_nats::NatsAdapter::try_init(config).await;
    assert!(adapter.is_none());
}
