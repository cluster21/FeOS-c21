// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

pub mod vm_service {
    tonic::include_proto!("feos.vm.vmm.api.v1");
}
pub mod host_service {
    tonic::include_proto!("feos.host.v1");
}
pub mod image_service {
    tonic::include_proto!("feos.image.vmm.api.v1");
}
pub mod task_service {
    tonic::include_proto!("feos.task.v1");
}
pub mod container_service {
    tonic::include_proto!("feos.container.v1");
}

#[cfg(feature = "nats")]
pub mod nats_control {
    tonic::include_proto!("feos.nats.control.v1");
}

#[cfg(feature = "nats")]
pub mod nats_observability {
    tonic::include_proto!("feos.nats.observability.v1");
}

#[cfg(all(test, feature = "nats"))]
mod nats_transport_tests {
    use prost::Message;

    use crate::nats_control::{ControlRequestEnvelope, ControlResponseEnvelope, ResponseStatus};
    use crate::nats_observability::{LogTransportEvent, MetricTransportEvent, MetricType};

    // --- ControlRequestEnvelope roundtrip tests ---

    #[test]
    fn control_request_envelope_roundtrip() {
        let original = ControlRequestEnvelope {
            request_id: "req-001".into(),
            correlation_id: "corr-abc".into(),
            grpc_service: "feos.vm.vmm.api.v1.VMService".into(),
            grpc_method: "CreateVm".into(),
            deadline_unix_ms: 1700000000000,
            principal_id: "admin@cluster".into(),
            payload: b"serialized-request-bytes".to_vec(),
            metadata: [("trace".into(), "val".into())].into_iter().collect(),
            created_at: Some(prost_types::Timestamp {
                seconds: 1700000000,
                nanos: 123_000_000,
            }),
        };

        let encoded = original.encode_to_vec();
        let decoded = ControlRequestEnvelope::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.request_id, "req-001");
        assert_eq!(decoded.correlation_id, "corr-abc");
        assert_eq!(decoded.grpc_service, "feos.vm.vmm.api.v1.VMService");
        assert_eq!(decoded.grpc_method, "CreateVm");
        assert_eq!(decoded.deadline_unix_ms, 1700000000000);
        assert_eq!(decoded.principal_id, "admin@cluster");
        assert_eq!(decoded.payload, b"serialized-request-bytes");
        assert_eq!(decoded.metadata.get("trace").unwrap(), "val");
        assert_eq!(decoded.created_at.unwrap().seconds, 1700000000);
        assert_eq!(decoded.created_at.unwrap().nanos, 123_000_000);
    }

    #[test]
    fn control_request_envelope_minimal_roundtrip() {
        let original = ControlRequestEnvelope {
            request_id: "req-min".into(),
            grpc_service: "feos.host.v1.HostService".into(),
            grpc_method: "Hostname".into(),
            principal_id: "svc@internal".into(),
            ..Default::default()
        };

        let encoded = original.encode_to_vec();
        let decoded = ControlRequestEnvelope::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.request_id, "req-min");
        assert_eq!(decoded.grpc_service, "feos.host.v1.HostService");
        assert_eq!(decoded.grpc_method, "Hostname");
        assert_eq!(decoded.principal_id, "svc@internal");
        assert_eq!(decoded.deadline_unix_ms, 0);
        assert!(decoded.payload.is_empty());
        assert!(decoded.metadata.is_empty());
        assert!(decoded.created_at.is_none());
    }

    #[test]
    fn control_request_envelope_empty_payload() {
        let original = ControlRequestEnvelope {
            request_id: "req-empty".into(),
            grpc_service: "feos.task.v1.TaskService".into(),
            grpc_method: "Wait".into(),
            principal_id: "admin".into(),
            payload: vec![],
            ..Default::default()
        };

        let encoded = original.encode_to_vec();
        let decoded = ControlRequestEnvelope::decode(encoded.as_slice()).unwrap();

        assert!(decoded.payload.is_empty());
    }

    // --- ControlResponseEnvelope roundtrip tests ---

    #[test]
    fn control_response_envelope_ok_roundtrip() {
        let original = ControlResponseEnvelope {
            request_id: "req-001".into(),
            correlation_id: "corr-abc".into(),
            status: ResponseStatus::Ok.into(),
            error_code: String::new(),
            error_message: String::new(),
            payload: b"response-bytes".to_vec(),
            duplicate_suppressed: false,
            responded_at: Some(prost_types::Timestamp {
                seconds: 1700000001,
                nanos: 0,
            }),
        };

        let encoded = original.encode_to_vec();
        let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.request_id, "req-001");
        assert_eq!(decoded.correlation_id, "corr-abc");
        assert_eq!(decoded.status(), ResponseStatus::Ok);
        assert!(decoded.error_code.is_empty());
        assert!(decoded.error_message.is_empty());
        assert_eq!(decoded.payload, b"response-bytes");
        assert!(!decoded.duplicate_suppressed);
        assert_eq!(decoded.responded_at.unwrap().seconds, 1700000001);
    }

    #[test]
    fn control_response_envelope_error_roundtrip() {
        let original = ControlResponseEnvelope {
            request_id: "req-err".into(),
            correlation_id: "corr-err".into(),
            status: ResponseStatus::InternalError.into(),
            error_code: "VM_CREATE_FAILED".into(),
            error_message: "disk image not found".into(),
            payload: vec![],
            duplicate_suppressed: false,
            responded_at: None,
        };

        let encoded = original.encode_to_vec();
        let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.status(), ResponseStatus::InternalError);
        assert_eq!(decoded.error_code, "VM_CREATE_FAILED");
        assert_eq!(decoded.error_message, "disk image not found");
        assert!(decoded.payload.is_empty());
    }

    #[test]
    fn control_response_envelope_unauthenticated() {
        let original = ControlResponseEnvelope {
            request_id: "req-unauth".into(),
            status: ResponseStatus::Unauthenticated.into(),
            error_message: "missing principal_id".into(),
            ..Default::default()
        };

        let encoded = original.encode_to_vec();
        let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.status(), ResponseStatus::Unauthenticated);
        assert_eq!(decoded.error_message, "missing principal_id");
    }

    #[test]
    fn control_response_envelope_duplicate_suppressed() {
        let original = ControlResponseEnvelope {
            request_id: "req-dup".into(),
            status: ResponseStatus::Ok.into(),
            payload: b"cached-response".to_vec(),
            duplicate_suppressed: true,
            ..Default::default()
        };

        let encoded = original.encode_to_vec();
        let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

        assert!(decoded.duplicate_suppressed);
        assert_eq!(decoded.status(), ResponseStatus::Ok);
        assert_eq!(decoded.payload, b"cached-response");
    }

    #[test]
    fn control_response_envelope_timeout() {
        let original = ControlResponseEnvelope {
            request_id: "req-timeout".into(),
            status: ResponseStatus::Timeout.into(),
            error_message: "deadline exceeded".into(),
            ..Default::default()
        };

        let encoded = original.encode_to_vec();
        let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.status(), ResponseStatus::Timeout);
    }

    #[test]
    fn control_response_envelope_transport_unavailable() {
        let original = ControlResponseEnvelope {
            request_id: "req-unavail".into(),
            status: ResponseStatus::TransportUnavailable.into(),
            ..Default::default()
        };

        let encoded = original.encode_to_vec();
        let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.status(), ResponseStatus::TransportUnavailable);
    }

    #[test]
    fn control_response_envelope_invalid_request() {
        let original = ControlResponseEnvelope {
            request_id: "req-invalid".into(),
            status: ResponseStatus::InvalidRequest.into(),
            error_message: "unknown method".into(),
            ..Default::default()
        };

        let encoded = original.encode_to_vec();
        let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.status(), ResponseStatus::InvalidRequest);
    }

    // --- ResponseStatus enum coverage ---

    #[test]
    fn response_status_all_values_roundtrip() {
        let statuses = [
            ResponseStatus::Unspecified,
            ResponseStatus::Ok,
            ResponseStatus::InvalidRequest,
            ResponseStatus::Unauthenticated,
            ResponseStatus::Timeout,
            ResponseStatus::TransportUnavailable,
            ResponseStatus::InternalError,
        ];

        for status in statuses {
            let original = ControlResponseEnvelope {
                request_id: format!("req-status-{}", status.as_str_name()),
                status: status.into(),
                ..Default::default()
            };

            let encoded = original.encode_to_vec();
            let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

            assert_eq!(decoded.status(), status);
        }
    }

    // --- LogTransportEvent roundtrip tests ---

    #[test]
    fn log_transport_event_roundtrip() {
        let original = LogTransportEvent {
            event_id: "log-001".into(),
            timestamp: Some(prost_types::Timestamp {
                seconds: 1700000000,
                nanos: 500_000_000,
            }),
            node_id: "node-alpha".into(),
            level: "INFO".into(),
            target: "feos::control::ingress".into(),
            message: "Request dispatched successfully".into(),
            correlation_id: "corr-abc".into(),
            attributes: [
                ("service".into(), "vm".into()),
                ("method".into(), "CreateVm".into()),
            ]
            .into_iter()
            .collect(),
        };

        let encoded = original.encode_to_vec();
        let decoded = LogTransportEvent::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.event_id, "log-001");
        assert_eq!(decoded.node_id, "node-alpha");
        assert_eq!(decoded.level, "INFO");
        assert_eq!(decoded.target, "feos::control::ingress");
        assert_eq!(decoded.message, "Request dispatched successfully");
        assert_eq!(decoded.correlation_id, "corr-abc");
        assert_eq!(decoded.attributes.len(), 2);
        assert_eq!(decoded.attributes.get("service").unwrap(), "vm");
        assert_eq!(decoded.attributes.get("method").unwrap(), "CreateVm");
        assert_eq!(decoded.timestamp.unwrap().seconds, 1700000000);
    }

    #[test]
    fn log_transport_event_minimal() {
        let original = LogTransportEvent {
            event_id: "log-min".into(),
            level: "ERROR".into(),
            message: "something failed".into(),
            node_id: "node-1".into(),
            ..Default::default()
        };

        let encoded = original.encode_to_vec();
        let decoded = LogTransportEvent::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.event_id, "log-min");
        assert_eq!(decoded.level, "ERROR");
        assert_eq!(decoded.message, "something failed");
        assert!(decoded.correlation_id.is_empty());
        assert!(decoded.attributes.is_empty());
        assert!(decoded.timestamp.is_none());
    }

    // --- MetricTransportEvent roundtrip tests ---

    #[test]
    fn metric_transport_event_counter_roundtrip() {
        let original = MetricTransportEvent {
            event_id: "metric-001".into(),
            timestamp: Some(prost_types::Timestamp {
                seconds: 1700000000,
                nanos: 0,
            }),
            node_id: "node-alpha".into(),
            metric_name: "nats.control.requests.total".into(),
            metric_type: MetricType::Counter.into(),
            value: 42.0,
            unit: "1".into(),
            correlation_id: String::new(),
            attributes: [("service".into(), "vm".into())].into_iter().collect(),
        };

        let encoded = original.encode_to_vec();
        let decoded = MetricTransportEvent::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.event_id, "metric-001");
        assert_eq!(decoded.node_id, "node-alpha");
        assert_eq!(decoded.metric_name, "nats.control.requests.total");
        assert_eq!(decoded.metric_type(), MetricType::Counter);
        assert!((decoded.value - 42.0).abs() < f64::EPSILON);
        assert_eq!(decoded.unit, "1");
        assert_eq!(decoded.attributes.get("service").unwrap(), "vm");
    }

    #[test]
    fn metric_transport_event_gauge_roundtrip() {
        let original = MetricTransportEvent {
            event_id: "metric-gauge".into(),
            metric_name: "system.memory.available".into(),
            metric_type: MetricType::Gauge.into(),
            value: 8192.5,
            unit: "MiB".into(),
            node_id: "node-beta".into(),
            ..Default::default()
        };

        let encoded = original.encode_to_vec();
        let decoded = MetricTransportEvent::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.metric_type(), MetricType::Gauge);
        assert!((decoded.value - 8192.5).abs() < f64::EPSILON);
        assert_eq!(decoded.unit, "MiB");
    }

    #[test]
    fn metric_transport_event_histogram_roundtrip() {
        let original = MetricTransportEvent {
            event_id: "metric-hist".into(),
            metric_name: "nats.control.request.duration".into(),
            metric_type: MetricType::Histogram.into(),
            value: 15.7,
            unit: "ms".into(),
            node_id: "node-gamma".into(),
            ..Default::default()
        };

        let encoded = original.encode_to_vec();
        let decoded = MetricTransportEvent::decode(encoded.as_slice()).unwrap();

        assert_eq!(decoded.metric_type(), MetricType::Histogram);
        assert!((decoded.value - 15.7).abs() < f64::EPSILON);
        assert_eq!(decoded.unit, "ms");
    }

    // --- MetricType enum coverage ---

    #[test]
    fn metric_type_all_values_roundtrip() {
        let types = [
            MetricType::Unspecified,
            MetricType::Counter,
            MetricType::Gauge,
            MetricType::Histogram,
        ];

        for mt in types {
            let original = MetricTransportEvent {
                event_id: format!("metric-type-{}", mt.as_str_name()),
                metric_name: "test.metric".into(),
                metric_type: mt.into(),
                value: 1.0,
                node_id: "node-test".into(),
                ..Default::default()
            };

            let encoded = original.encode_to_vec();
            let decoded = MetricTransportEvent::decode(encoded.as_slice()).unwrap();

            assert_eq!(decoded.metric_type(), mt);
        }
    }

    // --- Cross-envelope payload embedding test ---

    #[test]
    fn nested_payload_roundtrip() {
        // Simulate embedding a real proto message as payload bytes inside the envelope
        use crate::vm_service::ListVmsRequest;

        let inner_request = ListVmsRequest {};
        let inner_bytes = inner_request.encode_to_vec();

        let envelope = ControlRequestEnvelope {
            request_id: "req-nested".into(),
            grpc_service: "feos.vm.vmm.api.v1.VMService".into(),
            grpc_method: "ListVms".into(),
            principal_id: "admin".into(),
            payload: inner_bytes.clone(),
            ..Default::default()
        };

        let encoded = envelope.encode_to_vec();
        let decoded = ControlRequestEnvelope::decode(encoded.as_slice()).unwrap();

        // Decode the inner payload back to the original type
        let inner_decoded = ListVmsRequest::decode(decoded.payload.as_slice()).unwrap();
        assert_eq!(inner_request, inner_decoded);
    }

    #[test]
    fn nested_response_payload_roundtrip() {
        use crate::host_service::HostnameResponse;

        let inner_response = HostnameResponse {
            hostname: "feos-node-01".into(),
        };
        let inner_bytes = inner_response.encode_to_vec();

        let envelope = ControlResponseEnvelope {
            request_id: "req-hostname".into(),
            status: ResponseStatus::Ok.into(),
            payload: inner_bytes,
            ..Default::default()
        };

        let encoded = envelope.encode_to_vec();
        let decoded = ControlResponseEnvelope::decode(encoded.as_slice()).unwrap();

        let inner_decoded = HostnameResponse::decode(decoded.payload.as_slice()).unwrap();
        assert_eq!(inner_decoded.hostname, "feos-node-01");
    }
}
