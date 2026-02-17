// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Publish `MetricTransportEvent` messages to NATS telemetry subjects.
//!
//! The [`MetricPublisher`] transforms metric samples into protobuf
//! `MetricTransportEvent` messages and publishes them to the node's
//! telemetry metrics subject (`feos.<node_id>.telemetry.metrics`).
//!
//! Correlation enrichment is applied automatically via the correlation
//! context module when a control request is being processed.
//!
//! When NATS is unavailable, metric events are routed through the
//! [`ReliablePublisher`] which spools them to disk for later replay.

use crate::reliability::jetstream::ReliablePublisher;
use crate::subjects::SubjectBuilder;
use crate::telemetry::correlate;
use feos_proto::nats_observability::{MetricTransportEvent, MetricType};
use prost::Message;
use std::collections::HashMap;
use std::sync::Arc;
use tracing::warn;

/// Publisher for metric sample events over NATS.
///
/// Each metric event is transformed into a `MetricTransportEvent` protobuf
/// message and published to the node's telemetry metrics subject. The publisher
/// uses the [`ReliablePublisher`] for connectivity-aware routing.
#[derive(Clone)]
pub struct MetricPublisher {
    /// Subject builder for deriving the target NATS subject.
    subject_builder: SubjectBuilder,
    /// Connectivity-aware publisher (JetStream or spool fallback).
    reliable_publisher: Arc<ReliablePublisher>,
    /// Node ID for populating the `node_id` field.
    node_id: String,
}

impl MetricPublisher {
    /// Create a new metric publisher.
    pub fn new(
        subject_builder: SubjectBuilder,
        reliable_publisher: Arc<ReliablePublisher>,
    ) -> Self {
        let node_id = subject_builder.node_id().to_string();
        Self {
            subject_builder,
            reliable_publisher,
            node_id,
        }
    }

    /// Publish a metric event.
    ///
    /// Builds a `MetricTransportEvent` from the provided fields, attaches
    /// correlation context if available, serializes to protobuf, and
    /// publishes to the telemetry metrics subject.
    pub async fn publish(
        &self,
        metric_name: &str,
        metric_type: MetricType,
        value: f64,
        unit: &str,
        attributes: HashMap<String, String>,
    ) -> Result<(), String> {
        let event = self.build_event(metric_name, metric_type, value, unit, attributes);
        self.publish_event(&event).await
    }

    /// Publish a metric event with an explicit correlation ID.
    pub async fn publish_correlated(
        &self,
        metric_name: &str,
        metric_type: MetricType,
        value: f64,
        unit: &str,
        correlation_id: &str,
        attributes: HashMap<String, String>,
    ) -> Result<(), String> {
        let mut event = self.build_event(metric_name, metric_type, value, unit, attributes);
        event.correlation_id = correlation_id.to_string();
        self.publish_event(&event).await
    }

    /// Publish a counter metric (convenience).
    pub async fn publish_counter(
        &self,
        name: &str,
        value: f64,
        unit: &str,
        attributes: HashMap<String, String>,
    ) -> Result<(), String> {
        self.publish(name, MetricType::Counter, value, unit, attributes)
            .await
    }

    /// Publish a gauge metric (convenience).
    pub async fn publish_gauge(
        &self,
        name: &str,
        value: f64,
        unit: &str,
        attributes: HashMap<String, String>,
    ) -> Result<(), String> {
        self.publish(name, MetricType::Gauge, value, unit, attributes)
            .await
    }

    /// Publish a histogram metric (convenience).
    pub async fn publish_histogram(
        &self,
        name: &str,
        value: f64,
        unit: &str,
        attributes: HashMap<String, String>,
    ) -> Result<(), String> {
        self.publish(name, MetricType::Histogram, value, unit, attributes)
            .await
    }

    /// Build a `MetricTransportEvent` from provided fields.
    fn build_event(
        &self,
        metric_name: &str,
        metric_type: MetricType,
        value: f64,
        unit: &str,
        attributes: HashMap<String, String>,
    ) -> MetricTransportEvent {
        MetricTransportEvent {
            event_id: uuid::Uuid::new_v4().to_string(),
            timestamp: Some(now_timestamp()),
            node_id: self.node_id.clone(),
            metric_name: metric_name.to_string(),
            metric_type: metric_type.into(),
            value,
            unit: unit.to_string(),
            correlation_id: correlate::best_correlation_id(),
            attributes,
        }
    }

    /// Serialize and publish a pre-built event.
    async fn publish_event(&self, event: &MetricTransportEvent) -> Result<(), String> {
        let subject = self.subject_builder.telemetry_metrics_subject();
        let payload = event.encode_to_vec();

        // Use event_id as the NATS message ID for JetStream dedup
        let msg_id = Some(event.event_id.clone());

        self.reliable_publisher
            .publish(&subject, payload, msg_id)
            .await
            .map_err(|e| {
                warn!(
                    error = %e,
                    event_id = %event.event_id,
                    metric_name = %event.metric_name,
                    "MetricPublisher: Failed to publish metric event"
                );
                e.to_string()
            })
    }

    /// Get the subject this publisher writes to.
    pub fn subject(&self) -> String {
        self.subject_builder.telemetry_metrics_subject()
    }

    /// Get the node ID.
    pub fn node_id(&self) -> &str {
        &self.node_id
    }
}

/// Build a `MetricTransportEvent` from individual fields (standalone utility).
///
/// Useful for tests and integration code.
pub fn build_metric_event(
    node_id: &str,
    metric_name: &str,
    metric_type: MetricType,
    value: f64,
    unit: &str,
    correlation_id: &str,
    attributes: HashMap<String, String>,
) -> MetricTransportEvent {
    MetricTransportEvent {
        event_id: uuid::Uuid::new_v4().to_string(),
        timestamp: Some(now_timestamp()),
        node_id: node_id.to_string(),
        metric_name: metric_name.to_string(),
        metric_type: metric_type.into(),
        value,
        unit: unit.to_string(),
        correlation_id: correlation_id.to_string(),
        attributes,
    }
}

fn now_timestamp() -> prost_types::Timestamp {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    prost_types::Timestamp {
        seconds: now.as_secs() as i64,
        nanos: now.subsec_nanos() as i32,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_metric_event_populates_required_fields() {
        let event = build_metric_event(
            "node-a",
            "nats.requests.total",
            MetricType::Counter,
            42.0,
            "1",
            "",
            HashMap::new(),
        );

        assert!(!event.event_id.is_empty());
        assert!(event.timestamp.is_some());
        assert_eq!(event.node_id, "node-a");
        assert_eq!(event.metric_name, "nats.requests.total");
        assert_eq!(event.metric_type(), MetricType::Counter);
        assert!((event.value - 42.0).abs() < f64::EPSILON);
        assert_eq!(event.unit, "1");
        assert!(event.correlation_id.is_empty());
    }

    #[test]
    fn build_metric_event_with_correlation() {
        let event = build_metric_event(
            "node-b",
            "request.duration",
            MetricType::Histogram,
            15.7,
            "ms",
            "corr-xyz",
            HashMap::new(),
        );
        assert_eq!(event.correlation_id, "corr-xyz");
    }

    #[test]
    fn build_metric_event_with_attributes() {
        let mut attrs = HashMap::new();
        attrs.insert("service".to_string(), "vm".to_string());
        attrs.insert("method".to_string(), "CreateVm".to_string());

        let event = build_metric_event(
            "node-c",
            "test.metric",
            MetricType::Gauge,
            99.5,
            "MiB",
            "",
            attrs,
        );
        assert_eq!(event.attributes.len(), 2);
        assert_eq!(event.attributes.get("service").unwrap(), "vm");
    }

    #[test]
    fn build_metric_event_serializes_to_protobuf() {
        let event = build_metric_event(
            "node-a",
            "system.cpu.usage",
            MetricType::Gauge,
            78.5,
            "%",
            "corr-1",
            HashMap::new(),
        );

        let bytes = event.encode_to_vec();
        assert!(!bytes.is_empty());

        let decoded = MetricTransportEvent::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded.event_id, event.event_id);
        assert_eq!(decoded.metric_name, "system.cpu.usage");
        assert_eq!(decoded.metric_type(), MetricType::Gauge);
        assert!((decoded.value - 78.5).abs() < f64::EPSILON);
        assert_eq!(decoded.unit, "%");
        assert_eq!(decoded.correlation_id, "corr-1");
    }

    #[test]
    fn all_metric_types_serialize_correctly() {
        for mt in [
            MetricType::Counter,
            MetricType::Gauge,
            MetricType::Histogram,
        ] {
            let event = build_metric_event("n", "m", mt, 1.0, "u", "", HashMap::new());
            let bytes = event.encode_to_vec();
            let decoded = MetricTransportEvent::decode(bytes.as_slice()).unwrap();
            assert_eq!(decoded.metric_type(), mt);
        }
    }

    #[test]
    fn each_event_gets_unique_id() {
        let e1 = build_metric_event(
            "n",
            "m",
            MetricType::Counter,
            1.0,
            "u",
            "",
            HashMap::new(),
        );
        let e2 = build_metric_event(
            "n",
            "m",
            MetricType::Counter,
            1.0,
            "u",
            "",
            HashMap::new(),
        );
        assert_ne!(e1.event_id, e2.event_id);
    }

    #[test]
    fn gauge_with_fractional_value() {
        let event = build_metric_event(
            "node",
            "memory.available",
            MetricType::Gauge,
            8192.75,
            "MiB",
            "",
            HashMap::new(),
        );
        let bytes = event.encode_to_vec();
        let decoded = MetricTransportEvent::decode(bytes.as_slice()).unwrap();
        assert!((decoded.value - 8192.75).abs() < f64::EPSILON);
    }
}
