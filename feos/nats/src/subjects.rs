// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Deterministic NATS subject name construction.
//!
//! Subject scheme: `<prefix>.<node_id>.<category>.<service>.<method>`
//!
//! Examples:
//! - `feos.node-a.control.vm.CreateVm`
//! - `feos.node-a.telemetry.logs`
//! - `feos.node-a.telemetry.metrics`
//!
//! Subject construction is deterministic: the same inputs always produce the
//! same output, enabling both publish and subscribe sides to independently
//! derive the correct subject without coordination.

/// A builder that derives deterministic NATS subjects from the configured
/// prefix and node_id. Created once during startup and reused for all
/// subject derivations.
#[derive(Debug, Clone)]
pub struct SubjectBuilder {
    prefix: String,
    node_id: String,
}

impl SubjectBuilder {
    /// Create a new builder for the given prefix and node_id.
    ///
    /// Both values are used verbatim in subject construction. Callers should
    /// ensure they have been validated (no `.`, `*`, `>`, or whitespace).
    pub fn new(prefix: impl Into<String>, node_id: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
            node_id: node_id.into(),
        }
    }

    /// Prefix getter.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Node ID getter.
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    // --- Control subjects ---

    /// Build a control request subject for a specific service method.
    ///
    /// Result: `<prefix>.<node_id>.control.<service>.<method>`
    pub fn control_subject(&self, service: &str, method: &str) -> String {
        format!(
            "{}.{}.control.{}.{}",
            self.prefix, self.node_id, service, method
        )
    }

    /// Build a wildcard subject matching all methods of a control service.
    ///
    /// Result: `<prefix>.<node_id>.control.<service>.*`
    pub fn control_service_wildcard(&self, service: &str) -> String {
        format!("{}.{}.control.{}.*", self.prefix, self.node_id, service)
    }

    /// Build a wildcard subject matching all control methods on this node.
    ///
    /// Result: `<prefix>.<node_id>.control.>`
    pub fn control_node_wildcard(&self) -> String {
        format!("{}.{}.control.>", self.prefix, self.node_id)
    }

    // --- Telemetry subjects ---

    /// Build the telemetry logs subject for this node.
    ///
    /// Result: `<prefix>.<node_id>.telemetry.logs`
    pub fn telemetry_logs_subject(&self) -> String {
        format!("{}.{}.telemetry.logs", self.prefix, self.node_id)
    }

    /// Build the telemetry metrics subject for this node.
    ///
    /// Result: `<prefix>.<node_id>.telemetry.metrics`
    pub fn telemetry_metrics_subject(&self) -> String {
        format!("{}.{}.telemetry.metrics", self.prefix, self.node_id)
    }

    /// Build a wildcard for all telemetry on this node.
    ///
    /// Result: `<prefix>.<node_id>.telemetry.>`
    pub fn telemetry_node_wildcard(&self) -> String {
        format!("{}.{}.telemetry.>", self.prefix, self.node_id)
    }

    /// Build a wildcard matching everything for this node.
    ///
    /// Result: `<prefix>.<node_id>.>`
    pub fn node_wildcard(&self) -> String {
        format!("{}.{}.>", self.prefix, self.node_id)
    }
}

// --- Standalone functions (backward compatible with WP01/WP02 callers) ---

/// Build a control request subject for a specific service method.
pub fn control_subject(prefix: &str, node_id: &str, service: &str, method: &str) -> String {
    format!("{prefix}.{node_id}.control.{service}.{method}")
}

/// Build a wildcard subject for all control methods of a service.
pub fn control_service_wildcard(prefix: &str, node_id: &str, service: &str) -> String {
    format!("{prefix}.{node_id}.control.{service}.*")
}

/// Build a wildcard subject for all control methods on a node.
pub fn control_node_wildcard(prefix: &str, node_id: &str) -> String {
    format!("{prefix}.{node_id}.control.>")
}

/// Build the telemetry logs subject for a node.
pub fn telemetry_logs_subject(prefix: &str, node_id: &str) -> String {
    format!("{prefix}.{node_id}.telemetry.logs")
}

/// Build the telemetry metrics subject for a node.
pub fn telemetry_metrics_subject(prefix: &str, node_id: &str) -> String {
    format!("{prefix}.{node_id}.telemetry.metrics")
}

/// Normalize a fully-qualified gRPC service name to the short service token
/// used in NATS subjects.
///
/// Mapping:
/// - `feos.vm.vmm.api.v1.VMService` → `vm`
/// - `feos.container.v1.ContainerService` → `container`
/// - `feos.host.v1.HostService` → `host`
/// - `feos.image.vmm.api.v1.ImageService` → `image`
/// - `feos.task.v1.TaskService` → `task`
///
/// Unknown service names return `None`.
pub fn normalize_grpc_service(fq_service: &str) -> Option<&'static str> {
    // Match against known fully-qualified protobuf service names
    match fq_service {
        "feos.vm.vmm.api.v1.VMService" => Some("vm"),
        "feos.container.v1.ContainerService" => Some("container"),
        "feos.host.v1.HostService" => Some("host"),
        "feos.image.vmm.api.v1.ImageService" => Some("image"),
        "feos.task.v1.TaskService" => Some("task"),
        _ => None,
    }
}

/// All known short service tokens, useful for subscription setup.
pub const KNOWN_SERVICES: &[&str] = &["vm", "container", "host", "image", "task"];

#[cfg(test)]
mod tests {
    use super::*;

    // --- SubjectBuilder tests ---

    fn builder() -> SubjectBuilder {
        SubjectBuilder::new("feos", "node-a")
    }

    #[test]
    fn builder_control_subject() {
        assert_eq!(
            builder().control_subject("vm", "CreateVm"),
            "feos.node-a.control.vm.CreateVm"
        );
    }

    #[test]
    fn builder_control_subject_host() {
        assert_eq!(
            builder().control_subject("host", "Hostname"),
            "feos.node-a.control.host.Hostname"
        );
    }

    #[test]
    fn builder_control_subject_container() {
        assert_eq!(
            builder().control_subject("container", "ListContainers"),
            "feos.node-a.control.container.ListContainers"
        );
    }

    #[test]
    fn builder_control_subject_image() {
        assert_eq!(
            builder().control_subject("image", "PullImage"),
            "feos.node-a.control.image.PullImage"
        );
    }

    #[test]
    fn builder_control_subject_task() {
        assert_eq!(
            builder().control_subject("task", "Wait"),
            "feos.node-a.control.task.Wait"
        );
    }

    #[test]
    fn builder_control_service_wildcard() {
        assert_eq!(
            builder().control_service_wildcard("vm"),
            "feos.node-a.control.vm.*"
        );
    }

    #[test]
    fn builder_control_node_wildcard() {
        assert_eq!(builder().control_node_wildcard(), "feos.node-a.control.>");
    }

    #[test]
    fn builder_telemetry_logs() {
        assert_eq!(
            builder().telemetry_logs_subject(),
            "feos.node-a.telemetry.logs"
        );
    }

    #[test]
    fn builder_telemetry_metrics() {
        assert_eq!(
            builder().telemetry_metrics_subject(),
            "feos.node-a.telemetry.metrics"
        );
    }

    #[test]
    fn builder_telemetry_node_wildcard() {
        assert_eq!(
            builder().telemetry_node_wildcard(),
            "feos.node-a.telemetry.>"
        );
    }

    #[test]
    fn builder_node_wildcard() {
        assert_eq!(builder().node_wildcard(), "feos.node-a.>");
    }

    #[test]
    fn builder_getters() {
        let b = builder();
        assert_eq!(b.prefix(), "feos");
        assert_eq!(b.node_id(), "node-a");
    }

    // --- Determinism tests ---

    #[test]
    fn subject_output_is_deterministic() {
        let b = builder();
        let s1 = b.control_subject("vm", "CreateVm");
        let s2 = b.control_subject("vm", "CreateVm");
        assert_eq!(s1, s2);
    }

    #[test]
    fn different_methods_produce_different_subjects() {
        let b = builder();
        let s1 = b.control_subject("vm", "CreateVm");
        let s2 = b.control_subject("vm", "DeleteVm");
        assert_ne!(s1, s2);
    }

    #[test]
    fn different_services_produce_different_subjects() {
        let b = builder();
        let s1 = b.control_subject("vm", "List");
        let s2 = b.control_subject("container", "List");
        assert_ne!(s1, s2);
    }

    #[test]
    fn different_nodes_produce_different_subjects() {
        let b1 = SubjectBuilder::new("feos", "node-a");
        let b2 = SubjectBuilder::new("feos", "node-b");
        assert_ne!(
            b1.control_subject("vm", "CreateVm"),
            b2.control_subject("vm", "CreateVm")
        );
    }

    #[test]
    fn different_prefixes_produce_different_subjects() {
        let b1 = SubjectBuilder::new("feos", "node-a");
        let b2 = SubjectBuilder::new("custom", "node-a");
        assert_ne!(
            b1.control_subject("vm", "CreateVm"),
            b2.control_subject("vm", "CreateVm")
        );
    }

    // --- Standalone function backward compat ---

    #[test]
    fn test_control_subject() {
        assert_eq!(
            control_subject("feos", "node-a", "vm", "create_vm"),
            "feos.node-a.control.vm.create_vm"
        );
    }

    #[test]
    fn test_control_service_wildcard() {
        assert_eq!(
            control_service_wildcard("feos", "node-a", "vm"),
            "feos.node-a.control.vm.*"
        );
    }

    #[test]
    fn test_control_node_wildcard() {
        assert_eq!(
            control_node_wildcard("feos", "node-a"),
            "feos.node-a.control.>"
        );
    }

    #[test]
    fn test_telemetry_subjects() {
        assert_eq!(
            telemetry_logs_subject("feos", "node-a"),
            "feos.node-a.telemetry.logs"
        );
        assert_eq!(
            telemetry_metrics_subject("feos", "node-a"),
            "feos.node-a.telemetry.metrics"
        );
    }

    // --- normalize_grpc_service ---

    #[test]
    fn normalize_known_services() {
        assert_eq!(
            normalize_grpc_service("feos.vm.vmm.api.v1.VMService"),
            Some("vm")
        );
        assert_eq!(
            normalize_grpc_service("feos.container.v1.ContainerService"),
            Some("container")
        );
        assert_eq!(
            normalize_grpc_service("feos.host.v1.HostService"),
            Some("host")
        );
        assert_eq!(
            normalize_grpc_service("feos.image.vmm.api.v1.ImageService"),
            Some("image")
        );
        assert_eq!(
            normalize_grpc_service("feos.task.v1.TaskService"),
            Some("task")
        );
    }

    #[test]
    fn normalize_unknown_service_returns_none() {
        assert_eq!(normalize_grpc_service("unknown.Service"), None);
        assert_eq!(normalize_grpc_service(""), None);
    }

    // --- Contract alignment: subjects match contracts/README.md ---

    #[test]
    fn subjects_match_contract_examples() {
        let b = SubjectBuilder::new("feos", "node-a");

        // Control examples from contracts/README.md
        assert_eq!(
            b.control_subject("vm", "CreateVm"),
            "feos.node-a.control.vm.CreateVm"
        );
        assert_eq!(
            b.control_subject("container", "ListContainers"),
            "feos.node-a.control.container.ListContainers"
        );
        assert_eq!(
            b.control_subject("host", "Hostname"),
            "feos.node-a.control.host.Hostname"
        );
        assert_eq!(
            b.control_subject("image", "PullImage"),
            "feos.node-a.control.image.PullImage"
        );
        assert_eq!(
            b.control_subject("task", "Wait"),
            "feos.node-a.control.task.Wait"
        );

        // Observability examples from contracts/README.md
        assert_eq!(b.telemetry_logs_subject(), "feos.node-a.telemetry.logs");
        assert_eq!(
            b.telemetry_metrics_subject(),
            "feos.node-a.telemetry.metrics"
        );
    }

    // --- KNOWN_SERVICES ---

    #[test]
    fn known_services_covers_all_normalized() {
        let fq_services = [
            "feos.vm.vmm.api.v1.VMService",
            "feos.container.v1.ContainerService",
            "feos.host.v1.HostService",
            "feos.image.vmm.api.v1.ImageService",
            "feos.task.v1.TaskService",
        ];
        for fq in fq_services {
            let short = normalize_grpc_service(fq).unwrap();
            assert!(
                KNOWN_SERVICES.contains(&short),
                "normalized '{short}' from '{fq}' not in KNOWN_SERVICES"
            );
        }
    }
}
