// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! Method registry and completeness verification (T030).
//!
//! Defines the full set of proto-declared service methods per service,
//! categorized as unary or streaming. Provides completeness checking
//! to ensure every unary method has an adapter mapping and every
//! streaming method has an explicit unsupported entry.

use crate::control::dispatch::RegistryDispatcher;

/// Describes a single proto service method.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MethodDescriptor {
    /// Short service name (e.g. "vm").
    pub service: &'static str,
    /// Method name (e.g. "CreateVm").
    pub method: &'static str,
    /// Whether this method is streaming (server-side, client-side, or bidi).
    pub is_streaming: bool,
}

/// All methods declared across all proto service definitions.
///
/// This is the source of truth derived from:
/// - `proto/v1/vm.proto` (VMService)
/// - `proto/v1/container.proto` (ContainerService)
/// - `proto/v1/host.proto` (HostService)
/// - `proto/v1/image.proto` (ImageService)
/// - `proto/v1/task.proto` (TaskService)
pub const ALL_METHODS: &[MethodDescriptor] = &[
    // --- VM Service ---
    MethodDescriptor { service: "vm", method: "CreateVm", is_streaming: false },
    MethodDescriptor { service: "vm", method: "StartVm", is_streaming: false },
    MethodDescriptor { service: "vm", method: "GetVm", is_streaming: false },
    MethodDescriptor { service: "vm", method: "DeleteVm", is_streaming: false },
    MethodDescriptor { service: "vm", method: "ListVms", is_streaming: false },
    MethodDescriptor { service: "vm", method: "PingVm", is_streaming: false },
    MethodDescriptor { service: "vm", method: "ShutdownVm", is_streaming: false },
    MethodDescriptor { service: "vm", method: "PauseVm", is_streaming: false },
    MethodDescriptor { service: "vm", method: "ResumeVm", is_streaming: false },
    MethodDescriptor { service: "vm", method: "AttachDisk", is_streaming: false },
    MethodDescriptor { service: "vm", method: "DetachDisk", is_streaming: false },
    MethodDescriptor { service: "vm", method: "AttachNic", is_streaming: false },
    MethodDescriptor { service: "vm", method: "DetachNic", is_streaming: false },
    MethodDescriptor { service: "vm", method: "StreamVmEvents", is_streaming: true },
    MethodDescriptor { service: "vm", method: "StreamVmConsole", is_streaming: true },
    // --- Container Service ---
    MethodDescriptor { service: "container", method: "CreateContainer", is_streaming: false },
    MethodDescriptor { service: "container", method: "StartContainer", is_streaming: false },
    MethodDescriptor { service: "container", method: "StopContainer", is_streaming: false },
    MethodDescriptor { service: "container", method: "GetContainer", is_streaming: false },
    MethodDescriptor { service: "container", method: "ListContainers", is_streaming: false },
    MethodDescriptor { service: "container", method: "DeleteContainer", is_streaming: false },
    MethodDescriptor { service: "container", method: "StreamContainerLogs", is_streaming: true },
    MethodDescriptor { service: "container", method: "StreamContainerEvents", is_streaming: true },
    // --- Host Service ---
    MethodDescriptor { service: "host", method: "Hostname", is_streaming: false },
    MethodDescriptor { service: "host", method: "GetMemory", is_streaming: false },
    MethodDescriptor { service: "host", method: "GetCPUInfo", is_streaming: false },
    MethodDescriptor { service: "host", method: "GetKernelStats", is_streaming: false },
    MethodDescriptor { service: "host", method: "GetNetworkInfo", is_streaming: false },
    MethodDescriptor { service: "host", method: "Shutdown", is_streaming: false },
    MethodDescriptor { service: "host", method: "Reboot", is_streaming: false },
    MethodDescriptor { service: "host", method: "UpgradeFeosBinary", is_streaming: false },
    MethodDescriptor { service: "host", method: "GetVersionInfo", is_streaming: false },
    MethodDescriptor { service: "host", method: "StreamKernelLogs", is_streaming: true },
    MethodDescriptor { service: "host", method: "StreamFeOSLogs", is_streaming: true },
    // --- Image Service ---
    MethodDescriptor { service: "image", method: "PullImage", is_streaming: false },
    MethodDescriptor { service: "image", method: "ListImages", is_streaming: false },
    MethodDescriptor { service: "image", method: "DeleteImage", is_streaming: false },
    MethodDescriptor { service: "image", method: "WatchImageStatus", is_streaming: true },
    // --- Task Service ---
    MethodDescriptor { service: "task", method: "Create", is_streaming: false },
    MethodDescriptor { service: "task", method: "Start", is_streaming: false },
    MethodDescriptor { service: "task", method: "Kill", is_streaming: false },
    MethodDescriptor { service: "task", method: "Delete", is_streaming: false },
    MethodDescriptor { service: "task", method: "Wait", is_streaming: false },
];

/// Return all unary methods from the registry.
pub fn unary_methods() -> impl Iterator<Item = &'static MethodDescriptor> {
    ALL_METHODS.iter().filter(|m| !m.is_streaming)
}

/// Return all streaming methods from the registry.
pub fn streaming_methods() -> impl Iterator<Item = &'static MethodDescriptor> {
    ALL_METHODS.iter().filter(|m| m.is_streaming)
}

/// Result of a completeness check.
#[derive(Debug, Clone)]
pub struct CompletenessReport {
    /// Unary methods that are missing adapter registrations.
    pub missing_unary: Vec<String>,
    /// Streaming methods that are missing explicit unsupported registrations.
    pub missing_streaming: Vec<String>,
    /// Total unary methods expected.
    pub total_unary: usize,
    /// Total streaming methods expected.
    pub total_streaming: usize,
    /// Total handlers registered.
    pub total_registered: usize,
}

impl CompletenessReport {
    /// Returns true if all methods are covered.
    pub fn is_complete(&self) -> bool {
        self.missing_unary.is_empty() && self.missing_streaming.is_empty()
    }
}

/// Check that every method in the registry has a handler in the dispatcher.
///
/// Both unary and streaming methods must be mapped — unary to real handlers,
/// streaming to explicit "unsupported" handlers that return the appropriate
/// phase-1 rejection status.
pub fn check_completeness(dispatcher: &RegistryDispatcher) -> CompletenessReport {
    let mut missing_unary = Vec::new();
    let mut missing_streaming = Vec::new();

    for method in ALL_METHODS {
        if !dispatcher.has_handler(method.service, method.method) {
            let key = format!("{}/{}", method.service, method.method);
            if method.is_streaming {
                missing_streaming.push(key);
            } else {
                missing_unary.push(key);
            }
        }
    }

    CompletenessReport {
        total_unary: unary_methods().count(),
        total_streaming: streaming_methods().count(),
        total_registered: dispatcher.handler_count(),
        missing_unary,
        missing_streaming,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_methods_registry_is_non_empty() {
        assert!(!ALL_METHODS.is_empty());
    }

    #[test]
    fn unary_methods_count() {
        let count = unary_methods().count();
        // VM: 13, Container: 6, Host: 9, Image: 3, Task: 5 = 36
        assert_eq!(count, 36, "Expected 36 unary methods");
    }

    #[test]
    fn streaming_methods_count() {
        let count = streaming_methods().count();
        // VM: 2, Container: 2, Host: 2, Image: 1 = 7
        assert_eq!(count, 7, "Expected 7 streaming methods");
    }

    #[test]
    fn total_methods_count() {
        assert_eq!(ALL_METHODS.len(), 43, "Expected 43 total methods");
    }

    #[test]
    fn empty_dispatcher_all_missing() {
        let dispatcher = RegistryDispatcher::new();
        let report = check_completeness(&dispatcher);
        assert!(!report.is_complete());
        assert_eq!(report.missing_unary.len(), 36);
        assert_eq!(report.missing_streaming.len(), 7);
    }

    #[test]
    fn completeness_check_detects_registered_handlers() {
        let mut dispatcher = RegistryDispatcher::new();
        dispatcher.register("vm", "CreateVm", |_ctx| async {
            crate::control::dispatch::DispatchResult::ok(vec![])
        });

        let report = check_completeness(&dispatcher);
        assert!(!report.is_complete());
        assert_eq!(report.missing_unary.len(), 35); // one less
        assert!(!report.missing_unary.contains(&"vm/CreateVm".to_string()));
    }

    #[test]
    fn method_descriptors_have_valid_services() {
        let valid_services = ["vm", "container", "host", "image", "task"];
        for method in ALL_METHODS {
            assert!(
                valid_services.contains(&method.service),
                "Unknown service '{}' in method {}/{}",
                method.service,
                method.service,
                method.method,
            );
        }
    }

    #[test]
    fn no_duplicate_methods() {
        let mut seen = std::collections::HashSet::new();
        for method in ALL_METHODS {
            let key = format!("{}/{}", method.service, method.method);
            assert!(seen.insert(key.clone()), "Duplicate method: {key}");
        }
    }

    #[test]
    fn vm_unary_methods_match_proto() {
        let vm_unary: Vec<&str> = unary_methods()
            .filter(|m| m.service == "vm")
            .map(|m| m.method)
            .collect();
        let expected = vec![
            "CreateVm", "StartVm", "GetVm", "DeleteVm", "ListVms",
            "PingVm", "ShutdownVm", "PauseVm", "ResumeVm",
            "AttachDisk", "DetachDisk", "AttachNic", "DetachNic",
        ];
        assert_eq!(vm_unary, expected);
    }

    #[test]
    fn vm_streaming_methods_match_proto() {
        let vm_streaming: Vec<&str> = streaming_methods()
            .filter(|m| m.service == "vm")
            .map(|m| m.method)
            .collect();
        assert_eq!(vm_streaming, vec!["StreamVmEvents", "StreamVmConsole"]);
    }

    #[test]
    fn container_unary_methods_match_proto() {
        let methods: Vec<&str> = unary_methods()
            .filter(|m| m.service == "container")
            .map(|m| m.method)
            .collect();
        let expected = vec![
            "CreateContainer", "StartContainer", "StopContainer",
            "GetContainer", "ListContainers", "DeleteContainer",
        ];
        assert_eq!(methods, expected);
    }

    #[test]
    fn host_unary_methods_match_proto() {
        let methods: Vec<&str> = unary_methods()
            .filter(|m| m.service == "host")
            .map(|m| m.method)
            .collect();
        let expected = vec![
            "Hostname", "GetMemory", "GetCPUInfo", "GetKernelStats",
            "GetNetworkInfo", "Shutdown", "Reboot", "UpgradeFeosBinary",
            "GetVersionInfo",
        ];
        assert_eq!(methods, expected);
    }

    #[test]
    fn image_unary_methods_match_proto() {
        let methods: Vec<&str> = unary_methods()
            .filter(|m| m.service == "image")
            .map(|m| m.method)
            .collect();
        assert_eq!(methods, vec!["PullImage", "ListImages", "DeleteImage"]);
    }

    #[test]
    fn task_unary_methods_match_proto() {
        let methods: Vec<&str> = unary_methods()
            .filter(|m| m.service == "task")
            .map(|m| m.method)
            .collect();
        assert_eq!(methods, vec!["Create", "Start", "Kill", "Delete", "Wait"]);
    }
}
