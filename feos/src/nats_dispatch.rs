// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! WP05: Full unary RPC dispatch coverage for NATS transport.
//!
//! Builds a [`RegistryDispatcher`] with handlers for every unary proto method
//! across all services (VM, container, host, image, task). Streaming methods
//! are registered with explicit phase-1 "unsupported" rejection.
//!
//! The adapters decode request payloads, send commands to service backends
//! via the same `mpsc::Sender<Command>` channels used by gRPC API handlers,
//! and encode responses back to bytes.

use feos_nats::control::adapters::registry;
use feos_nats::control::dispatch::{
    register_streaming_unsupported, unary_handler, unary_handler_no_req, RegistryDispatcher,
};
use tokio::sync::mpsc;
use tracing::info;

/// Command channel senders for all services.
///
/// Collected during service initialization and passed to
/// [`build_dispatcher`] to create the NATS dispatch registry.
pub struct ServiceChannels {
    pub vm_tx: mpsc::Sender<vm_service::Command>,
    pub container_tx: mpsc::Sender<container_service::Command>,
    pub host_tx: mpsc::Sender<host_service::Command>,
    pub image_tx: mpsc::Sender<image_service::Command>,
    pub task_tx: mpsc::Sender<task_service::Command>,
}

/// Build a fully populated [`RegistryDispatcher`] with handlers for all
/// unary methods and explicit rejection for streaming methods.
///
/// This implements subtasks T025–T030 of WP05.
pub fn build_dispatcher(channels: &ServiceChannels) -> RegistryDispatcher {
    let mut dispatcher = RegistryDispatcher::new();

    register_vm_adapters(&mut dispatcher, channels.vm_tx.clone());
    register_container_adapters(&mut dispatcher, channels.container_tx.clone());
    register_host_adapters(&mut dispatcher, channels.host_tx.clone());
    register_image_adapters(&mut dispatcher, channels.image_tx.clone());
    register_task_adapters(&mut dispatcher, channels.task_tx.clone());

    // Verify completeness (T030)
    let report = registry::check_completeness(&dispatcher);
    if report.is_complete() {
        info!(
            "NATS dispatch: All {} methods registered ({} unary, {} streaming unsupported)",
            report.total_unary + report.total_streaming,
            report.total_unary,
            report.total_streaming,
        );
    } else {
        // This is a programming error — every method should be mapped
        tracing::error!(
            "NATS dispatch: Incomplete method coverage! Missing unary: {:?}, Missing streaming: {:?}",
            report.missing_unary,
            report.missing_streaming,
        );
    }

    dispatcher
}

// --- T025: VM service unary adapters ---

fn register_vm_adapters(
    dispatcher: &mut RegistryDispatcher,
    vm_tx: mpsc::Sender<vm_service::Command>,
) {
    use feos_proto::vm_service::*;

    macro_rules! vm_unary {
        ($method:expr, $req:ty, $resp:ty, $cmd:expr) => {{
            let tx = vm_tx.clone();
            dispatcher.register("vm", $method, move |ctx| {
                let tx = tx.clone();
                async move { unary_handler::<$req, $resp, _, _, _>(ctx, &tx, $cmd).await }
            });
        }};
    }

    vm_unary!(
        "CreateVm",
        CreateVmRequest,
        CreateVmResponse,
        |req, resp| vm_service::Command::CreateVm(req, resp)
    );
    vm_unary!("StartVm", StartVmRequest, StartVmResponse, |req, resp| {
        vm_service::Command::StartVm(req, resp)
    });
    vm_unary!("GetVm", GetVmRequest, VmInfo, |req, resp| {
        vm_service::Command::GetVm(req, resp)
    });
    vm_unary!(
        "DeleteVm",
        DeleteVmRequest,
        DeleteVmResponse,
        |req, resp| vm_service::Command::DeleteVm(req, resp)
    );
    vm_unary!("ListVms", ListVmsRequest, ListVmsResponse, |req, resp| {
        vm_service::Command::ListVms(req, resp)
    });
    vm_unary!("PingVm", PingVmRequest, PingVmResponse, |req, resp| {
        vm_service::Command::PingVm(req, resp)
    });
    vm_unary!(
        "ShutdownVm",
        ShutdownVmRequest,
        ShutdownVmResponse,
        |req, resp| vm_service::Command::ShutdownVm(req, resp)
    );
    vm_unary!("PauseVm", PauseVmRequest, PauseVmResponse, |req, resp| {
        vm_service::Command::PauseVm(req, resp)
    });
    vm_unary!(
        "ResumeVm",
        ResumeVmRequest,
        ResumeVmResponse,
        |req, resp| vm_service::Command::ResumeVm(req, resp)
    );
    vm_unary!(
        "AttachDisk",
        AttachDiskRequest,
        AttachDiskResponse,
        |req, resp| vm_service::Command::AttachDisk(req, resp)
    );
    vm_unary!(
        "DetachDisk",
        DetachDiskRequest,
        DetachDiskResponse,
        |req, resp| vm_service::Command::DetachDisk(req, resp)
    );
    vm_unary!(
        "AttachNic",
        AttachNicRequest,
        AttachNicResponse,
        |req, resp| vm_service::Command::AttachNic(req, resp)
    );
    vm_unary!(
        "DetachNic",
        DetachNicRequest,
        DetachNicResponse,
        |req, resp| vm_service::Command::DetachNic(req, resp)
    );

    // Streaming methods — explicit phase-1 unsupported
    register_streaming_unsupported(dispatcher, "vm");
}

// --- T026: Container service unary adapters ---

fn register_container_adapters(
    dispatcher: &mut RegistryDispatcher,
    container_tx: mpsc::Sender<container_service::Command>,
) {
    use feos_proto::container_service::*;

    macro_rules! container_unary {
        ($method:expr, $req:ty, $resp:ty, $cmd:expr) => {{
            let tx = container_tx.clone();
            dispatcher.register("container", $method, move |ctx| {
                let tx = tx.clone();
                async move { unary_handler::<$req, $resp, _, _, _>(ctx, &tx, $cmd).await }
            });
        }};
    }

    container_unary!(
        "CreateContainer",
        CreateContainerRequest,
        CreateContainerResponse,
        |req, resp| container_service::Command::CreateContainer(req, resp)
    );
    container_unary!(
        "StartContainer",
        StartContainerRequest,
        StartContainerResponse,
        |req, resp| container_service::Command::StartContainer(req, resp)
    );
    container_unary!(
        "StopContainer",
        StopContainerRequest,
        StopContainerResponse,
        |req, resp| container_service::Command::StopContainer(req, resp)
    );
    container_unary!(
        "GetContainer",
        GetContainerRequest,
        ContainerInfo,
        |req, resp| container_service::Command::GetContainer(req, resp)
    );
    container_unary!(
        "ListContainers",
        ListContainersRequest,
        ListContainersResponse,
        |req, resp| container_service::Command::ListContainers(req, resp)
    );
    container_unary!(
        "DeleteContainer",
        DeleteContainerRequest,
        DeleteContainerResponse,
        |req, resp| container_service::Command::DeleteContainer(req, resp)
    );

    // Streaming methods — explicit phase-1 unsupported
    register_streaming_unsupported(dispatcher, "container");
}

// --- T027: Host service unary adapters ---

fn register_host_adapters(
    dispatcher: &mut RegistryDispatcher,
    host_tx: mpsc::Sender<host_service::Command>,
) {
    use feos_proto::host_service::*;

    // Host service has two patterns:
    // 1. Commands that take no request payload (just a responder)
    // 2. Commands that take a request + responder

    // Pattern 1: no-request commands
    macro_rules! host_no_req {
        ($method:expr, $resp:ty, $cmd:expr) => {{
            let tx = host_tx.clone();
            dispatcher.register("host", $method, move |ctx| {
                let tx = tx.clone();
                async move { unary_handler_no_req::<$resp, _, _, _>(ctx, &tx, $cmd).await }
            });
        }};
    }

    // Pattern 2: request + responder commands
    macro_rules! host_unary {
        ($method:expr, $req:ty, $resp:ty, $cmd:expr) => {{
            let tx = host_tx.clone();
            dispatcher.register("host", $method, move |ctx| {
                let tx = tx.clone();
                async move { unary_handler::<$req, $resp, _, _, _>(ctx, &tx, $cmd).await }
            });
        }};
    }

    host_no_req!("Hostname", HostnameResponse, |resp| {
        host_service::Command::GetHostname(resp)
    });
    host_no_req!("GetMemory", MemoryResponse, |resp| {
        host_service::Command::GetMemory(resp)
    });
    host_no_req!("GetCPUInfo", GetCpuInfoResponse, |resp| {
        host_service::Command::GetCPUInfo(resp)
    });
    host_no_req!("GetKernelStats", GetKernelStatsResponse, |resp| {
        host_service::Command::GetKernelStats(resp)
    });
    host_no_req!("GetNetworkInfo", GetNetworkInfoResponse, |resp| {
        host_service::Command::GetNetworkInfo(resp)
    });
    host_no_req!("GetVersionInfo", GetVersionInfoResponse, |resp| {
        host_service::Command::GetVersionInfo(resp)
    });

    host_unary!(
        "Shutdown",
        ShutdownRequest,
        ShutdownResponse,
        |req, resp| host_service::Command::Shutdown(req, resp)
    );
    host_unary!("Reboot", RebootRequest, RebootResponse, |req, resp| {
        host_service::Command::Reboot(req, resp)
    });
    host_unary!(
        "UpgradeFeosBinary",
        UpgradeFeosBinaryRequest,
        UpgradeFeosBinaryResponse,
        |req, resp| host_service::Command::UpgradeFeosBinary(req, resp)
    );

    // Streaming methods — explicit phase-1 unsupported
    register_streaming_unsupported(dispatcher, "host");
}

// --- T028: Image service unary adapters ---

fn register_image_adapters(
    dispatcher: &mut RegistryDispatcher,
    image_tx: mpsc::Sender<image_service::Command>,
) {
    use feos_proto::image_service::*;

    macro_rules! image_unary {
        ($method:expr, $req:ty, $resp:ty, $cmd:expr) => {{
            let tx = image_tx.clone();
            dispatcher.register("image", $method, move |ctx| {
                let tx = tx.clone();
                async move { unary_handler::<$req, $resp, _, _, _>(ctx, &tx, $cmd).await }
            });
        }};
    }

    image_unary!(
        "PullImage",
        PullImageRequest,
        PullImageResponse,
        |req, resp| image_service::Command::PullImage(req, resp)
    );
    image_unary!(
        "ListImages",
        ListImagesRequest,
        ListImagesResponse,
        |req, resp| image_service::Command::ListImages(req, resp)
    );
    image_unary!(
        "DeleteImage",
        DeleteImageRequest,
        DeleteImageResponse,
        |req, resp| image_service::Command::DeleteImage(req, resp)
    );

    // Streaming methods — explicit phase-1 unsupported
    register_streaming_unsupported(dispatcher, "image");
}

// --- T029: Task service unary adapters ---

fn register_task_adapters(
    dispatcher: &mut RegistryDispatcher,
    task_tx: mpsc::Sender<task_service::Command>,
) {
    use feos_proto::task_service::*;

    macro_rules! task_unary {
        ($method:expr, $req:ty, $resp:ty, $cmd:expr) => {{
            let tx = task_tx.clone();
            dispatcher.register("task", $method, move |ctx| {
                let tx = tx.clone();
                async move { unary_handler::<$req, $resp, _, _, _>(ctx, &tx, $cmd).await }
            });
        }};
    }

    task_unary!("Create", CreateRequest, CreateResponse, |req, resp| {
        task_service::Command::Create {
            req,
            responder: resp,
        }
    });
    task_unary!("Start", StartRequest, StartResponse, |req, resp| {
        task_service::Command::Start {
            req,
            responder: resp,
        }
    });
    task_unary!("Kill", KillRequest, KillResponse, |req, resp| {
        task_service::Command::Kill {
            req,
            responder: resp,
        }
    });
    task_unary!("Delete", DeleteRequest, DeleteResponse, |req, resp| {
        task_service::Command::Delete {
            req,
            responder: resp,
        }
    });
    task_unary!("Wait", WaitRequest, WaitResponse, |req, resp| {
        task_service::Command::Wait {
            req,
            responder: resp,
        }
    });

    // Task service has no streaming methods — nothing to register as unsupported
}
