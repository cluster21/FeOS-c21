---
work_package_id: WP09
title: 'Control Ingress: Container, Host, and Image RPCs'
lane: planned
dependencies: []
subtasks: [T046, T047, T048, T049, T050]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP09: Control Ingress — Container, Host, and Image RPCs

**Objective**: Extend the control ingress (built in WP08) to handle all unary RPCs for Container, Host, and Image services, completing the full unary control surface.

**Implementation command**: `spec-kitty implement WP09 --base WP08`

## Context

WP08 established the `ControlIngress`, generic `handle_unary_request()`, and the `VmProxy` pattern. This WP replicates that pattern for the remaining three services. The proxy pattern is identical — only the RPC routing tables and service handle types differ.

**Key source files**:
- `feos/services/container-service/src/api.rs` — `ContainerApiHandler`
- `feos/services/host-service/src/api.rs` — `HostApiHandler`
- `feos/services/image-service/src/api.rs` — `ImageApiHandler`
- `proto/v1/container.proto`, `proto/v1/host.proto`, `proto/v1/image.proto`

## Subtasks

### T046: Container service proxy

**File**: `feos/nats/src/proxy.rs`

**Steps**:
1. Define `ContainerProxy` following the `VmProxy` pattern from WP08
2. Route all 6 unary Container RPCs:

| Proto RPC | Subject Name | Request | Response |
|---|---|---|---|
| CreateContainer | create_container | CreateContainerRequest | CreateContainerResponse |
| StartContainer | start_container | StartContainerRequest | StartContainerResponse |
| StopContainer | stop_container | StopContainerRequest | StopContainerResponse |
| GetContainer | get_container | GetContainerRequest | ContainerInfo |
| ListContainers | list_containers | ListContainersRequest | ListContainersResponse |
| DeleteContainer | delete_container | DeleteContainerRequest | DeleteContainerResponse |

Note: StreamContainerLogs and StreamContainerEvents are server-streaming → WP10.

### T047: Host service proxy

**Steps**:
1. Define `HostProxy` following same pattern
2. Route all 9 unary Host RPCs:

| Proto RPC | Subject Name | Request | Response |
|---|---|---|---|
| Hostname | hostname | HostnameRequest | HostnameResponse |
| GetMemory | get_memory | MemoryRequest | MemoryResponse |
| GetCPUInfo | get_cpu_info | GetCPUInfoRequest | GetCPUInfoResponse |
| GetKernelStats | get_kernel_stats | GetKernelStatsRequest | GetKernelStatsResponse |
| GetNetworkInfo | get_network_info | GetNetworkInfoRequest | GetNetworkInfoResponse |
| Shutdown | shutdown | ShutdownRequest | ShutdownResponse |
| Reboot | reboot | RebootRequest | RebootResponse |
| UpgradeFeosBinary | upgrade_feos_binary | UpgradeFeosBinaryRequest | UpgradeFeosBinaryResponse |
| GetVersionInfo | get_version_info | GetVersionInfoRequest | GetVersionInfoResponse |

Note: StreamKernelLogs and StreamFeOSLogs are server-streaming → WP10.

**Security note**: `Shutdown`, `Reboot`, and `UpgradeFeosBinary` are destructive operations. Authorization policy should gate these carefully. The proxy just dispatches — authorization enforcement is handled by the `Authorizer` (WP07) in the `handle_unary_request()` pipeline.

### T048: Image service proxy

**Steps**:
1. Define `ImageProxy` following same pattern
2. Route 3 unary Image RPCs:

| Proto RPC | Subject Name | Request | Response |
|---|---|---|---|
| PullImage | pull_image | PullImageRequest | PullImageResponse |
| ListImages | list_images | ListImagesRequest | ListImagesResponse |
| DeleteImage | delete_image | DeleteImageRequest | DeleteImageResponse |

Note: WatchImageStatus is server-streaming → WP10.

**Important**: ImageService is normally internal-only (Unix socket). Over NATS, we expose it for remote image management. The proxy needs access to the `ImageApiHandler`'s command sender, which is the `grpc_dispatcher_tx` from `setup.rs`.

### T049: Register all service control subscriptions

**Purpose**: Wire all service proxies into `ControlIngress::start()`.

**Steps**:
1. In `start()`, subscribe to all control subjects:
```rust
// VM: 15 subjects (13 unary + 2 streaming, streaming handled in WP10)
for rpc in VM_UNARY_RPCS {
    let subject = self.subjects.control("vm", rpc);
    let sub = self.client.subscribe(subject).await?;
    // Spawn handler task
}
// Container: 8 subjects (6 unary + 2 streaming)
for rpc in CONTAINER_UNARY_RPCS {
    // ...
}
// Host: 11 subjects (9 unary + 2 streaming)
// Image: 4 subjects (3 unary + 1 streaming)
```
2. Define const arrays for each service's RPC names:
```rust
const VM_UNARY_RPCS: &[&str] = &[
    "create_vm", "start_vm", "get_vm", "delete_vm", "list_vms",
    "ping_vm", "shutdown_vm", "pause_vm", "resume_vm",
    "attach_disk", "detach_disk", "attach_nic", "detach_nic",
];
```
3. Each subscription handler routes to the appropriate proxy based on which service subject it matched

### T050: Verify RPC name mappings

**Purpose**: Ensure all subject names match the contracts/README.md specification exactly.

**Steps**:
1. Cross-reference each RPC name against `kitty-specs/001-optional-nats-telemetry-and-control/contracts/README.md`
2. Verify snake_case conversion is correct for all RPCs
3. Add a comment block in `proxy.rs` listing the full mapping table for maintainability
4. Consider a compile-time or test-time assertion that all RPCs are covered

## Definition of Done

- [ ] ContainerProxy handles all 6 unary RPCs correctly
- [ ] HostProxy handles all 9 unary RPCs correctly
- [ ] ImageProxy handles all 3 unary RPCs correctly
- [ ] `ControlIngress::start()` subscribes to all control subjects for all 4 services
- [ ] All RPC name mappings match the contracts specification
- [ ] `cargo check --features nats` passes
