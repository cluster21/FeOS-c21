---
work_package_id: WP11
title: 'Control Ingress: Container, Host, and Image RPCs'
lane: planned
dependencies: []
subtasks: [T060, T061, T062, T063, T064]
history:
- date: '2026-02-14'
  action: created
  agent: claude
---

# WP11: Control Ingress: Container, Host, and Image RPCs

**Objective**: Extend the control ingress proxy to cover all remaining unary RPCs: ContainerService (6 RPCs), HostService (9 RPCs), and ImageService (3 RPCs). Reuses the generic `handle_unary_request()` pattern from WP10.

**Implementation command**: `spec-kitty implement WP11 --base WP10`

## Context

WP10 established the proxy pattern for VM RPCs. This WP applies the same pattern to the remaining three services. After this WP, all ~31 unary RPCs across all four services are proxied over NATS. Server-streaming RPCs are handled in WP12.

**Key files**:
- `feos/nats/src/proxy.rs` — VM dispatch function (from WP10)
- `feos/nats/src/control.rs` — ControlIngress, handle_unary_request (from WP10)
- `proto/v1/container.proto` — ContainerService RPCs
- `proto/v1/host.proto` — HostService RPCs
- `proto/v1/image.proto` — ImageService RPCs
- `kitty-specs/001-optional-nats-telemetry-and-control/contracts/README.md` — full subject mapping

## Subtasks

### T060: Implement Container service proxy

**File**: `feos/nats/src/proxy.rs`

**Steps**: Add `dispatch_container_request()` following the VM pattern:

| RPC | snake_case | Request | Response |
|---|---|---|---|
| CreateContainer | `create_container` | CreateContainerRequest | CreateContainerResponse |
| StartContainer | `start_container` | StartContainerRequest | StartContainerResponse |
| StopContainer | `stop_container` | StopContainerRequest | StopContainerResponse |
| GetContainer | `get_container` | GetContainerRequest | ContainerInfo |
| ListContainers | `list_containers` | ListContainersRequest | ListContainersResponse |
| DeleteContainer | `delete_container` | DeleteContainerRequest | DeleteContainerResponse |

Server-streaming RPCs (StreamContainerLogs, StreamContainerEvents) are NOT handled here — deferred to WP12.

### T061: Implement Host service proxy

**File**: `feos/nats/src/proxy.rs`

**Steps**: Add `dispatch_host_request()`:

| RPC | snake_case | Request | Response |
|---|---|---|---|
| Hostname | `hostname` | HostnameRequest | HostnameResponse |
| GetMemory | `get_memory` | GetMemoryRequest | MemoryInfo |
| GetCPUInfo | `get_cpu_info` | GetCPUInfoRequest | CPUInfo |
| GetKernelStats | `get_kernel_stats` | GetKernelStatsRequest | KernelStats |
| GetNetworkInfo | `get_network_info` | GetNetworkInfoRequest | NetworkInfo |
| Shutdown | `shutdown` | ShutdownRequest | ShutdownResponse |
| Reboot | `reboot` | RebootRequest | RebootResponse |
| UpgradeFeosBinary | `upgrade_feos_binary` | UpgradeFeosBinaryRequest | UpgradeFeosBinaryResponse |
| GetVersionInfo | `get_version_info` | GetVersionInfoRequest | VersionInfo |

Server-streaming RPCs (StreamKernelLogs, StreamFeOSLogs) are NOT handled here — deferred to WP12.

**Note**: The exact request/response type names may differ. Read the actual proto files in `proto/v1/host.proto` to get correct names.

### T062: Implement Image service proxy

**File**: `feos/nats/src/proxy.rs`

**Steps**: Add `dispatch_image_request()`:

| RPC | snake_case | Request | Response |
|---|---|---|---|
| PullImage | `pull_image` | PullImageRequest | PullImageResponse |
| ListImages | `list_images` | ListImagesRequest | ListImagesResponse |
| DeleteImage | `delete_image` | DeleteImageRequest | DeleteImageResponse |

Server-streaming RPC (WatchImageStatus) is NOT handled here — deferred to WP12.

**Note per FR-037**: ImageService is internal-only over Unix socket locally, but we expose it over NATS for remote image management.

### T063: Register all service control subscriptions

**File**: `feos/nats/src/control.rs`

**Steps**: Extend `ControlIngress::start()` to accept all four service handles and subscribe to their control subjects:

```rust
pub async fn start(
    &self,
    vm_service: Arc<VmServiceImpl>,
    container_service: Arc<ContainerServiceImpl>,
    host_service: Arc<HostServiceImpl>,
    image_service: Arc<ImageServiceImpl>,
) -> Result<()> {
    // VM (from WP10)
    let vm_sub = self.client.subscribe(self.subjects.wildcard_control("vm")).await?;
    tokio::spawn(/* vm handler */);

    // Container
    let container_sub = self.client.subscribe(self.subjects.wildcard_control("container")).await?;
    tokio::spawn(/* container handler */);

    // Host
    let host_sub = self.client.subscribe(self.subjects.wildcard_control("host")).await?;
    tokio::spawn(/* host handler */);

    // Image
    let image_sub = self.client.subscribe(self.subjects.wildcard_control("image")).await?;
    tokio::spawn(/* image handler */);

    log::info!("NATS control ingress started: vm, container, host, image");
    Ok(())
}
```

Each subscription handler loop receives messages, extracts the RPC name from the subject (last segment), and dispatches to the appropriate `dispatch_*_request()` function.

### T064: Verify RPC name mappings

**Steps**:
1. Cross-reference every entry in `contracts/README.md` control subject table
2. Verify that every unary RPC has a corresponding match arm in the proxy dispatch functions
3. Verify that server-streaming RPCs are NOT in the unary dispatch (they'll be handled by WP12's `handle_streaming_request`)
4. Log a warning for unknown RPC names that arrive on control subjects

## Definition of Done

- [ ] All 6 Container unary RPCs are proxied
- [ ] All 9 Host unary RPCs are proxied
- [ ] All 3 Image unary RPCs are proxied
- [ ] All four services have NATS subscriptions registered in `start()`
- [ ] RPC name mappings match contracts/README.md
- [ ] Unknown RPCs return NOT_FOUND status
- [ ] `cargo check --features nats` passes

## Risks

- **Proto type name accuracy**: The exact generated type names depend on proto definitions. Read the actual proto files, not just this document's tables. Enum variants, nested types, and optional fields may require careful handling.
- **Service handle types**: The exact Rust types for service implementations may be wrapped in Arc, behind trait objects, or require specific generics. Read `feos/src/setup.rs` to understand the instantiation pattern.
