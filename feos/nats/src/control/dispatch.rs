// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

//! In-process dispatch of decoded NATS control requests to existing
//! gRPC service handler implementations.
//!
//! This module provides:
//! - [`ControlDispatcher`] trait and [`RegistryDispatcher`] for mapping
//!   (service, method) pairs to handler invocations.
//! - Generic adapter helpers ([`unary_handler`], [`streaming_unsupported`])
//!   used by the main `feos` crate to register concrete per-service handlers.
//! - [`grpc_status_to_nats`] for translating gRPC status codes to NATS
//!   response status codes with semantic parity.

use feos_proto::nats_control::{ControlResponseEnvelope, ResponseStatus};
use prost::Message;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

/// Context carried through the dispatch pipeline for a single request.
#[derive(Debug, Clone)]
pub struct DispatchContext {
    /// Stable retry/dedup identity from the request envelope.
    pub request_id: String,
    /// End-to-end trace/correlation ID.
    pub correlation_id: String,
    /// Fully-qualified gRPC service name.
    pub grpc_service: String,
    /// gRPC method name.
    pub grpc_method: String,
    /// Validated principal identity (already passed auth check).
    pub principal_id: String,
    /// Client-declared deadline as unix timestamp in milliseconds (0 = server default).
    pub deadline_unix_ms: i64,
    /// Serialized proto request payload bytes.
    pub payload: Vec<u8>,
}

/// The result of dispatching a request to a handler.
#[derive(Debug)]
pub struct DispatchResult {
    /// Response status code.
    pub status: ResponseStatus,
    /// Application error code (empty on success).
    pub error_code: String,
    /// Human-readable error message (empty on success).
    pub error_message: String,
    /// Serialized proto response payload bytes (empty on error).
    pub payload: Vec<u8>,
}

impl DispatchResult {
    /// Create a successful dispatch result.
    pub fn ok(payload: Vec<u8>) -> Self {
        Self {
            status: ResponseStatus::Ok,
            error_code: String::new(),
            error_message: String::new(),
            payload,
        }
    }

    /// Create an error dispatch result.
    pub fn error(status: ResponseStatus, error_code: &str, error_message: &str) -> Self {
        Self {
            status,
            error_code: error_code.to_string(),
            error_message: error_message.to_string(),
            payload: Vec::new(),
        }
    }

    /// Create an internal error result.
    pub fn internal_error(message: &str) -> Self {
        Self::error(ResponseStatus::InternalError, "INTERNAL_ERROR", message)
    }

    /// Create a "method not found" result for unknown service/method pairs.
    pub fn unknown_method(service: &str, method: &str) -> Self {
        Self::error(
            ResponseStatus::InvalidRequest,
            "UNKNOWN_METHOD",
            &format!("unknown service/method: {service}/{method}"),
        )
    }

    /// Create a timeout result.
    pub fn timeout() -> Self {
        Self::error(
            ResponseStatus::Timeout,
            "DEADLINE_EXCEEDED",
            "request deadline exceeded",
        )
    }

    /// Convert into a response envelope, filling in request identity fields.
    pub fn into_response(self, ctx: &DispatchContext) -> ControlResponseEnvelope {
        ControlResponseEnvelope {
            request_id: ctx.request_id.clone(),
            correlation_id: ctx.correlation_id.clone(),
            status: self.status.into(),
            error_code: self.error_code,
            error_message: self.error_message,
            payload: self.payload,
            duplicate_suppressed: false,
            responded_at: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
        }
    }
}

/// Trait for dispatching control requests to service handlers.
///
/// Implementations map `(grpc_service, grpc_method)` to concrete handler
/// invocations. The dispatcher receives the full [`DispatchContext`] and
/// returns a [`DispatchResult`].
pub trait ControlDispatcher: Send + Sync + 'static {
    /// Dispatch a request to the appropriate handler.
    fn dispatch(
        &self,
        ctx: DispatchContext,
    ) -> Pin<Box<dyn Future<Output = DispatchResult> + Send + '_>>;
}

/// A handler function type that processes a dispatch context and returns a result.
pub type HandlerFn = Arc<
    dyn Fn(DispatchContext) -> Pin<Box<dyn Future<Output = DispatchResult> + Send>> + Send + Sync,
>;

/// Registry-based dispatcher that maps `(service, method)` pairs to handler functions.
///
/// In WP04, this provides the dispatch contract and stub/unknown-method handling.
/// WP05 registers concrete per-service handlers.
pub struct RegistryDispatcher {
    /// Handlers keyed by `"<service>/<method>"`.
    handlers: HashMap<String, HandlerFn>,
}

impl RegistryDispatcher {
    /// Create a new empty registry dispatcher.
    pub fn new() -> Self {
        Self {
            handlers: HashMap::new(),
        }
    }

    /// Register a handler for a specific service/method pair.
    ///
    /// The key is `"<service_short_name>/<method>"`, e.g. `"vm/CreateVm"`.
    pub fn register<F, Fut>(&mut self, service: &str, method: &str, handler: F)
    where
        F: Fn(DispatchContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = DispatchResult> + Send + 'static,
    {
        let key = format!("{service}/{method}");
        self.handlers
            .insert(key, Arc::new(move |ctx| Box::pin(handler(ctx))));
    }

    /// Check if a handler exists for the given service/method.
    pub fn has_handler(&self, service: &str, method: &str) -> bool {
        let key = format!("{service}/{method}");
        self.handlers.contains_key(&key)
    }

    /// Return the number of registered handlers.
    pub fn handler_count(&self) -> usize {
        self.handlers.len()
    }
}

impl Default for RegistryDispatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl ControlDispatcher for RegistryDispatcher {
    fn dispatch(
        &self,
        ctx: DispatchContext,
    ) -> Pin<Box<dyn Future<Output = DispatchResult> + Send + '_>> {
        // Normalize the gRPC service name to the short token for lookup
        let service_short = crate::subjects::normalize_grpc_service(&ctx.grpc_service);

        let key = match service_short {
            Some(svc) => format!("{svc}/{}", ctx.grpc_method),
            None => {
                // Unknown service — return error immediately
                let result = DispatchResult::unknown_method(&ctx.grpc_service, &ctx.grpc_method);
                return Box::pin(async move { result });
            }
        };

        match self.handlers.get(&key) {
            Some(handler) => handler(ctx),
            None => {
                let service = service_short.unwrap_or(&ctx.grpc_service);
                let method = ctx.grpc_method.clone();
                let result = DispatchResult::unknown_method(service, &method);
                Box::pin(async move { result })
            }
        }
    }
}

// --- WP06: Endpoint idempotency safeguard hooks ---

/// Classification of an endpoint's mutation behavior for idempotency decisions.
///
/// This is used by the dispatch layer to determine whether additional
/// idempotency safeguards are needed beyond transport-level dedup.
///
/// ## Design rationale
///
/// Transport-level dedup (TTL-bounded cache in `control/dedup.rs`) handles
/// short-window exact duplicates. However, for mutating operations, duplicate
/// retries that arrive after the dedup window expires could still cause
/// unintended side effects. Endpoint-level classification enables the
/// dispatch layer to apply appropriate safeguards per-method.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndpointMutability {
    /// Read-only endpoint — safe to retry without any guards.
    /// Examples: GetVm, ListVms, Hostname, GetMemory
    ReadOnly,
    /// Create/mutating endpoint — may need idempotency key checking.
    /// Examples: CreateVm, CreateContainer, PullImage
    Mutating,
    /// Naturally idempotent mutating endpoint — repeated calls produce the same result.
    /// Examples: DeleteVm, ShutdownVm, StopContainer
    IdempotentMutating,
}

/// Trait for endpoints to declare their idempotency characteristics.
///
/// Implement this for service-specific command types to enable the dispatch
/// layer to apply appropriate safeguards. A default implementation classifies
/// all endpoints as `ReadOnly` (safe).
pub trait IdempotencyGuard {
    /// Return the mutation classification for this endpoint.
    fn mutability(&self) -> EndpointMutability {
        EndpointMutability::ReadOnly
    }

    /// Check whether a request with this identity has already been processed
    /// at the application level, beyond transport dedup.
    ///
    /// For `Mutating` endpoints, this hook allows checking application state
    /// (e.g., "does a VM with this creation request_id already exist?").
    /// Returns `Some(payload)` with a cached response if the operation was
    /// already applied, or `None` to proceed with normal dispatch.
    ///
    /// Default implementation always returns `None` (no app-level guard).
    fn check_idempotency(&self, _request_id: &str) -> Option<Vec<u8>> {
        None
    }
}

/// Classify a service/method pair by mutation behavior.
///
/// This provides a static classification based on known method semantics.
/// Methods not explicitly listed default to `ReadOnly`.
///
/// ## Classification rules
///
/// - **ReadOnly**: Get*, List*, Hostname, GetMemory, GetCPUInfo, etc.
/// - **Mutating**: Create*, PullImage, Start*, AttachDisk, AttachNic
/// - **IdempotentMutating**: Delete*, Shutdown*, Stop*, Pause*, Resume*,
///   DetachDisk, DetachNic, Reboot, UpgradeFeosBinary, Kill
pub fn classify_endpoint(service: &str, method: &str) -> EndpointMutability {
    // Read-only patterns
    if method.starts_with("Get")
        || method.starts_with("List")
        || method == "Hostname"
        || method == "Ping"
        || method == "PingVm"
        || method == "Wait"
        || method.starts_with("Stream")
        || method.starts_with("Watch")
        || method == "GetVersionInfo"
    {
        return EndpointMutability::ReadOnly;
    }

    // Naturally idempotent mutating operations
    if method.starts_with("Delete")
        || method.starts_with("Shutdown")
        || method.starts_with("Stop")
        || method.starts_with("Pause")
        || method.starts_with("Resume")
        || method.starts_with("Detach")
        || method == "Reboot"
        || method == "UpgradeFeosBinary"
        || method == "Kill"
    {
        return EndpointMutability::IdempotentMutating;
    }

    // Remaining methods are considered mutating (create, start, attach, pull, etc.)
    // These need idempotency safeguards for retry safety.
    let _ = service; // service context available for future refinement
    EndpointMutability::Mutating
}

// --- WP05: Generic adapter helpers for building per-service dispatch handlers ---

/// Map a gRPC status code to the corresponding NATS response status.
///
/// This ensures semantic parity between direct gRPC calls and NATS-dispatched
/// calls: the same error conditions produce equivalent status codes.
pub fn grpc_status_to_nats(code: tonic::Code) -> ResponseStatus {
    match code {
        tonic::Code::Ok => ResponseStatus::Ok,
        tonic::Code::InvalidArgument
        | tonic::Code::NotFound
        | tonic::Code::AlreadyExists
        | tonic::Code::FailedPrecondition
        | tonic::Code::OutOfRange
        | tonic::Code::Unimplemented => ResponseStatus::InvalidRequest,
        tonic::Code::Unauthenticated | tonic::Code::PermissionDenied => {
            ResponseStatus::Unauthenticated
        }
        tonic::Code::DeadlineExceeded | tonic::Code::Cancelled => ResponseStatus::Timeout,
        tonic::Code::Unavailable => ResponseStatus::TransportUnavailable,
        _ => ResponseStatus::InternalError,
    }
}

/// Create a dispatch handler for a unary method that sends commands to
/// a service backend via an `mpsc` channel.
///
/// This is the primary adapter building block for WP05. The caller provides:
/// - `tx`: a clone of the service's command channel sender
/// - `command_fn`: a closure that creates the service `Command` variant from
///   the decoded proto request and a oneshot response channel
///
/// The handler decodes `DispatchContext.payload` into `Req`, sends the command,
/// awaits the response, and encodes the response back to bytes.
///
/// The error type `E` must be convertible to `tonic::Status` (which all service
/// error types implement via `Into<Status>`).
pub async fn unary_handler<Req, Resp, Cmd, E, F>(
    ctx: DispatchContext,
    tx: &mpsc::Sender<Cmd>,
    command_fn: F,
) -> DispatchResult
where
    Req: Message + Default,
    Resp: Message,
    E: Into<tonic::Status>,
    Cmd: Send + 'static,
    F: FnOnce(Req, oneshot::Sender<Result<Resp, E>>) -> Cmd,
{
    // Decode the request payload
    let req = match Req::decode(ctx.payload.as_slice()) {
        Ok(r) => r,
        Err(e) => {
            return DispatchResult::error(
                ResponseStatus::InvalidRequest,
                "DECODE_FAILED",
                &format!("failed to decode request payload: {e}"),
            );
        }
    };

    // Create the command with a oneshot response channel
    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = command_fn(req, resp_tx);

    // Send to the service dispatcher
    if let Err(e) = tx.send(cmd).await {
        return DispatchResult::internal_error(&format!(
            "failed to send command to service dispatcher: {e}"
        ));
    }

    // Await the response
    match resp_rx.await {
        Ok(Ok(response)) => DispatchResult::ok(response.encode_to_vec()),
        Ok(Err(e)) => {
            let status: tonic::Status = e.into();
            DispatchResult::error(
                grpc_status_to_nats(status.code()),
                status.code().description(),
                status.message(),
            )
        }
        Err(_) => DispatchResult::internal_error("service dispatcher dropped response channel"),
    }
}

/// Create a dispatch handler for a unary method that uses a simpler command
/// variant where the request is not passed as an argument (e.g. `Command::GetHostname(responder)`).
///
/// This variant is useful for Host service commands that only take a responder.
pub async fn unary_handler_no_req<Resp, Cmd, E, F>(
    ctx: DispatchContext,
    tx: &mpsc::Sender<Cmd>,
    command_fn: F,
) -> DispatchResult
where
    Resp: Message,
    E: Into<tonic::Status>,
    Cmd: Send + 'static,
    F: FnOnce(oneshot::Sender<Result<Resp, E>>) -> Cmd,
{
    // For no-request commands, the payload should be empty (or a zero-byte message).
    // We don't need to decode anything.
    let _ = ctx.payload;

    let (resp_tx, resp_rx) = oneshot::channel();
    let cmd = command_fn(resp_tx);

    if let Err(e) = tx.send(cmd).await {
        return DispatchResult::internal_error(&format!(
            "failed to send command to service dispatcher: {e}"
        ));
    }

    match resp_rx.await {
        Ok(Ok(response)) => DispatchResult::ok(response.encode_to_vec()),
        Ok(Err(e)) => {
            let status: tonic::Status = e.into();
            DispatchResult::error(
                grpc_status_to_nats(status.code()),
                status.code().description(),
                status.message(),
            )
        }
        Err(_) => DispatchResult::internal_error("service dispatcher dropped response channel"),
    }
}

/// Create a dispatch result for a streaming method that is explicitly
/// unsupported in phase 1 of the NATS transport.
///
/// Use this to register streaming methods so they don't silently fall through
/// as "unknown method" errors, but instead return a clear, documented rejection.
pub fn streaming_unsupported(method_name: &str) -> DispatchResult {
    DispatchResult::error(
        ResponseStatus::InvalidRequest,
        "STREAMING_UNSUPPORTED",
        &format!(
            "{method_name} is a streaming method not supported over NATS in phase 1"
        ),
    )
}

/// Register all streaming methods as explicitly unsupported for a service.
///
/// Reads from the method registry and registers unsupported handlers for all
/// streaming methods of the given service.
pub fn register_streaming_unsupported(
    dispatcher: &mut RegistryDispatcher,
    service: &'static str,
) {
    use crate::control::adapters::registry::streaming_methods;

    for method in streaming_methods().filter(|m| m.service == service) {
        let method_name = method.method;
        dispatcher.register(service, method_name, move |_ctx| async move {
            streaming_unsupported(method_name)
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_ctx(service: &str, method: &str) -> DispatchContext {
        DispatchContext {
            request_id: "req-test".into(),
            correlation_id: "corr-test".into(),
            grpc_service: service.into(),
            grpc_method: method.into(),
            principal_id: "admin@cluster".into(),
            deadline_unix_ms: 0,
            payload: vec![],
        }
    }

    #[tokio::test]
    async fn unknown_service_returns_invalid_request() {
        let dispatcher = RegistryDispatcher::new();
        let ctx = test_ctx("unknown.Service", "SomeMethod");
        let result = dispatcher.dispatch(ctx).await;
        assert_eq!(result.status, ResponseStatus::InvalidRequest);
        assert_eq!(result.error_code, "UNKNOWN_METHOD");
        assert!(result.error_message.contains("unknown.Service"));
    }

    #[tokio::test]
    async fn known_service_unknown_method_returns_invalid_request() {
        let dispatcher = RegistryDispatcher::new();
        let ctx = test_ctx("feos.vm.vmm.api.v1.VMService", "NonexistentMethod");
        let result = dispatcher.dispatch(ctx).await;
        assert_eq!(result.status, ResponseStatus::InvalidRequest);
        assert_eq!(result.error_code, "UNKNOWN_METHOD");
        assert!(result.error_message.contains("NonexistentMethod"));
    }

    #[tokio::test]
    async fn registered_handler_is_invoked() {
        let mut dispatcher = RegistryDispatcher::new();
        dispatcher.register("vm", "CreateVm", |_ctx| async {
            DispatchResult::ok(b"vm-created".to_vec())
        });

        let ctx = test_ctx("feos.vm.vmm.api.v1.VMService", "CreateVm");
        let result = dispatcher.dispatch(ctx).await;
        assert_eq!(result.status, ResponseStatus::Ok);
        assert_eq!(result.payload, b"vm-created");
    }

    #[tokio::test]
    async fn handler_receives_correct_context() {
        let mut dispatcher = RegistryDispatcher::new();
        dispatcher.register("host", "Hostname", |ctx| async move {
            assert_eq!(ctx.principal_id, "admin@cluster");
            assert_eq!(ctx.request_id, "req-test");
            DispatchResult::ok(vec![])
        });

        let ctx = test_ctx("feos.host.v1.HostService", "Hostname");
        let result = dispatcher.dispatch(ctx).await;
        assert_eq!(result.status, ResponseStatus::Ok);
    }

    #[tokio::test]
    async fn handler_can_return_error() {
        let mut dispatcher = RegistryDispatcher::new();
        dispatcher.register("vm", "DeleteVm", |_ctx| async {
            DispatchResult::internal_error("vm not found")
        });

        let ctx = test_ctx("feos.vm.vmm.api.v1.VMService", "DeleteVm");
        let result = dispatcher.dispatch(ctx).await;
        assert_eq!(result.status, ResponseStatus::InternalError);
        assert!(result.error_message.contains("vm not found"));
    }

    #[test]
    fn has_handler_check() {
        let mut dispatcher = RegistryDispatcher::new();
        assert!(!dispatcher.has_handler("vm", "CreateVm"));
        dispatcher.register("vm", "CreateVm", |_ctx| async {
            DispatchResult::ok(vec![])
        });
        assert!(dispatcher.has_handler("vm", "CreateVm"));
        assert!(!dispatcher.has_handler("vm", "DeleteVm"));
    }

    #[test]
    fn handler_count() {
        let mut dispatcher = RegistryDispatcher::new();
        assert_eq!(dispatcher.handler_count(), 0);
        dispatcher.register("vm", "CreateVm", |_ctx| async {
            DispatchResult::ok(vec![])
        });
        dispatcher.register("vm", "DeleteVm", |_ctx| async {
            DispatchResult::ok(vec![])
        });
        assert_eq!(dispatcher.handler_count(), 2);
    }

    #[test]
    fn dispatch_result_ok_constructor() {
        let r = DispatchResult::ok(b"data".to_vec());
        assert_eq!(r.status, ResponseStatus::Ok);
        assert!(r.error_code.is_empty());
        assert!(r.error_message.is_empty());
        assert_eq!(r.payload, b"data");
    }

    #[test]
    fn dispatch_result_error_constructor() {
        let r = DispatchResult::error(ResponseStatus::Unauthenticated, "AUTH_FAIL", "no creds");
        assert_eq!(r.status, ResponseStatus::Unauthenticated);
        assert_eq!(r.error_code, "AUTH_FAIL");
        assert_eq!(r.error_message, "no creds");
        assert!(r.payload.is_empty());
    }

    #[test]
    fn dispatch_result_timeout_constructor() {
        let r = DispatchResult::timeout();
        assert_eq!(r.status, ResponseStatus::Timeout);
        assert_eq!(r.error_code, "DEADLINE_EXCEEDED");
    }

    #[test]
    fn dispatch_result_into_response_preserves_identity() {
        let ctx = test_ctx("feos.vm.vmm.api.v1.VMService", "CreateVm");
        let r = DispatchResult::ok(b"payload".to_vec());
        let resp = r.into_response(&ctx);

        assert_eq!(resp.request_id, "req-test");
        assert_eq!(resp.correlation_id, "corr-test");
        assert_eq!(resp.status(), ResponseStatus::Ok);
        assert_eq!(resp.payload, b"payload");
        assert!(!resp.duplicate_suppressed);
        assert!(resp.responded_at.is_some());
    }

    #[test]
    fn dispatch_result_into_response_error_preserves_codes() {
        let ctx = test_ctx("svc", "method");
        let r = DispatchResult::error(ResponseStatus::InternalError, "CODE", "message");
        let resp = r.into_response(&ctx);

        assert_eq!(resp.status(), ResponseStatus::InternalError);
        assert_eq!(resp.error_code, "CODE");
        assert_eq!(resp.error_message, "message");
    }

    // --- WP05 T031: Parity tests for adapter helpers ---

    /// Mock error type that implements Into<tonic::Status>
    #[derive(Debug)]
    struct MockServiceError(String);
    impl From<MockServiceError> for tonic::Status {
        fn from(e: MockServiceError) -> Self {
            tonic::Status::internal(e.0)
        }
    }

    /// Mock command enum for testing unary_handler.
    /// Uses boxed Any so the same enum works for any proto response type.
    enum MockCommand {
        Echo(
            Box<dyn std::any::Any + Send>,
            Box<dyn std::any::Any + Send>,
        ),
        Fail(Box<dyn std::any::Any + Send>),
    }

    /// Helper to create an Echo command for a given response type
    fn echo_cmd<Resp: Send + 'static>(
        response: Resp,
        resp_tx: tokio::sync::oneshot::Sender<Result<Resp, MockServiceError>>,
    ) -> MockCommand {
        MockCommand::Echo(Box::new(response), Box::new(resp_tx))
    }

    /// Helper to create a Fail command for a given response type
    fn fail_cmd<Resp: Send + 'static>(
        resp_tx: tokio::sync::oneshot::Sender<Result<Resp, MockServiceError>>,
    ) -> MockCommand {
        MockCommand::Fail(Box::new(resp_tx))
    }

    /// Helper to run a mock echo backend that sends back the given response
    async fn mock_echo_backend<Resp: Send + 'static>(
        mut rx: tokio::sync::mpsc::Receiver<MockCommand>,
    ) {
        if let Some(MockCommand::Echo(resp, sender)) = rx.recv().await {
            let resp = *resp.downcast::<Resp>().unwrap();
            let sender = *sender
                .downcast::<tokio::sync::oneshot::Sender<Result<Resp, MockServiceError>>>()
                .unwrap();
            let _ = sender.send(Ok(resp));
        }
    }

    /// Helper to run a mock fail backend
    async fn mock_fail_backend<Resp: Send + 'static>(
        mut rx: tokio::sync::mpsc::Receiver<MockCommand>,
        error: MockServiceError,
    ) {
        if let Some(MockCommand::Fail(sender)) = rx.recv().await {
            let sender = *sender
                .downcast::<tokio::sync::oneshot::Sender<Result<Resp, MockServiceError>>>()
                .unwrap();
            let _ = sender.send(Err(error));
        }
    }

    /// Helper to run a mock drop backend (drops the response sender without replying)
    async fn mock_drop_backend(mut rx: tokio::sync::mpsc::Receiver<MockCommand>) {
        if let Some(MockCommand::Echo(_, _sender)) = rx.recv().await {
            // drop sender without sending
        }
    }

    fn make_ctx_with_payload(service: &str, method: &str, payload: Vec<u8>) -> DispatchContext {
        DispatchContext {
            request_id: "req-parity".into(),
            correlation_id: "corr-parity".into(),
            grpc_service: service.into(),
            grpc_method: method.into(),
            principal_id: "admin@cluster".into(),
            deadline_unix_ms: 0,
            payload,
        }
    }

    #[tokio::test]
    async fn unary_handler_success_encodes_response() {
        // Test that unary_handler correctly decodes request, dispatches, and encodes response
        use feos_proto::host_service::{HostnameRequest, HostnameResponse};

        let (tx, rx) = tokio::sync::mpsc::channel::<MockCommand>(1);

        let expected_response = HostnameResponse {
            hostname: "test-host".into(),
        };

        // Spawn a mock service backend
        tokio::spawn(mock_echo_backend::<HostnameResponse>(rx));

        let req = HostnameRequest {};
        let req_bytes = prost::Message::encode_to_vec(&req);

        let ctx = make_ctx_with_payload(
            "feos.host.v1.HostService",
            "Hostname",
            req_bytes,
        );

        let result = unary_handler::<HostnameRequest, HostnameResponse, _, _, _>(
            ctx,
            &tx,
            |_req, resp_tx| echo_cmd(expected_response.clone(), resp_tx),
        )
        .await;

        assert_eq!(result.status, ResponseStatus::Ok);
        let decoded = HostnameResponse::decode(result.payload.as_slice()).unwrap();
        assert_eq!(decoded.hostname, "test-host");
    }

    #[tokio::test]
    async fn unary_handler_invalid_payload_returns_decode_error() {
        use feos_proto::vm_service::{CreateVmRequest, CreateVmResponse};

        let (tx, _rx) = tokio::sync::mpsc::channel::<MockCommand>(1);

        let ctx = make_ctx_with_payload(
            "feos.vm.vmm.api.v1.VMService",
            "CreateVm",
            vec![0xFF, 0xFF, 0xFF], // garbage bytes
        );

        let result = unary_handler::<CreateVmRequest, CreateVmResponse, _, _, _>(
            ctx,
            &tx,
            |_req, resp_tx| echo_cmd(CreateVmResponse::default(), resp_tx),
        )
        .await;

        assert_eq!(result.status, ResponseStatus::InvalidRequest);
        assert_eq!(result.error_code, "DECODE_FAILED");
    }

    #[tokio::test]
    async fn unary_handler_service_error_maps_to_nats_status() {
        use feos_proto::host_service::{HostnameRequest, HostnameResponse};

        let (tx, rx) = tokio::sync::mpsc::channel::<MockCommand>(1);

        tokio::spawn(mock_fail_backend::<HostnameResponse>(
            rx,
            MockServiceError("something broke".into()),
        ));

        let req_bytes = HostnameRequest {}.encode_to_vec();
        let ctx = make_ctx_with_payload("feos.host.v1.HostService", "Hostname", req_bytes);

        let result = unary_handler::<HostnameRequest, HostnameResponse, _, _, _>(
            ctx,
            &tx,
            |_req, resp_tx| fail_cmd(resp_tx),
        )
        .await;

        // MockServiceError converts to tonic::Status::internal
        assert_eq!(result.status, ResponseStatus::InternalError);
        assert!(result.error_message.contains("something broke"));
    }

    #[tokio::test]
    async fn unary_handler_dropped_channel_returns_internal_error() {
        use feos_proto::host_service::{HostnameRequest, HostnameResponse};

        let (tx, rx) = tokio::sync::mpsc::channel::<MockCommand>(1);

        // Backend drops the response sender immediately
        tokio::spawn(mock_drop_backend(rx));

        let req_bytes = HostnameRequest {}.encode_to_vec();
        let ctx = make_ctx_with_payload("feos.host.v1.HostService", "Hostname", req_bytes);

        let result = unary_handler::<HostnameRequest, HostnameResponse, _, _, _>(
            ctx,
            &tx,
            |_req, resp_tx| echo_cmd(HostnameResponse::default(), resp_tx),
        )
        .await;

        assert_eq!(result.status, ResponseStatus::InternalError);
        assert!(result.error_message.contains("dropped response channel"));
    }

    #[tokio::test]
    async fn unary_handler_closed_channel_returns_internal_error() {
        use feos_proto::host_service::{HostnameRequest, HostnameResponse};

        let (tx, rx) = tokio::sync::mpsc::channel::<MockCommand>(1);
        // Drop the receiver immediately — send should fail
        drop(rx);

        let req_bytes = HostnameRequest {}.encode_to_vec();
        let ctx = make_ctx_with_payload("feos.host.v1.HostService", "Hostname", req_bytes);

        let result = unary_handler::<HostnameRequest, HostnameResponse, _, _, _>(
            ctx,
            &tx,
            |_req, resp_tx| echo_cmd(HostnameResponse::default(), resp_tx),
        )
        .await;

        assert_eq!(result.status, ResponseStatus::InternalError);
        assert!(result.error_message.contains("failed to send command"));
    }

    #[tokio::test]
    async fn unary_handler_no_req_success() {
        use feos_proto::host_service::HostnameResponse;

        let (tx, rx) = tokio::sync::mpsc::channel::<MockCommand>(1);

        let expected_response = HostnameResponse {
            hostname: "no-req-host".into(),
        };

        // Spawn a mock echo backend using the same helper (the command_fn closure
        // will pack the resp_tx into an Echo variant with a dummy first field)
        tokio::spawn(mock_echo_backend::<HostnameResponse>(rx));

        let ctx = make_ctx_with_payload("feos.host.v1.HostService", "Hostname", vec![]);

        let result = unary_handler_no_req::<HostnameResponse, _, _, _>(
            ctx,
            &tx,
            |resp_tx| echo_cmd(expected_response.clone(), resp_tx),
        )
        .await;

        assert_eq!(result.status, ResponseStatus::Ok);
        let decoded = HostnameResponse::decode(result.payload.as_slice()).unwrap();
        assert_eq!(decoded.hostname, "no-req-host");
    }

    #[test]
    fn streaming_unsupported_returns_correct_error() {
        let result = streaming_unsupported("StreamVmEvents");
        assert_eq!(result.status, ResponseStatus::InvalidRequest);
        assert_eq!(result.error_code, "STREAMING_UNSUPPORTED");
        assert!(result.error_message.contains("StreamVmEvents"));
        assert!(result.error_message.contains("phase 1"));
    }

    #[test]
    fn grpc_status_to_nats_mapping_parity() {
        // Verify all gRPC status codes map to appropriate NATS statuses
        assert_eq!(grpc_status_to_nats(tonic::Code::Ok), ResponseStatus::Ok);
        assert_eq!(grpc_status_to_nats(tonic::Code::InvalidArgument), ResponseStatus::InvalidRequest);
        assert_eq!(grpc_status_to_nats(tonic::Code::NotFound), ResponseStatus::InvalidRequest);
        assert_eq!(grpc_status_to_nats(tonic::Code::AlreadyExists), ResponseStatus::InvalidRequest);
        assert_eq!(grpc_status_to_nats(tonic::Code::FailedPrecondition), ResponseStatus::InvalidRequest);
        assert_eq!(grpc_status_to_nats(tonic::Code::OutOfRange), ResponseStatus::InvalidRequest);
        assert_eq!(grpc_status_to_nats(tonic::Code::Unimplemented), ResponseStatus::InvalidRequest);
        assert_eq!(grpc_status_to_nats(tonic::Code::Unauthenticated), ResponseStatus::Unauthenticated);
        assert_eq!(grpc_status_to_nats(tonic::Code::PermissionDenied), ResponseStatus::Unauthenticated);
        assert_eq!(grpc_status_to_nats(tonic::Code::DeadlineExceeded), ResponseStatus::Timeout);
        assert_eq!(grpc_status_to_nats(tonic::Code::Cancelled), ResponseStatus::Timeout);
        assert_eq!(grpc_status_to_nats(tonic::Code::Unavailable), ResponseStatus::TransportUnavailable);
        assert_eq!(grpc_status_to_nats(tonic::Code::Internal), ResponseStatus::InternalError);
        assert_eq!(grpc_status_to_nats(tonic::Code::Unknown), ResponseStatus::InternalError);
        assert_eq!(grpc_status_to_nats(tonic::Code::DataLoss), ResponseStatus::InternalError);
        assert_eq!(grpc_status_to_nats(tonic::Code::ResourceExhausted), ResponseStatus::InternalError);
    }

    #[tokio::test]
    async fn register_streaming_unsupported_covers_vm() {
        let mut dispatcher = RegistryDispatcher::new();
        register_streaming_unsupported(&mut dispatcher, "vm");

        // StreamVmEvents should be registered
        assert!(dispatcher.has_handler("vm", "StreamVmEvents"));
        assert!(dispatcher.has_handler("vm", "StreamVmConsole"));

        // Verify it returns the correct error
        let ctx = test_ctx("feos.vm.vmm.api.v1.VMService", "StreamVmEvents");
        let result = dispatcher.dispatch(ctx).await;
        assert_eq!(result.status, ResponseStatus::InvalidRequest);
        assert_eq!(result.error_code, "STREAMING_UNSUPPORTED");
    }

    #[tokio::test]
    async fn register_streaming_unsupported_covers_all_services() {
        let mut dispatcher = RegistryDispatcher::new();
        register_streaming_unsupported(&mut dispatcher, "vm");
        register_streaming_unsupported(&mut dispatcher, "container");
        register_streaming_unsupported(&mut dispatcher, "host");
        register_streaming_unsupported(&mut dispatcher, "image");

        // Check all streaming methods are registered
        assert!(dispatcher.has_handler("vm", "StreamVmEvents"));
        assert!(dispatcher.has_handler("vm", "StreamVmConsole"));
        assert!(dispatcher.has_handler("container", "StreamContainerLogs"));
        assert!(dispatcher.has_handler("container", "StreamContainerEvents"));
        assert!(dispatcher.has_handler("host", "StreamKernelLogs"));
        assert!(dispatcher.has_handler("host", "StreamFeOSLogs"));
        assert!(dispatcher.has_handler("image", "WatchImageStatus"));
    }

    #[tokio::test]
    async fn parity_test_response_envelope_roundtrip() {
        // Verify that a dispatch result can roundtrip through the response envelope
        use feos_proto::vm_service::ListVmsResponse;

        let inner_response = ListVmsResponse { vms: vec![] };
        let result = DispatchResult::ok(inner_response.encode_to_vec());

        let ctx = make_ctx_with_payload(
            "feos.vm.vmm.api.v1.VMService",
            "ListVms",
            vec![],
        );

        let envelope = result.into_response(&ctx);

        // Decode envelope and inner response
        assert_eq!(envelope.request_id, "req-parity");
        assert_eq!(envelope.correlation_id, "corr-parity");
        assert_eq!(envelope.status(), ResponseStatus::Ok);

        let decoded = ListVmsResponse::decode(envelope.payload.as_slice()).unwrap();
        assert_eq!(decoded.vms.len(), 0);
    }
}
