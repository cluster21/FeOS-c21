//! Tower middleware for gRPC request metrics.

use opentelemetry::metrics::{Counter, Histogram, Meter, UpDownCounter};
use opentelemetry::KeyValue;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Instant;
use tower::{Layer, Service};

// ---------------------------------------------------------------------------
// GrpcMetrics — pre-initialized OTel metric instruments
// ---------------------------------------------------------------------------

/// Holds pre-created OTel metric instruments for gRPC monitoring.
#[derive(Clone)]
pub struct GrpcMetrics {
    request_duration: Histogram<f64>,
    requests_total: Counter<u64>,
    active_requests: UpDownCounter<i64>,
}

impl GrpcMetrics {
    /// Create new gRPC metric instruments from the given `Meter`.
    pub fn new(meter: &Meter) -> Self {
        let request_duration = meter
            .f64_histogram("feos.grpc.request.duration")
            .with_unit("ms")
            .with_description("gRPC request processing time")
            .build();

        let requests_total = meter
            .u64_counter("feos.grpc.requests.total")
            .with_description("Total gRPC requests handled")
            .build();

        let active_requests = meter
            .i64_up_down_counter("feos.grpc.active_requests")
            .with_description("Currently in-flight gRPC requests")
            .build();

        Self {
            request_duration,
            requests_total,
            active_requests,
        }
    }
}

// ---------------------------------------------------------------------------
// GrpcMetricsLayer — Tower Layer
// ---------------------------------------------------------------------------

/// Tower `Layer` that wraps services with `GrpcMetricsService`.
#[derive(Clone)]
pub struct GrpcMetricsLayer {
    metrics: GrpcMetrics,
}

impl GrpcMetricsLayer {
    pub fn new(metrics: GrpcMetrics) -> Self {
        Self { metrics }
    }
}

impl<S> Layer<S> for GrpcMetricsLayer {
    type Service = GrpcMetricsService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        GrpcMetricsService {
            inner,
            metrics: self.metrics.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// GrpcMetricsService — Tower Service
// ---------------------------------------------------------------------------

/// Tower `Service` that measures request duration, counts, and active requests.
#[derive(Clone)]
pub struct GrpcMetricsService<S> {
    inner: S,
    metrics: GrpcMetrics,
}

impl<S, B> Service<http::Request<B>> for GrpcMetricsService<S>
where
    S: Service<http::Request<B>, Response = http::Response<B>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let metrics = self.metrics.clone();
        let (service_name, method_name) = extract_grpc_parts(req.uri().path());
        let service_attr = service_name.to_string();
        let method_attr = method_name.to_string();

        // Increment active requests
        metrics
            .active_requests
            .add(1, &[KeyValue::new("service", service_attr.clone())]);

        let start = Instant::now();
        let mut inner = self.inner.clone();

        Box::pin(async move {
            let result = inner.call(req).await;

            let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;

            // Decrement active requests (always, even on error)
            metrics
                .active_requests
                .add(-1, &[KeyValue::new("service", service_attr.clone())]);

            match &result {
                Ok(response) => {
                    let status = extract_grpc_status(response);
                    let attrs = [
                        KeyValue::new("service", service_attr),
                        KeyValue::new("method", method_attr),
                        KeyValue::new("status_code", status.to_string()),
                    ];
                    metrics.request_duration.record(elapsed_ms, &attrs);
                    metrics.requests_total.add(1, &attrs);
                }
                Err(_) => {
                    let attrs = [
                        KeyValue::new("service", service_attr),
                        KeyValue::new("method", method_attr),
                        KeyValue::new("status_code", "error".to_string()),
                    ];
                    metrics.request_duration.record(elapsed_ms, &attrs);
                    metrics.requests_total.add(1, &attrs);
                }
            }

            result
        })
    }
}

// ---------------------------------------------------------------------------
// Helper: parse gRPC service/method from URI path
// ---------------------------------------------------------------------------

/// Parse gRPC service and method names from the URI path.
///
/// Input: `/package.ServiceName/MethodName`
/// Output: `("ServiceName", "MethodName")`
/// Fallback: `("unknown", "unknown")` for malformed paths.
fn extract_grpc_parts(uri_path: &str) -> (&str, &str) {
    let path = uri_path.strip_prefix('/').unwrap_or(uri_path);

    let Some((service_part, method)) = path.split_once('/') else {
        return ("unknown", "unknown");
    };

    if method.is_empty() {
        return ("unknown", "unknown");
    }

    // Strip package prefix: "package.ServiceName" → "ServiceName"
    let service = service_part
        .rsplit_once('.')
        .map(|(_, name)| name)
        .unwrap_or(service_part);

    (service, method)
}

// ---------------------------------------------------------------------------
// Helper: extract gRPC status from response headers
// ---------------------------------------------------------------------------

/// Read gRPC status code from response headers.
///
/// Returns `"0"` (OK) when the `grpc-status` header is missing.
fn extract_grpc_status<B>(response: &http::Response<B>) -> &str {
    response
        .headers()
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("0")
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_grpc_parts_full_path() {
        let (svc, method) = extract_grpc_parts("/feos.VmService/CreateVm");
        assert_eq!(svc, "VmService");
        assert_eq!(method, "CreateVm");
    }

    #[test]
    fn test_extract_grpc_parts_no_package() {
        let (svc, method) = extract_grpc_parts("/VmService/CreateVm");
        assert_eq!(svc, "VmService");
        assert_eq!(method, "CreateVm");
    }

    #[test]
    fn test_extract_grpc_parts_deep_package() {
        let (svc, method) = extract_grpc_parts("/com.example.feos.VmService/ListVms");
        assert_eq!(svc, "VmService");
        assert_eq!(method, "ListVms");
    }

    #[test]
    fn test_extract_grpc_parts_malformed_no_slash() {
        let (svc, method) = extract_grpc_parts("/VmService");
        assert_eq!(svc, "unknown");
        assert_eq!(method, "unknown");
    }

    #[test]
    fn test_extract_grpc_parts_empty() {
        let (svc, method) = extract_grpc_parts("");
        assert_eq!(svc, "unknown");
        assert_eq!(method, "unknown");
    }

    #[test]
    fn test_extract_grpc_parts_trailing_slash() {
        let (svc, method) = extract_grpc_parts("/VmService/");
        assert_eq!(svc, "unknown");
        assert_eq!(method, "unknown");
    }

    #[test]
    fn test_extract_grpc_status_present() {
        let resp = http::Response::builder()
            .header("grpc-status", "2")
            .body(())
            .unwrap();
        assert_eq!(extract_grpc_status(&resp), "2");
    }

    #[test]
    fn test_extract_grpc_status_ok() {
        let resp = http::Response::builder()
            .header("grpc-status", "0")
            .body(())
            .unwrap();
        assert_eq!(extract_grpc_status(&resp), "0");
    }

    #[test]
    fn test_extract_grpc_status_missing() {
        let resp = http::Response::builder().body(()).unwrap();
        assert_eq!(extract_grpc_status(&resp), "0");
    }
}
