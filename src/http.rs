//! Health and metrics endpoint.

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;

/// Produces the metrics page: called on every scrape, so the values are as fresh as the scrape.
pub type Render = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = String> + Send>> + Send + Sync>;

/// A client that has not sent the headers of its request by then is disconnected.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

fn text(status: StatusCode, body: impl IntoResponse) -> Response {
    (status, [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], body).into_response()
}

pub(crate) async fn not_found() -> Response {
    text(StatusCode::NOT_FOUND, "404 page not found\n")
}

async fn metrics(State(render): State<Render>) -> Response {
    text(StatusCode::OK, render().await)
}

#[cfg(feature = "heap-profiling")]
async fn heap() -> Response {
    match crate::heap::profile().await {
        Ok(profile) => ([(header::CONTENT_TYPE, "application/octet-stream")], profile).into_response(),
        Err(e) => text(StatusCode::INTERNAL_SERVER_ERROR, e + "\n"),
    }
}

/// `/metrics` and `/healthz`; `GET` and `HEAD` only.
pub fn router(render: Render) -> Router {
    let router =
        Router::new().route("/healthz", get(|| async { text(StatusCode::OK, "OK\n") })).route("/metrics", get(metrics));
    #[cfg(feature = "heap-profiling")]
    let router = router.route("/debug/pprof/heap", get(heap));
    router.fallback(not_found).with_state(render)
}

/// HTTP/1 with a deadline for the headers: what both servers of the driver need.
pub(crate) fn server<A>(server: axum_server::Server<SocketAddr, A>) -> axum_server::Server<SocketAddr, A> {
    let mut server = server.http1_only().accept_error_handler(|_, e| tracing::warn!(error = %e, "accept failed"));
    server.http_builder().http1().header_read_timeout(HEADER_READ_TIMEOUT);
    server
}

/// Serves `/metrics` and `/healthz` until the process is stopped.
pub async fn serve(address: SocketAddr, render: Render) -> std::io::Result<()> {
    tracing::info!(%address, "serving metrics");
    server(axum_server::bind(address)).serve(router(render).into_make_service()).await
}

#[cfg(test)]
mod tests {
    use axum::body::{Body, Bytes};
    use axum::http::{Method, Request};
    use tower::ServiceExt;

    use super::*;

    async fn get(method: Method, path: &str) -> (StatusCode, Bytes) {
        let render: Render = Arc::new(|| Box::pin(async { "local_path_csi_test 1\n".to_string() }));
        let request = Request::builder().method(method).uri(path).body(Body::empty()).unwrap();
        let response = router(render).oneshot(request).await.unwrap();
        let status = response.status();
        (status, axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap())
    }

    #[tokio::test]
    async fn endpoints() {
        assert_eq!(get(Method::GET, "/healthz").await.0, StatusCode::OK);
        assert_eq!(get(Method::GET, "/metrics").await, (StatusCode::OK, Bytes::from("local_path_csi_test 1\n")));
        assert_eq!(get(Method::GET, "/other").await.0, StatusCode::NOT_FOUND);
        assert_eq!(get(Method::POST, "/metrics").await.0, StatusCode::METHOD_NOT_ALLOWED);
    }
}
