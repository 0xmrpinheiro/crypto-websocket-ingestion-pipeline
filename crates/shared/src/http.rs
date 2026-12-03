use crate::Metrics;
use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::get;
use axum::Router;
use prometheus::{TextEncoder, TEXT_FORMAT};
use std::time::Duration;

/// When a message has been waiting longer than this, storing it keeps failing.
const STUCK_AFTER: Duration = Duration::from_secs(60);

/// The HTTP endpoints of both programs: `/health` and `/metrics`.
pub fn router(metrics: Metrics) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/metrics", get(render_metrics))
        .with_state(metrics)
}

async fn health(State(metrics): State<Metrics>) -> Response {
    let waiting = metrics.unstored_for();
    if waiting <= STUCK_AFTER {
        return Json(serde_json::json!({"status": "ok"})).into_response();
    }
    let body = serde_json::json!({
        "status": "stuck",
        "oldest_unstored_seconds": waiting.as_secs(),
    });
    (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
}

/// Prometheus 3 rejects a response without a Content-Type.
async fn render_metrics(State(metrics): State<Metrics>) -> Response {
    match TextEncoder::new().encode_to_string(&metrics.registry().gather()) {
        Ok(body) => ([(header::CONTENT_TYPE, TEXT_FORMAT)], body).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn get(path: &str) -> String {
        get_from(path, Metrics::new().unwrap()).await
    }

    async fn get_from(path: &str, metrics: Metrics) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        metrics.increment_messages();
        tokio::spawn(async move { axum::serve(listener, router(metrics)).await });

        let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let request =
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    }

    #[tokio::test]
    async fn metrics_have_the_prometheus_content_type() {
        let response = get("/metrics").await;
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");
        assert!(response.contains("\r\ncontent-type: text/plain; version=0.0.4\r\n"), "{response}");
        assert!(response.contains("\nmessages_processed_total 1\n"), "{response}");
        assert!(response.contains("\nreconnect_count 0\n"), "{response}");
    }

    #[tokio::test]
    async fn health_is_json() {
        let response = get("/health").await;
        assert!(response.contains("\r\ncontent-type: application/json\r\n"), "{response}");
        assert!(response.ends_with(r#"{"status":"ok"}"#), "{response}");
    }

    #[tokio::test]
    async fn health_reports_stuck_storage() {
        let metrics = Metrics::new().unwrap();
        let ago = |seconds| Instant::now().checked_sub(Duration::from_secs(seconds));

        metrics.set_unstored_since(ago(30));
        let response = get_from("/health", metrics.clone()).await;
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"), "{response}");

        metrics.set_unstored_since(ago(90));
        let response = get_from("/health", metrics.clone()).await;
        assert!(response.starts_with("HTTP/1.1 503 "), "{response}");
        assert!(response.contains(r#""oldest_unstored_seconds":90"#), "{response}");

        metrics.set_unstored_since(None);
        let response = get_from("/health", metrics).await;
        assert!(response.ends_with(r#"{"status":"ok"}"#), "{response}");
    }
}
