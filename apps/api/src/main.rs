use astra_core::{AstraConfig, AstraRuntime};
use axum::{extract::State, routing::get, Json, Router};
use serde_status::HealthResponse;
use std::{net::SocketAddr, path::PathBuf, time::Duration};
use tokio::net::TcpListener;
use tracing::{info, warn};

mod serde_status;

async fn health(State(runtime): State<AstraRuntime>) -> Json<HealthResponse> {
    let state = runtime.state();
    Json(HealthResponse {
        status: "ok",
        service: runtime.config().runtime.name.clone(),
        runtime_state: format!("{state:?}").to_lowercase(),
    })
}

fn app(runtime: AstraRuntime) -> Router {
    Router::new()
        .route("/health", get(health))
        .with_state(runtime)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config_path = std::env::var_os("ASTRA_CONFIG_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("config/astra.example.toml"));
    let config = AstraConfig::load(&config_path)?;

    let log_filter =
        std::env::var("RUST_LOG").unwrap_or_else(|_| config.observability.log_filter.clone());
    let log_filter = tracing_subscriber::EnvFilter::try_new(log_filter)
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(log_filter).init();

    let bind_addr =
        std::env::var("ASTRA_BIND_ADDR").unwrap_or_else(|_| config.api.bind_addr.clone());
    let addr: SocketAddr = bind_addr
        .parse()
        .map_err(|error| anyhow::anyhow!("invalid ASTRA_BIND_ADDR '{bind_addr}': {error}"))?;

    let listener = TcpListener::bind(addr).await?;
    let shutdown_timeout = Duration::from_secs(config.runtime.shutdown_timeout_seconds);
    let runtime = AstraRuntime::new(config)?;
    runtime.start()?;

    info!(%addr, "Astra Core API listening");
    let (shutdown_started_tx, shutdown_started_rx) = tokio::sync::oneshot::channel();
    let shutdown = async move {
        shutdown_signal().await;
        if shutdown_started_tx.send(()).is_err() {
            tracing::debug!("shutdown observer is no longer waiting");
        }
    };

    let server_runtime = runtime.clone();
    let server = async move {
        axum::serve(listener, app(server_runtime))
            .with_graceful_shutdown(shutdown)
            .await
    };
    tokio::pin!(server);

    tokio::select! {
        result = &mut server => result?,
        _ = shutdown_started_rx => {
            match tokio::time::timeout(shutdown_timeout, &mut server).await {
                Ok(result) => result?,
                Err(_) => warn!(?shutdown_timeout, "graceful shutdown timed out; stopping API server"),
            }
        }
    }

    runtime.shutdown()?;
    Ok(())
}

async fn shutdown_signal() {
    if let Err(error) = tokio::signal::ctrl_c().await {
        tracing::error!(%error, "failed to listen for shutdown signal");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        body::{to_bytes, Body},
        http::{Request, StatusCode},
    };
    use tower::ServiceExt;

    #[tokio::test]
    async fn health_endpoint_reports_runtime_status() {
        let runtime = AstraRuntime::new(AstraConfig::default()).unwrap();
        runtime.start().unwrap();

        let response = app(runtime)
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8(body.to_vec()).unwrap();
        assert!(body.contains("\"status\":\"ok\""));
        assert!(body.contains("\"runtime_state\":\"running\""));
    }
}
