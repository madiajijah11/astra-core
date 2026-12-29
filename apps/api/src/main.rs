use axum::{routing::get, Json, Router};
use serde_status::HealthResponse;
use std::net::SocketAddr;
use tracing::info;

mod serde_status;

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        service: "astra-core",
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG")
                .unwrap_or_else(|_| "info,astra_core=debug".into()),
        )
        .init();

    let bind_addr =
        std::env::var("ASTRA_BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8787".into());
    let addr: SocketAddr = bind_addr.parse()?;
    let app = Router::new().route("/health", get(health));
    let listener = tokio::net::TcpListener::bind(addr).await?;

    info!(%addr, "Astra Core API listening");
    axum::serve(listener, app).await?;

    Ok(())
}
