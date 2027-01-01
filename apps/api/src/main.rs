use anyhow::{Context, Result};
use astra_core::{
    AstraConfig, AstraRuntime, MemoryConsolidationWorkflow, MemoryEngine,
    MemoryLifecycleAutomationScheduler, MemoryLifecycleAutomationStore,
    MemoryMaintenanceCandidateSource, MemoryMaintenanceSchedule, MemoryMaintenanceScheduleId,
    MemoryMaintenanceScheduler, MemoryMaintenanceStore, MemoryReviewEngine, MemoryReviewStore,
    MemoryScanStore, MemorySourceGovernanceEngine, MemorySourceGovernanceStore,
    MemorySourceLifecycleEngine, MemorySourceLifecycleStore, MemorySourceLineageEngine,
    MemorySourceLineageStore, MemoryStore,
};
use astra_storage_sqlite::{
    SqliteMemoryMaintenanceCandidateSource, SqliteSessionStore, SqliteStoreOptions,
};
use axum::{extract::State, routing::get, Json, Router};
use serde_status::HealthResponse;
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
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
    let runtime = AstraRuntime::new(config.clone())?;
    runtime.start()?;
    if let Err(error) = start_memory_maintenance(&runtime, &config.memory_maintenance).await {
        let _ = runtime.shutdown_and_wait(shutdown_timeout).await;
        return Err(error);
    }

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

    let server_result = tokio::select! {
        result = &mut server => result,
        _ = shutdown_started_rx => {
            match tokio::time::timeout(shutdown_timeout, &mut server).await {
                Ok(result) => result,
                Err(_) => {
                    warn!(?shutdown_timeout, "graceful shutdown timed out; stopping API server");
                    Ok(())
                }
            }
        }
    };

    runtime.shutdown_and_wait(shutdown_timeout).await?;
    server_result?;
    Ok(())
}

async fn start_memory_maintenance(
    runtime: &AstraRuntime,
    config: &astra_core::MemoryMaintenanceConfig,
) -> Result<()> {
    if !config.enabled {
        info!("native memory maintenance is disabled");
        return Ok(());
    }

    let database_path = Path::new(&config.database_path);
    let store = Arc::new(
        SqliteSessionStore::open(SqliteStoreOptions::new(database_path))
            .await
            .with_context(|| {
                format!(
                    "failed to open memory maintenance database '{}'",
                    database_path.display()
                )
            })?,
    );
    let schedule = MemoryMaintenanceSchedule {
        id: MemoryMaintenanceScheduleId::new(config.schedule_id.clone())?,
        enabled: true,
        interval_ms: i64::try_from(config.interval_ms)
            .context("memory maintenance interval exceeds the supported range")?,
        batch_size: config.batch_size,
        max_candidates_per_memory: config.max_candidates_per_memory,
        max_sources_per_plan: config.max_sources_per_plan,
        lease_ttl_ms: i64::try_from(config.lease_ttl_ms)
            .context("memory maintenance lease TTL exceeds the supported range")?,
        max_attempts: config.max_attempts,
        // Initial schedules are due immediately; an existing schedule keeps its
        // persisted next_run_at_ms when this idempotent create call is repeated.
        next_run_at_ms: 0,
        created_at_ms: 0,
        version: 1,
    };
    let schedule = MemoryMaintenanceStore::create_schedule(store.as_ref(), schedule)
        .await
        .context("failed to create or load native memory maintenance schedule")?;

    let maintenance_store: Arc<dyn MemoryMaintenanceStore> = store.clone();
    let scan_store: Arc<dyn MemoryScanStore> = store.clone();
    let review_store: Arc<dyn MemoryReviewStore> = store.clone();
    let candidate_source: Arc<dyn MemoryMaintenanceCandidateSource> =
        Arc::new(SqliteMemoryMaintenanceCandidateSource::new(store.clone()));
    let workflow = MemoryConsolidationWorkflow::new(MemoryReviewEngine::new(review_store));
    let mut scheduler = MemoryMaintenanceScheduler::new(
        maintenance_store.clone(),
        scan_store,
        candidate_source,
        workflow,
    );

    if config.lifecycle_automation_enabled {
        let automation_store: Arc<dyn MemoryLifecycleAutomationStore> = store.clone();
        let governance_store: Arc<dyn MemorySourceGovernanceStore> = store.clone();
        let lineage_store: Arc<dyn MemorySourceLineageStore> = store.clone();
        let lifecycle_store: Arc<dyn MemorySourceLifecycleStore> = store.clone();
        let memory_store: Arc<dyn MemoryStore> = store.clone();
        let governance = MemorySourceGovernanceEngine::new(governance_store);
        let lifecycle = MemorySourceLifecycleEngine::new(
            lifecycle_store,
            governance.clone(),
            MemorySourceLineageEngine::new(lineage_store),
            MemoryEngine::new(memory_store),
        );
        let lifecycle_scheduler = MemoryLifecycleAutomationScheduler::new(
            maintenance_store,
            automation_store,
            governance,
            lifecycle,
            i64::try_from(config.lifecycle_reminder_interval_ms)
                .context("lifecycle reminder interval exceeds the supported range")?,
            config.lifecycle_max_sources_per_run,
        )?;
        scheduler = scheduler.with_lifecycle_automation(lifecycle_scheduler);
    }
    let scheduler = Arc::new(scheduler);

    let schedule_id = schedule.id;
    let owner_id = format!("{}-{}", config.worker_id, std::process::id());
    let poll_interval = Duration::from_millis(config.poll_interval_ms);
    let shutdown = runtime.shutdown_receiver();
    runtime.spawn_managed_task("memory-maintenance", async move {
        let result = scheduler
            .run_until_shutdown(schedule_id, owner_id, poll_interval, shutdown)
            .await;
        store.close().await;
        result
    })?;

    info!(
        schedule_id = config.schedule_id.as_str(),
        database_path = %database_path.display(),
        lifecycle_automation = config.lifecycle_automation_enabled,
        "native memory maintenance scheduler started"
    );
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
    async fn disabled_memory_maintenance_does_not_open_a_database_or_spawn_a_worker() {
        let runtime = AstraRuntime::new(AstraConfig::default()).unwrap();
        runtime.start().unwrap();
        start_memory_maintenance(&runtime, &astra_core::MemoryMaintenanceConfig::default())
            .await
            .unwrap();
        runtime
            .shutdown_and_wait(Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(runtime.state(), astra_core::RuntimeState::Stopped);
    }

    #[tokio::test]
    async fn enabled_memory_maintenance_persists_schedule_and_stops_with_runtime() {
        use astra_core::{MemoryMaintenanceScheduleId, MemoryMaintenanceStore};

        let directory = tempfile::tempdir().unwrap();
        let database_path = directory.path().join("runtime-maintenance.sqlite");
        let schedule_id = "api-runtime-maintenance";
        let maintenance = astra_core::MemoryMaintenanceConfig {
            enabled: true,
            database_path: database_path.to_string_lossy().into_owned(),
            schedule_id: schedule_id.into(),
            worker_id: "api-test-worker".into(),
            poll_interval_ms: 100,
            lifecycle_automation_enabled: true,
            ..Default::default()
        };

        let runtime = AstraRuntime::new(AstraConfig::default()).unwrap();
        runtime.start().unwrap();
        start_memory_maintenance(&runtime, &maintenance)
            .await
            .unwrap();

        // The scheduler's first interval tick is immediate. Give it an
        // opportunity to claim and complete the empty-database scan.
        tokio::time::sleep(Duration::from_millis(50)).await;
        runtime
            .shutdown_and_wait(Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(runtime.state(), astra_core::RuntimeState::Stopped);

        let store = SqliteSessionStore::open(SqliteStoreOptions::new(&database_path))
            .await
            .unwrap();
        let schedule = MemoryMaintenanceStore::get_schedule(
            &store,
            MemoryMaintenanceScheduleId::new(schedule_id).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(schedule.enabled);
        assert_eq!(schedule.interval_ms, 86_400_000);
        let automation_checkpoints: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM memory_lifecycle_automation_checkpoints
             WHERE run_id IN (SELECT run_id FROM memory_maintenance_runs WHERE schedule_id = ?1)
               AND completed = 1",
        )
        .bind(schedule_id)
        .fetch_one(&store.pool)
        .await
        .unwrap();
        assert_eq!(automation_checkpoints, 1);
        store.close().await;
    }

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
