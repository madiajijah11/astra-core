//! SQLite-backed candidate retrieval for native memory maintenance.

use crate::SqliteSessionStore;
use anyhow::{bail, Context, Result};
use astra_core::{
    memory_content_sha256, memory_query_terms, MemoryDeduplicationEngine,
    MemoryDeduplicationRequest, MemoryId, MemoryMaintenanceCandidateSource, MemoryNamespace,
    MemoryRecord, MemorySearchQuery, MemorySearchScope, MemoryStore, NewMemory,
};
use async_trait::async_trait;
use std::sync::Arc;

/// Uses the native SQLite memory store to build bounded lexical candidates.
/// A canonical source ID is selected per duplicate group so one group creates
/// at most one pending proposal during a scan.
#[derive(Clone)]
pub struct SqliteMemoryMaintenanceCandidateSource {
    store: Arc<SqliteSessionStore>,
}

impl SqliteMemoryMaintenanceCandidateSource {
    pub fn new(store: Arc<SqliteSessionStore>) -> Self {
        Self { store }
    }
}

#[async_trait]
impl MemoryMaintenanceCandidateSource for SqliteMemoryMaintenanceCandidateSource {
    async fn build_request(
        &self,
        memory: MemoryRecord,
        as_of_ms: i64,
        max_candidates: u32,
    ) -> Result<Option<MemoryDeduplicationRequest>> {
        memory.validate()?;
        if memory.status != astra_core::MemoryStatus::Active
            || memory
                .expires_at_ms
                .is_some_and(|expires| expires <= as_of_ms)
        {
            bail!("maintenance candidate source requires an active, unexpired memory");
        }
        if as_of_ms < memory.created_at_ms || max_candidates == 0 {
            bail!("maintenance candidate source bounds are invalid");
        }

        let content_digest = memory_content_sha256(&memory.content);
        let proposal_material = format!(
            "{}:{}:{}",
            memory.id.as_str(),
            memory.version,
            content_digest
        );
        let proposed_id = MemoryId::new(format!(
            "maintenance-{}",
            memory_content_sha256(&proposal_material)
        ))?;

        // A previously approved proposal is already an active memory. A pending
        // one is already waiting for a reviewer; do not submit it again.
        if MemoryStore::get_memory(self.store.as_ref(), proposed_id.clone())
            .await?
            .is_some()
        {
            return Ok(None);
        }
        let pending_review_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM memory_review_candidates
                WHERE memory_id = ?1 AND status = 'pending'
            )",
        )
        .bind(proposed_id.as_str())
        .fetch_one(&self.store.pool)
        .await
        .context("failed to check pending consolidation proposal")?;
        if pending_review_exists {
            return Ok(None);
        }

        let scope = match &memory.namespace {
            MemoryNamespace::Shared => MemorySearchScope::Shared,
            MemoryNamespace::Agent { agent_id } => MemorySearchScope::Agent {
                agent_id: agent_id.clone(),
                include_shared: false,
            },
        };
        let terms = memory_query_terms(&memory.content);
        let search_text = terms.into_iter().take(4).collect::<Vec<_>>().join(" ");
        let tags = if search_text.is_empty() {
            memory.tags.iter().take(5).cloned().collect()
        } else {
            Vec::new()
        };
        let results = MemoryStore::search_memories(
            self.store.as_ref(),
            MemorySearchQuery {
                scope,
                text: if search_text.is_empty() {
                    None
                } else {
                    Some(search_text)
                },
                kinds: vec![memory.kind],
                tags,
                min_importance: None,
                as_of_ms,
                limit: max_candidates,
            },
        )
        .await?;
        let candidates = results
            .into_iter()
            .map(|result| result.memory)
            .collect::<Vec<_>>();
        if !candidates.iter().any(|candidate| candidate.id == memory.id) {
            return Ok(None);
        }

        let proposed_memory = NewMemory {
            id: proposed_id,
            namespace: memory.namespace.clone(),
            kind: memory.kind,
            title: memory.title.clone(),
            content: memory.content.clone(),
            tags: memory.tags.clone(),
            provenance: memory.provenance.clone(),
            confidence: memory.confidence,
            importance: memory.importance,
            created_at_ms: memory.created_at_ms,
            expires_at_ms: memory.expires_at_ms,
        };
        let request = MemoryDeduplicationRequest {
            proposed_memory,
            candidates,
            semantic_matches: Vec::new(),
            as_of_ms,
            policy: Default::default(),
        };

        // The lowest MemoryId represents a duplicate group. This prevents
        // scanning each member of the same group from generating mirror proposals.
        let report = MemoryDeduplicationEngine::analyze(request.clone())?;
        if report
            .matches
            .iter()
            .any(|matched| matched.memory.id < memory.id)
        {
            return Ok(None);
        }

        Ok(Some(request))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use astra_core::{
        MemoryConsolidationWorkflow, MemoryKind, MemoryMaintenanceClock, MemoryMaintenanceSchedule,
        MemoryMaintenanceScheduleId, MemoryMaintenanceScheduler, MemoryMaintenanceStore,
        MemoryOrigin, MemoryProvenance, MemoryReviewEngine, MemoryReviewListQuery,
        MemoryReviewStatus, MemoryReviewStore, MemoryScanStore, SystemMemoryMaintenanceClock,
    };
    use tempfile::TempDir;

    async fn open_store(directory: &TempDir) -> Arc<SqliteSessionStore> {
        Arc::new(
            SqliteSessionStore::open(crate::SqliteStoreOptions::new(
                directory.path().join("maintenance-candidates.sqlite"),
            ))
            .await
            .unwrap(),
        )
    }

    fn memory(id: &str) -> NewMemory {
        NewMemory {
            id: MemoryId::new(id).unwrap(),
            namespace: MemoryNamespace::Shared,
            kind: MemoryKind::Fact,
            title: Some("Astra memory maintenance".into()),
            content:
                "Astra stores durable user preferences and conversation facts for later retrieval."
                    .into(),
            tags: vec!["astra".into(), "memory".into(), "preference".into()],
            provenance: MemoryProvenance {
                origin: MemoryOrigin::Imported,
                reference: Some(format!("fixture:{id}")),
            },
            confidence: 90,
            importance: 4,
            created_at_ms: 1_000,
            expires_at_ms: None,
        }
    }

    #[tokio::test]
    async fn creates_one_canonical_proposal_for_a_duplicate_group() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let first = MemoryStore::create_memory(store.as_ref(), memory("memory-a"))
            .await
            .unwrap();
        let second = MemoryStore::create_memory(store.as_ref(), memory("memory-b"))
            .await
            .unwrap();
        let source = SqliteMemoryMaintenanceCandidateSource::new(store.clone());

        let first_request = source
            .build_request(first.clone(), 2_000, 20)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first_request.candidates.len(), 2);
        assert_ne!(first_request.proposed_memory.id, first.id);

        let second_request = source.build_request(second, 2_000, 20).await.unwrap();
        assert!(second_request.is_none());
        store.close().await;
    }

    #[tokio::test]
    async fn native_scheduler_persists_one_review_for_a_real_sqlite_duplicate_group() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let first = MemoryStore::create_memory(store.as_ref(), memory("memory-a"))
            .await
            .unwrap();
        MemoryStore::create_memory(store.as_ref(), memory("memory-b"))
            .await
            .unwrap();

        let now_ms = SystemMemoryMaintenanceClock.now_ms().unwrap();
        let schedule = MemoryMaintenanceSchedule {
            id: MemoryMaintenanceScheduleId::new("sqlite-duplicate-integration").unwrap(),
            enabled: true,
            interval_ms: 86_400_000,
            batch_size: 10,
            max_candidates_per_memory: 20,
            max_sources_per_plan: 5,
            lease_ttl_ms: 60_000,
            max_attempts: 3,
            next_run_at_ms: now_ms,
            created_at_ms: now_ms,
            version: 1,
        };
        MemoryMaintenanceStore::create_schedule(store.as_ref(), schedule.clone())
            .await
            .unwrap();

        let maintenance_store: Arc<dyn MemoryMaintenanceStore> = store.clone();
        let scan_store: Arc<dyn MemoryScanStore> = store.clone();
        let review_store: Arc<dyn MemoryReviewStore> = store.clone();
        let candidate_source: Arc<dyn MemoryMaintenanceCandidateSource> =
            Arc::new(SqliteMemoryMaintenanceCandidateSource::new(store.clone()));
        let workflow = MemoryConsolidationWorkflow::new(MemoryReviewEngine::new(review_store));
        let scheduler = MemoryMaintenanceScheduler::new(
            maintenance_store,
            scan_store,
            candidate_source,
            workflow,
        );

        let report = scheduler
            .tick(
                schedule.id.clone(),
                "sqlite-integration-worker".into(),
                now_ms,
            )
            .await
            .unwrap()
            .unwrap();

        assert_eq!(report.processed_count, 2);
        assert_eq!(report.proposals_persisted, 1);
        assert_eq!(report.skipped_without_duplicates, 1);
        assert_eq!(report.skipped_with_insufficient_sources, 0);

        let pending = MemoryReviewStore::list_memory_reviews(
            store.as_ref(),
            MemoryReviewListQuery {
                status: Some(MemoryReviewStatus::Pending),
                limit: 10,
            },
        )
        .await
        .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].status, MemoryReviewStatus::Pending);
        assert_eq!(pending[0].consolidation_sources.len(), 2);
        assert_ne!(pending[0].memory.id, first.id);

        store.close().await;
    }

    #[tokio::test]
    async fn skips_a_source_whose_proposal_is_already_active_or_pending() {
        let directory = TempDir::new().unwrap();
        let store = open_store(&directory).await;
        let record = MemoryStore::create_memory(store.as_ref(), memory("memory-existing"))
            .await
            .unwrap();
        let source = SqliteMemoryMaintenanceCandidateSource::new(store.clone());
        let first = source
            .build_request(record.clone(), 2_000, 20)
            .await
            .unwrap()
            .unwrap();

        // Simulate the replacement being active after a reviewer approved it.
        MemoryStore::create_memory(store.as_ref(), first.proposed_memory)
            .await
            .unwrap();
        assert!(source
            .build_request(record, 2_000, 20)
            .await
            .unwrap()
            .is_none());
        store.close().await;
    }
}
