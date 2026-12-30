//! Provider-neutral hybrid memory retrieval with reciprocal-rank fusion.
//!
//! Lexical relevance scores and cosine similarities use different scales.
//! This module fuses their ranked lists instead of adding incomparable scores.

use crate::{
    EmbeddingModel, EmbeddingVector, MemoryRecord, MemorySearchQuery, MemorySearchResult,
    MemorySearchScope, MemoryStatus, MemoryStore, MemoryVectorSearchQuery,
    MemoryVectorSearchResult, MemoryVectorStore, MAX_MEMORY_SEARCH_RESULTS,
};
use anyhow::{bail, Result};
use std::{collections::BTreeMap, sync::Arc};

/// Constant used by reciprocal-rank fusion.
pub const DEFAULT_RRF_RANK_CONSTANT: u32 = 60;

/// Each branch returns at most this many candidates before fusion.
pub const MAX_HYBRID_CANDIDATES_PER_BRANCH: u32 = MAX_MEMORY_SEARCH_RESULTS;

/// A hybrid query reuses one lexical query for scope and structured filters.
/// When model/vector are supplied, semantic candidates are fused with lexical
/// candidates using weighted reciprocal-rank fusion.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryHybridSearchQuery {
    pub lexical: MemorySearchQuery,
    pub semantic_model: Option<EmbeddingModel>,
    pub semantic_query_vector: Option<EmbeddingVector>,
    pub lexical_weight: u8,
    pub semantic_weight: u8,
    /// Allows lexical-only retrieval only when semantic retrieval was requested
    /// but no vector store is configured. Storage errors are never swallowed.
    pub allow_lexical_fallback: bool,
}

impl MemoryHybridSearchQuery {
    pub fn new(lexical: MemorySearchQuery) -> Self {
        Self {
            lexical,
            semantic_model: None,
            semantic_query_vector: None,
            lexical_weight: 1,
            semantic_weight: 1,
            allow_lexical_fallback: false,
        }
    }

    pub fn normalized(mut self) -> Result<Self> {
        self.lexical = self.lexical.normalized()?;
        if !(1..=10).contains(&self.lexical_weight) {
            bail!("memory_hybrid.lexical_weight must be between 1 and 10");
        }
        if !(1..=10).contains(&self.semantic_weight) {
            bail!("memory_hybrid.semantic_weight must be between 1 and 10");
        }
        match (&self.semantic_model, &self.semantic_query_vector) {
            (Some(model), Some(vector)) => {
                model.validate()?;
                vector.validate_for(model)?;
            }
            (None, None) => {}
            _ => bail!("memory_hybrid semantic model and query vector must be provided together"),
        }
        Ok(self)
    }
}

/// One merged memory result with inspectable per-branch ranks and scores.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryHybridSearchResult {
    pub memory: MemoryRecord,
    pub fused_score: f64,
    pub lexical_rank: Option<u32>,
    pub semantic_rank: Option<u32>,
    pub lexical_score: Option<u32>,
    pub semantic_similarity: Option<f32>,
}

impl MemoryHybridSearchResult {
    pub fn validate(&self) -> Result<()> {
        self.memory.validate()?;
        if !self.fused_score.is_finite() || self.fused_score < 0.0 {
            bail!("memory_hybrid.fused_score must be finite and non-negative");
        }
        if self.lexical_rank == Some(0) || self.semantic_rank == Some(0) {
            bail!("memory_hybrid branch ranks are one-based");
        }
        if self
            .semantic_similarity
            .is_some_and(|score| !score.is_finite() || !(-1.0..=1.0).contains(&score))
        {
            bail!("memory_hybrid.semantic_similarity must be finite and between -1 and 1");
        }
        Ok(())
    }
}

/// Combines the lexical MemoryStore and optional semantic MemoryVectorStore.
///
/// Vector generation remains the caller's responsibility: this engine accepts
/// a query vector, so no concrete embedding provider is selected here.
#[derive(Clone)]
pub struct MemoryRetrievalEngine {
    memory_store: Arc<dyn MemoryStore>,
    vector_store: Option<Arc<dyn MemoryVectorStore>>,
}

impl MemoryRetrievalEngine {
    pub fn new(
        memory_store: Arc<dyn MemoryStore>,
        vector_store: Option<Arc<dyn MemoryVectorStore>>,
    ) -> Self {
        Self {
            memory_store,
            vector_store,
        }
    }

    pub async fn search(
        &self,
        query: MemoryHybridSearchQuery,
    ) -> Result<Vec<MemoryHybridSearchResult>> {
        let query = query.normalized()?;
        let final_limit = query.lexical.limit;
        let mut lexical_query = query.lexical.clone();
        lexical_query.limit = MAX_HYBRID_CANDIDATES_PER_BRANCH;

        let semantic_request = match (
            query.semantic_model.as_ref(),
            query.semantic_query_vector.as_ref(),
        ) {
            (Some(model), Some(query_vector)) => {
                let Some(vector_store) = &self.vector_store else {
                    if query.allow_lexical_fallback {
                        return fuse_results(
                            self.memory_store.search_memories(lexical_query).await?,
                            Vec::new(),
                            &query,
                            final_limit,
                        );
                    }
                    bail!("semantic retrieval was requested but no vector store is configured");
                };

                Some((
                    vector_store.clone(),
                    MemoryVectorSearchQuery {
                        scope: lexical_query.scope.clone(),
                        model: model.clone(),
                        query_vector: query_vector.clone(),
                        as_of_ms: lexical_query.as_of_ms,
                        min_importance: lexical_query.min_importance,
                        limit: MAX_HYBRID_CANDIDATES_PER_BRANCH,
                    },
                ))
            }
            (None, None) => None,
            _ => unreachable!("normalized query validates semantic model/vector pairing"),
        };

        let (lexical_results, semantic_results) = match semantic_request {
            Some((vector_store, semantic_query)) => {
                let (lexical, semantic) = tokio::join!(
                    self.memory_store.search_memories(lexical_query),
                    vector_store.search_memory_embeddings(semantic_query)
                );
                (lexical?, Some(semantic?))
            }
            None => (
                self.memory_store.search_memories(lexical_query).await?,
                None,
            ),
        };

        fuse_results(
            lexical_results,
            semantic_results.unwrap_or_default(),
            &query,
            final_limit,
        )
    }
}

#[derive(Debug, Clone)]
struct RankedMemory {
    memory: MemoryRecord,
    lexical_rank: Option<u32>,
    semantic_rank: Option<u32>,
    lexical_score: Option<u32>,
    semantic_similarity: Option<f32>,
}

impl RankedMemory {
    fn new(memory: MemoryRecord) -> Self {
        Self {
            memory,
            lexical_rank: None,
            semantic_rank: None,
            lexical_score: None,
            semantic_similarity: None,
        }
    }
}

fn fuse_results(
    lexical_results: Vec<MemorySearchResult>,
    semantic_results: Vec<MemoryVectorSearchResult>,
    query: &MemoryHybridSearchQuery,
    final_limit: u32,
) -> Result<Vec<MemoryHybridSearchResult>> {
    let mut candidates = BTreeMap::<crate::MemoryId, RankedMemory>::new();

    let mut lexical_rank = 0_u32;
    for result in lexical_results {
        if !record_matches_filters(&result.memory, &query.lexical) {
            continue;
        }
        lexical_rank = lexical_rank
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("hybrid lexical candidate rank overflow"))?;
        merge_candidate(
            &mut candidates,
            result.memory,
            BranchRank::Lexical {
                rank: lexical_rank,
                score: result.score,
            },
        )?;
    }

    let mut semantic_rank = 0_u32;
    for result in semantic_results {
        if !record_matches_filters(&result.memory, &query.lexical) {
            continue;
        }
        semantic_rank = semantic_rank
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("hybrid semantic candidate rank overflow"))?;
        merge_candidate(
            &mut candidates,
            result.memory,
            BranchRank::Semantic {
                rank: semantic_rank,
                similarity: result.similarity,
            },
        )?;
    }

    let mut results = candidates
        .into_values()
        .map(|candidate| {
            let lexical_component = candidate
                .lexical_rank
                .map(|rank| {
                    f64::from(query.lexical_weight)
                        / f64::from(DEFAULT_RRF_RANK_CONSTANT.saturating_add(rank))
                })
                .unwrap_or(0.0);
            let semantic_component = candidate
                .semantic_rank
                .map(|rank| {
                    f64::from(query.semantic_weight)
                        / f64::from(DEFAULT_RRF_RANK_CONSTANT.saturating_add(rank))
                })
                .unwrap_or(0.0);
            MemoryHybridSearchResult {
                memory: candidate.memory,
                fused_score: lexical_component + semantic_component,
                lexical_rank: candidate.lexical_rank,
                semantic_rank: candidate.semantic_rank,
                lexical_score: candidate.lexical_score,
                semantic_similarity: candidate.semantic_similarity,
            }
        })
        .collect::<Vec<_>>();

    results.sort_by(|left, right| {
        right
            .fused_score
            .total_cmp(&left.fused_score)
            .then_with(|| {
                right
                    .semantic_similarity
                    .unwrap_or(-2.0)
                    .total_cmp(&left.semantic_similarity.unwrap_or(-2.0))
            })
            .then_with(|| {
                right
                    .lexical_score
                    .unwrap_or(0)
                    .cmp(&left.lexical_score.unwrap_or(0))
            })
            .then_with(|| right.memory.importance.cmp(&left.memory.importance))
            .then_with(|| right.memory.updated_at_ms.cmp(&left.memory.updated_at_ms))
            .then_with(|| left.memory.id.cmp(&right.memory.id))
    });
    results.truncate(final_limit as usize);
    for result in &results {
        result.validate()?;
    }
    Ok(results)
}

enum BranchRank {
    Lexical { rank: u32, score: u32 },
    Semantic { rank: u32, similarity: f32 },
}

fn merge_candidate(
    candidates: &mut BTreeMap<crate::MemoryId, RankedMemory>,
    memory: MemoryRecord,
    source: BranchRank,
) -> Result<()> {
    use std::collections::btree_map::Entry;

    let candidate = match candidates.entry(memory.id.clone()) {
        Entry::Vacant(entry) => entry.insert(RankedMemory::new(memory.clone())),
        Entry::Occupied(mut entry) => {
            if memory.version > entry.get().memory.version {
                *entry.get_mut() = RankedMemory::new(memory.clone());
            } else if memory.version < entry.get().memory.version {
                return Ok(());
            } else if memory != entry.get().memory {
                bail!(
                    "memory '{}' returned inconsistent content for the same version across retrieval branches",
                    memory.id
                );
            }
            entry.into_mut()
        }
    };

    match source {
        BranchRank::Lexical { rank, score } => {
            candidate.lexical_rank = Some(rank);
            candidate.lexical_score = Some(score);
        }
        BranchRank::Semantic { rank, similarity } => {
            candidate.semantic_rank = Some(rank);
            candidate.semantic_similarity = Some(similarity);
        }
    }
    Ok(())
}

fn record_matches_filters(memory: &MemoryRecord, query: &MemorySearchQuery) -> bool {
    memory.status == MemoryStatus::Active
        && memory
            .expires_at_ms
            .map_or(true, |expires_at_ms| expires_at_ms > query.as_of_ms)
        && is_visible_in_scope(&query.scope, &memory.namespace)
        && query
            .min_importance
            .map_or(true, |minimum| memory.importance >= minimum)
        && (query.kinds.is_empty() || query.kinds.contains(&memory.kind))
        && (query.tags.is_empty()
            || query
                .tags
                .iter()
                .any(|tag| memory.tags.iter().any(|saved| saved == tag)))
}

fn is_visible_in_scope(scope: &MemorySearchScope, namespace: &crate::MemoryNamespace) -> bool {
    match (scope, namespace) {
        (MemorySearchScope::Shared, crate::MemoryNamespace::Shared) => true,
        (
            MemorySearchScope::Agent { agent_id, .. },
            crate::MemoryNamespace::Agent {
                agent_id: memory_agent,
            },
        ) => agent_id == memory_agent,
        (
            MemorySearchScope::Agent {
                include_shared: true,
                ..
            },
            crate::MemoryNamespace::Shared,
        ) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ArchiveMemoryRequest, MemoryId, MemoryKind, MemoryNamespace, MemoryOrigin,
        MemoryProvenance, NewMemory, UpdateMemoryRequest,
    };
    use anyhow::{bail, Result};
    use async_trait::async_trait;
    use std::sync::Arc;

    #[derive(Default)]
    struct MockMemoryStore {
        results: Vec<MemorySearchResult>,
    }

    #[async_trait]
    impl MemoryStore for MockMemoryStore {
        async fn create_memory(&self, _memory: NewMemory) -> Result<MemoryRecord> {
            bail!("not used by test mock")
        }

        async fn get_memory(&self, _id: MemoryId) -> Result<Option<MemoryRecord>> {
            bail!("not used by test mock")
        }

        async fn update_memory(&self, _request: UpdateMemoryRequest) -> Result<MemoryRecord> {
            bail!("not used by test mock")
        }

        async fn archive_memory(&self, _request: ArchiveMemoryRequest) -> Result<MemoryRecord> {
            bail!("not used by test mock")
        }

        async fn search_memories(
            &self,
            _query: MemorySearchQuery,
        ) -> Result<Vec<MemorySearchResult>> {
            Ok(self.results.clone())
        }
    }

    struct MockVectorStore {
        results: Vec<MemoryVectorSearchResult>,
    }

    #[async_trait]
    impl MemoryVectorStore for MockVectorStore {
        async fn upsert_memory_embedding(
            &self,
            _embedding: crate::MemoryEmbedding,
        ) -> Result<crate::MemoryEmbedding> {
            bail!("not used by test mock")
        }

        async fn get_memory_embedding(
            &self,
            _memory_id: MemoryId,
            _model: EmbeddingModel,
        ) -> Result<Option<crate::MemoryEmbedding>> {
            bail!("not used by test mock")
        }

        async fn search_memory_embeddings(
            &self,
            _query: MemoryVectorSearchQuery,
        ) -> Result<Vec<MemoryVectorSearchResult>> {
            Ok(self.results.clone())
        }
    }

    fn memory(
        id: &str,
        version: u64,
        updated_at_ms: i64,
        kind: MemoryKind,
        tags: &[&str],
    ) -> MemoryRecord {
        let mut record = NewMemory {
            id: MemoryId::new(id).unwrap(),
            namespace: MemoryNamespace::Shared,
            kind,
            title: Some(format!("Memory {id}")),
            content: format!("Astra memory {id}"),
            tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
            provenance: MemoryProvenance {
                origin: MemoryOrigin::UserProvided,
                reference: Some(format!("test:{id}")),
            },
            confidence: 90,
            importance: 4,
            created_at_ms: 1_000,
            expires_at_ms: None,
        }
        .into_record()
        .unwrap();
        record.version = version;
        record.updated_at_ms = updated_at_ms;
        record
    }

    fn lexical_query() -> MemorySearchQuery {
        MemorySearchQuery {
            scope: MemorySearchScope::Shared,
            text: Some("alpha".into()),
            kinds: Vec::new(),
            tags: Vec::new(),
            min_importance: None,
            as_of_ms: 5_000,
            limit: 10,
        }
    }

    fn semantic_query_parts() -> (EmbeddingModel, EmbeddingVector) {
        (
            EmbeddingModel {
                provider_id: "local-test".into(),
                model_id: "tiny-v1".into(),
                space_id: "local-test/tiny-v1".into(),
                dimensions: 3,
            },
            EmbeddingVector::new(vec![1.0, 0.0, 0.0]).unwrap(),
        )
    }

    #[tokio::test]
    async fn reciprocal_rank_fusion_combines_lexical_and_semantic_lists() {
        let a = memory("memory-a", 1, 1_000, MemoryKind::Fact, &["alpha"]);
        let b = memory("memory-b", 1, 1_000, MemoryKind::Fact, &["alpha"]);
        let c = memory("memory-c", 1, 1_000, MemoryKind::Fact, &["semantic"]);
        let lexical_store = Arc::new(MockMemoryStore {
            results: vec![
                MemorySearchResult {
                    memory: a.clone(),
                    score: 300,
                },
                MemorySearchResult {
                    memory: b.clone(),
                    score: 200,
                },
            ],
        });
        let vector_store = Arc::new(MockVectorStore {
            results: vec![
                MemoryVectorSearchResult {
                    memory: b.clone(),
                    similarity: 0.98,
                },
                MemoryVectorSearchResult {
                    memory: c.clone(),
                    similarity: 0.82,
                },
            ],
        });
        let engine = MemoryRetrievalEngine::new(lexical_store, Some(vector_store));
        let (model, vector) = semantic_query_parts();
        let mut query = MemoryHybridSearchQuery::new(lexical_query());
        query.semantic_model = Some(model);
        query.semantic_query_vector = Some(vector);

        let results = engine.search(query).await.unwrap();
        assert_eq!(
            results
                .iter()
                .map(|result| result.memory.id.as_str())
                .collect::<Vec<_>>(),
            vec!["memory-b", "memory-a", "memory-c"]
        );
        assert_eq!(results[0].lexical_rank, Some(2));
        assert_eq!(results[0].semantic_rank, Some(1));
        assert_eq!(results[1].lexical_rank, Some(1));
        assert_eq!(results[1].semantic_rank, None);
        assert!(results[0].fused_score > results[1].fused_score);
    }

    #[tokio::test]
    async fn explicit_lexical_fallback_only_applies_when_vector_store_is_missing() {
        let record = memory("memory-a", 1, 1_000, MemoryKind::Fact, &["alpha"]);
        let lexical_store = Arc::new(MockMemoryStore {
            results: vec![MemorySearchResult {
                memory: record,
                score: 100,
            }],
        });
        let engine = MemoryRetrievalEngine::new(lexical_store, None);
        let (model, vector) = semantic_query_parts();

        let mut query = MemoryHybridSearchQuery::new(lexical_query());
        query.semantic_model = Some(model.clone());
        query.semantic_query_vector = Some(vector.clone());
        assert!(engine.search(query.clone()).await.is_err());

        query.allow_lexical_fallback = true;
        let results = engine.search(query).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].lexical_rank, Some(1));
        assert_eq!(results[0].semantic_rank, None);
    }

    #[tokio::test]
    async fn semantic_candidates_still_obey_namespace_kind_and_tag_filters() {
        let allowed = memory("allowed", 1, 1_000, MemoryKind::Fact, &["allowed"]);
        let other_tag = memory("other-tag", 1, 1_000, MemoryKind::Fact, &["blocked"]);
        let other_kind = memory("other-kind", 1, 1_000, MemoryKind::Preference, &["allowed"]);
        let lexical_store = Arc::new(MockMemoryStore::default());
        let vector_store = Arc::new(MockVectorStore {
            results: vec![
                MemoryVectorSearchResult {
                    memory: allowed.clone(),
                    similarity: 0.99,
                },
                MemoryVectorSearchResult {
                    memory: other_tag,
                    similarity: 0.95,
                },
                MemoryVectorSearchResult {
                    memory: other_kind,
                    similarity: 0.91,
                },
            ],
        });
        let engine = MemoryRetrievalEngine::new(lexical_store, Some(vector_store));
        let (model, vector) = semantic_query_parts();
        let mut query = MemoryHybridSearchQuery::new(MemorySearchQuery {
            scope: MemorySearchScope::Shared,
            text: None,
            kinds: vec![MemoryKind::Fact],
            tags: vec!["allowed".into()],
            min_importance: None,
            as_of_ms: 5_000,
            limit: 10,
        });
        query.semantic_model = Some(model);
        query.semantic_query_vector = Some(vector);

        let results = engine.search(query).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].memory.id.as_str(), "allowed");
    }

    #[tokio::test]
    async fn filtered_semantic_candidates_do_not_consume_rrf_ranks() {
        let allowed = memory("allowed", 1, 1_000, MemoryKind::Fact, &["allowed"]);
        let filtered = memory("filtered", 1, 1_000, MemoryKind::Preference, &["blocked"]);
        let lexical_store = Arc::new(MockMemoryStore::default());
        let vector_store = Arc::new(MockVectorStore {
            results: vec![
                MemoryVectorSearchResult {
                    memory: filtered,
                    similarity: 0.99,
                },
                MemoryVectorSearchResult {
                    memory: allowed.clone(),
                    similarity: 0.95,
                },
            ],
        });
        let engine = MemoryRetrievalEngine::new(lexical_store, Some(vector_store));
        let (model, vector) = semantic_query_parts();
        let mut query = MemoryHybridSearchQuery::new(MemorySearchQuery {
            scope: MemorySearchScope::Shared,
            text: None,
            kinds: vec![MemoryKind::Fact],
            tags: vec!["allowed".into()],
            min_importance: None,
            as_of_ms: 5_000,
            limit: 10,
        });
        query.semantic_model = Some(model);
        query.semantic_query_vector = Some(vector);

        let results = engine.search(query).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].memory.id.as_str(), "allowed");
        assert_eq!(results[0].semantic_rank, Some(1));
    }

    #[tokio::test]
    async fn newer_memory_version_wins_without_fusing_a_stale_branch_rank() {
        let old = memory("memory-a", 1, 1_000, MemoryKind::Fact, &["alpha"]);
        let mut updated = old.clone();
        updated.version = 2;
        updated.updated_at_ms = 2_000;
        updated.content = "Updated memory content".into();
        let lexical_store = Arc::new(MockMemoryStore {
            results: vec![MemorySearchResult {
                memory: old,
                score: 500,
            }],
        });
        let vector_store = Arc::new(MockVectorStore {
            results: vec![MemoryVectorSearchResult {
                memory: updated.clone(),
                similarity: 0.9,
            }],
        });
        let engine = MemoryRetrievalEngine::new(lexical_store, Some(vector_store));
        let (model, vector) = semantic_query_parts();
        let mut query = MemoryHybridSearchQuery::new(lexical_query());
        query.semantic_model = Some(model);
        query.semantic_query_vector = Some(vector);

        let results = engine.search(query).await.unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].memory.version, 2);
        assert_eq!(results[0].lexical_rank, None);
        assert_eq!(results[0].semantic_rank, Some(1));
    }

    #[tokio::test]
    async fn rejects_unpaired_semantic_model_and_vector() {
        let (model, _) = semantic_query_parts();
        let mut query = MemoryHybridSearchQuery::new(lexical_query());
        query.semantic_model = Some(model);
        assert!(query.normalized().is_err());
    }

    #[tokio::test]
    async fn lexical_only_search_works_without_a_vector_store() {
        let record = memory("memory-a", 1, 1_000, MemoryKind::Fact, &["alpha"]);
        let lexical_store = Arc::new(MockMemoryStore {
            results: vec![MemorySearchResult {
                memory: record,
                score: 150,
            }],
        });
        let engine = MemoryRetrievalEngine::new(lexical_store, None);
        let results = engine
            .search(MemoryHybridSearchQuery::new(lexical_query()))
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].semantic_rank, None);
        assert_eq!(results[0].lexical_rank, Some(1));
    }
}
