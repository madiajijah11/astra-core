//! Provider-neutral embedding contracts for semantic memory retrieval.
//!
//! The core validates embedding identity, batch shape, dimensions, and vector
//! values. Concrete model APIs and credentials belong in provider adapters.

use crate::{MemoryId, MemoryRecord, MemorySearchScope, MemoryStatus, MAX_MEMORY_SEARCH_RESULTS};
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use sha2::{Digest, Sha256};
use std::{cmp::Ordering, sync::Arc};

pub const MAX_EMBEDDING_DIMENSIONS: usize = 4_096;
pub const MAX_EMBEDDING_BATCH_SIZE: usize = 128;
pub const MAX_EMBEDDING_INPUT_BYTES: usize = 32 * 1024;

/// Maximum identifier size shared by embedding provider, model, and space IDs.
const MAX_EMBEDDING_ID_BYTES: usize = 128;

/// Identifies a provider/model and the exact compatible vector space.
///
/// A space ID is an explicit compatibility boundary. Equal vector dimensions
/// do not imply that vectors from different spaces can be compared.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EmbeddingModel {
    pub provider_id: String,
    pub model_id: String,
    pub space_id: String,
    pub dimensions: usize,
}

impl EmbeddingModel {
    pub fn validate(&self) -> Result<()> {
        validate_embedding_id(&self.provider_id, "embedding.provider_id")?;
        validate_embedding_id(&self.model_id, "embedding.model_id")?;
        validate_embedding_id(&self.space_id, "embedding.space_id")?;
        if !(1..=MAX_EMBEDDING_DIMENSIONS).contains(&self.dimensions) {
            bail!("embedding.dimensions must be between 1 and {MAX_EMBEDDING_DIMENSIONS}");
        }
        Ok(())
    }
}

/// Distinguishes user-query vectors from memory/document vectors.
///
/// Some embedding APIs apply different task instructions to query and
/// document inputs. Adapters map this provider-neutral intent as appropriate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmbeddingPurpose {
    Query,
    Document,
}

/// One batch request to a concrete embedding provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddingRequest {
    pub model: EmbeddingModel,
    pub purpose: EmbeddingPurpose,
    pub inputs: Vec<String>,
}

impl EmbeddingRequest {
    pub fn validate(&self) -> Result<()> {
        self.model.validate()?;
        if self.inputs.is_empty() || self.inputs.len() > MAX_EMBEDDING_BATCH_SIZE {
            bail!("embedding.inputs must contain 1 to {MAX_EMBEDDING_BATCH_SIZE} items");
        }
        for (index, input) in self.inputs.iter().enumerate() {
            if input.trim().is_empty() {
                bail!("embedding.inputs[{index}] must not be empty");
            }
            if input.len() > MAX_EMBEDDING_INPUT_BYTES {
                bail!(
                    "embedding.inputs[{index}] must not exceed {MAX_EMBEDDING_INPUT_BYTES} bytes"
                );
            }
            if input
                .chars()
                .any(|character| character.is_control() && !matches!(character, '\n' | '\r' | '\t'))
            {
                bail!("embedding.inputs[{index}] contains disallowed control characters");
            }
        }
        Ok(())
    }
}

/// A finite, non-zero vector returned by an embedding provider.
///
/// Values remain private so callers must construct vectors through validation.
#[derive(Debug, Clone, PartialEq)]
pub struct EmbeddingVector {
    values: Vec<f32>,
}

impl EmbeddingVector {
    pub fn new(values: Vec<f32>) -> Result<Self> {
        if values.is_empty() || values.len() > MAX_EMBEDDING_DIMENSIONS {
            bail!("embedding vector dimensions must be between 1 and {MAX_EMBEDDING_DIMENSIONS}");
        }
        if values.iter().any(|value| !value.is_finite()) {
            bail!("embedding vector values must all be finite");
        }
        let magnitude_squared = values
            .iter()
            .map(|value| {
                let value = f64::from(*value);
                value * value
            })
            .sum::<f64>();
        if !magnitude_squared.is_finite() || magnitude_squared == 0.0 {
            bail!("embedding vector magnitude must be finite and non-zero");
        }
        Ok(Self { values })
    }

    pub fn dimensions(&self) -> usize {
        self.values.len()
    }

    pub fn values(&self) -> &[f32] {
        &self.values
    }

    pub fn validate_for(&self, model: &EmbeddingModel) -> Result<()> {
        if self.values.len() != model.dimensions {
            bail!(
                "embedding vector dimensions do not match model '{}': expected {}, received {}",
                model.model_id,
                model.dimensions,
                self.values.len()
            );
        }
        // Revalidate the invariant in case a value is constructed by future
        // internal deserialization or storage code.
        if self.values.iter().any(|value| !value.is_finite()) {
            bail!("embedding vector values must all be finite");
        }
        let magnitude_squared = self
            .values
            .iter()
            .map(|value| {
                let value = f64::from(*value);
                value * value
            })
            .sum::<f64>();
        if !magnitude_squared.is_finite() || magnitude_squared == 0.0 {
            bail!("embedding vector magnitude must be finite and non-zero");
        }
        Ok(())
    }
}

/// Provider response containing one vector per input, in input order.
#[derive(Debug, Clone, PartialEq)]
pub struct EmbeddingResponse {
    pub model: EmbeddingModel,
    pub vectors: Vec<EmbeddingVector>,
}

impl EmbeddingResponse {
    pub fn validate_for(&self, request: &EmbeddingRequest) -> Result<()> {
        if self.model != request.model {
            bail!("embedding provider returned a different model or vector space");
        }
        if self.vectors.len() != request.inputs.len() {
            bail!(
                "embedding provider returned {} vectors for {} inputs",
                self.vectors.len(),
                request.inputs.len()
            );
        }
        for (index, vector) in self.vectors.iter().enumerate() {
            vector
                .validate_for(&request.model)
                .with_context(|| format!("embedding response vector {index} is invalid"))?;
        }
        Ok(())
    }
}

/// Provider-neutral adapter contract. It receives no Astra storage or agent
/// framework types and is responsible only for producing vectors.
#[async_trait]
pub trait EmbeddingProvider: Send + Sync {
    fn provider_id(&self) -> &str;

    async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResponse>;
}

/// Validates calls and responses at the boundary of a selected provider.
#[derive(Clone)]
pub struct EmbeddingEngine {
    provider: Arc<dyn EmbeddingProvider>,
}

impl EmbeddingEngine {
    pub fn new(provider: Arc<dyn EmbeddingProvider>) -> Self {
        Self { provider }
    }

    pub async fn embed(&self, request: EmbeddingRequest) -> Result<EmbeddingResponse> {
        request.validate()?;
        if request.model.provider_id != self.provider.provider_id() {
            bail!(
                "embedding request provider '{}' does not match configured provider '{}'",
                request.model.provider_id,
                self.provider.provider_id()
            );
        }

        let response = self
            .provider
            .embed(request.clone())
            .await
            .context("embedding provider request failed")?;
        response.validate_for(&request)?;
        Ok(response)
    }
}

/// Cosine similarity in [-1, 1]. Vectors from different dimensions are rejected.
///
/// Callers must also ensure both vectors belong to the same EmbeddingModel
/// space; vector values alone cannot establish model compatibility.
pub fn cosine_similarity(
    model: &EmbeddingModel,
    left: &EmbeddingVector,
    right: &EmbeddingVector,
) -> Result<f32> {
    model.validate()?;
    left.validate_for(model)?;
    right.validate_for(model)?;
    if left.dimensions() != right.dimensions() {
        bail!(
            "cannot compare embedding vectors with different dimensions: {} and {}",
            left.dimensions(),
            right.dimensions()
        );
    }
    let dot = left
        .values
        .iter()
        .zip(&right.values)
        .map(|(left, right)| f64::from(*left) * f64::from(*right))
        .sum::<f64>();
    let left_magnitude = left
        .values
        .iter()
        .map(|value| f64::from(*value).powi(2))
        .sum::<f64>()
        .sqrt();
    let right_magnitude = right
        .values
        .iter()
        .map(|value| f64::from(*value).powi(2))
        .sum::<f64>()
        .sqrt();
    let similarity = dot / (left_magnitude * right_magnitude);
    if !similarity.is_finite() {
        bail!("embedding cosine similarity is not finite");
    }
    Ok(similarity.clamp(-1.0, 1.0) as f32)
}

/// Durable vector for one memory, bound to the exact model/space and source content.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryEmbedding {
    pub memory_id: MemoryId,
    pub model: EmbeddingModel,
    pub vector: EmbeddingVector,
    /// SHA-256 of the exact memory content used to produce this vector.
    pub source_content_sha256: String,
    pub indexed_at_ms: i64,
}

impl MemoryEmbedding {
    pub fn new(
        memory: &MemoryRecord,
        model: EmbeddingModel,
        vector: EmbeddingVector,
        indexed_at_ms: i64,
    ) -> Result<Self> {
        memory.validate()?;
        if memory.status != MemoryStatus::Active {
            bail!("archived memories cannot receive new embeddings");
        }
        model.validate()?;
        vector.validate_for(&model)?;
        if indexed_at_ms < 0 {
            bail!("memory_embedding.indexed_at_ms must not be negative");
        }
        let embedding = Self {
            memory_id: memory.id.clone(),
            model,
            vector,
            source_content_sha256: memory_content_sha256(&memory.content),
            indexed_at_ms,
        };
        embedding.validate()?;
        Ok(embedding)
    }

    pub fn validate(&self) -> Result<()> {
        self.model.validate()?;
        self.vector.validate_for(&self.model)?;
        validate_sha256(&self.source_content_sha256, "memory_embedding.source_content_sha256")?;
        if self.indexed_at_ms < 0 {
            bail!("memory_embedding.indexed_at_ms must not be negative");
        }
        Ok(())
    }
}

/// Explicit, bounded semantic retrieval request.
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryVectorSearchQuery {
    pub scope: MemorySearchScope,
    pub model: EmbeddingModel,
    pub query_vector: EmbeddingVector,
    pub as_of_ms: i64,
    pub min_importance: Option<u8>,
    pub limit: u32,
}

impl MemoryVectorSearchQuery {
    pub fn validate(&self) -> Result<()> {
        self.scope.validate()?;
        self.model.validate()?;
        self.query_vector.validate_for(&self.model)?;
        if self.as_of_ms < 0 {
            bail!("memory_vector_search.as_of_ms must not be negative");
        }
        if !(1..=MAX_MEMORY_SEARCH_RESULTS).contains(&self.limit) {
            bail!(
                "memory_vector_search.limit must be between 1 and {MAX_MEMORY_SEARCH_RESULTS}"
            );
        }
        if self
            .min_importance
            .is_some_and(|value| !(1..=5).contains(&value))
        {
            bail!("memory_vector_search.min_importance must be between 1 and 5");
        }
        Ok(())
    }
}

/// One semantic result. Scores are cosine similarities in [-1, 1].
#[derive(Debug, Clone, PartialEq)]
pub struct MemoryVectorSearchResult {
    pub memory: MemoryRecord,
    pub similarity: f32,
}

impl MemoryVectorSearchResult {
    pub fn validate(&self) -> Result<()> {
        self.memory.validate()?;
        if !self.similarity.is_finite() || !(-1.0..=1.0).contains(&self.similarity) {
            bail!("memory_vector_search.similarity must be finite and between -1 and 1");
        }
        Ok(())
    }
}

/// Durable vector persistence and semantic search port.
///
/// Implementations must exclude archived, expired, out-of-scope, and
/// content-stale vectors. A vector is stale when its source digest no longer
/// matches the current memory content.
#[async_trait]
pub trait MemoryVectorStore: Send + Sync {
    async fn upsert_memory_embedding(
        &self,
        embedding: MemoryEmbedding,
    ) -> Result<MemoryEmbedding>;

    async fn get_memory_embedding(
        &self,
        memory_id: MemoryId,
        model: EmbeddingModel,
    ) -> Result<Option<MemoryEmbedding>>;

    async fn search_memory_embeddings(
        &self,
        query: MemoryVectorSearchQuery,
    ) -> Result<Vec<MemoryVectorSearchResult>>;
}

/// Stable lowercase SHA-256 digest for memory source content.
pub fn memory_content_sha256(content: &str) -> String {
    format!("{:x}", Sha256::digest(content.as_bytes()))
}

fn validate_sha256(value: &str, field: &str) -> Result<()> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        bail!("{field} must be a lowercase SHA-256 hex digest");
    }
    Ok(())
}

/// Stable semantic ordering: similarity, importance, recency, then MemoryId.
pub fn sort_memory_vector_search_results(results: &mut [MemoryVectorSearchResult]) {
    results.sort_by(|left, right| {
        right
            .similarity
            .partial_cmp(&left.similarity)
            .unwrap_or(Ordering::Equal)
            .then_with(|| right.memory.importance.cmp(&left.memory.importance))
            .then_with(|| right.memory.updated_at_ms.cmp(&left.memory.updated_at_ms))
            .then_with(|| left.memory.id.cmp(&right.memory.id))
    });
}

fn validate_embedding_id(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value != value.trim() {
        bail!("{field} must not be empty or padded with whitespace");
    }
    if value.len() > MAX_EMBEDDING_ID_BYTES {
        bail!("{field} must not exceed {MAX_EMBEDDING_ID_BYTES} bytes");
    }
    if value.chars().any(char::is_control) {
        bail!("{field} must not contain control characters");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone)]
    struct MockEmbeddingProvider {
        provider_id: String,
        response: EmbeddingResponse,
    }

    #[async_trait]
    impl EmbeddingProvider for MockEmbeddingProvider {
        fn provider_id(&self) -> &str {
            &self.provider_id
        }

        async fn embed(&self, _request: EmbeddingRequest) -> Result<EmbeddingResponse> {
            Ok(self.response.clone())
        }
    }

    fn model() -> EmbeddingModel {
        EmbeddingModel {
            provider_id: "local-test".into(),
            model_id: "tiny-embedding-v1".into(),
            space_id: "local-test/tiny-embedding-v1".into(),
            dimensions: 3,
        }
    }

    fn request() -> EmbeddingRequest {
        EmbeddingRequest {
            model: model(),
            purpose: EmbeddingPurpose::Query,
            inputs: vec!["Astra memory".into(), "agent runtime".into()],
        }
    }

    #[test]
    fn validates_model_and_batch_input_limits() {
        assert!(model().validate().is_ok());

        let mut invalid_model = model();
        invalid_model.dimensions = MAX_EMBEDDING_DIMENSIONS + 1;
        assert!(invalid_model.validate().is_err());

        let mut invalid_request = request();
        invalid_request.inputs.clear();
        assert!(invalid_request.validate().is_err());

        let mut invalid_request = request();
        invalid_request.inputs[0] = " ".into();
        assert!(invalid_request.validate().is_err());

        let mut invalid_request = request();
        invalid_request.inputs[0] = "x".repeat(MAX_EMBEDDING_INPUT_BYTES + 1);
        assert!(invalid_request.validate().is_err());
    }

    #[test]
    fn rejects_non_finite_zero_and_oversized_vectors() {
        assert!(EmbeddingVector::new(vec![f32::NAN, 1.0]).is_err());
        assert!(EmbeddingVector::new(vec![f32::INFINITY]).is_err());
        assert!(EmbeddingVector::new(vec![0.0, 0.0]).is_err());
        assert!(EmbeddingVector::new(vec![1.0; MAX_EMBEDDING_DIMENSIONS + 1]).is_err());
    }

    #[test]
    fn computes_cosine_similarity_and_rejects_dimension_mismatch() {
        let parallel = EmbeddingVector::new(vec![1.0, 0.0, 0.0]).unwrap();
        let same = EmbeddingVector::new(vec![2.0, 0.0, 0.0]).unwrap();
        let orthogonal = EmbeddingVector::new(vec![0.0, 1.0, 0.0]).unwrap();
        let opposite = EmbeddingVector::new(vec![-1.0, 0.0, 0.0]).unwrap();

        let model = model();
        assert!((cosine_similarity(&model, &parallel, &same).unwrap() - 1.0).abs() < 1e-6);
        assert!(
            cosine_similarity(&model, &parallel, &orthogonal)
                .unwrap()
                .abs()
                < 1e-6
        );
        assert!((cosine_similarity(&model, &parallel, &opposite).unwrap() + 1.0).abs() < 1e-6);
        assert!(
            cosine_similarity(&model, &parallel, &EmbeddingVector::new(vec![1.0]).unwrap())
                .is_err()
        );
    }

    #[tokio::test]
    async fn embedding_engine_validates_provider_identity_and_response_shape() {
        let response = EmbeddingResponse {
            model: model(),
            vectors: vec![
                EmbeddingVector::new(vec![1.0, 0.0, 0.0]).unwrap(),
                EmbeddingVector::new(vec![0.0, 1.0, 0.0]).unwrap(),
            ],
        };
        let provider = Arc::new(MockEmbeddingProvider {
            provider_id: "local-test".into(),
            response,
        });
        let engine = EmbeddingEngine::new(provider);
        let result = engine.embed(request()).await.unwrap();
        assert_eq!(result.vectors.len(), 2);

        let wrong_provider = Arc::new(MockEmbeddingProvider {
            provider_id: "other-provider".into(),
            response: result,
        });
        let wrong_engine = EmbeddingEngine::new(wrong_provider);
        assert!(wrong_engine.embed(request()).await.is_err());
    }

    #[tokio::test]
    async fn rejects_embedding_response_with_mismatched_space_or_batch_count() {
        let request = request();
        let wrong_space = EmbeddingResponse {
            model: EmbeddingModel {
                space_id: "different-space".into(),
                ..model()
            },
            vectors: vec![
                EmbeddingVector::new(vec![1.0, 0.0, 0.0]).unwrap(),
                EmbeddingVector::new(vec![0.0, 1.0, 0.0]).unwrap(),
            ],
        };
        assert!(wrong_space.validate_for(&request).is_err());

        let wrong_batch = EmbeddingResponse {
            model: model(),
            vectors: vec![EmbeddingVector::new(vec![1.0, 0.0, 0.0]).unwrap()],
        };
        assert!(wrong_batch.validate_for(&request).is_err());

        let wrong_dimensions = EmbeddingResponse {
            model: model(),
            vectors: vec![
                EmbeddingVector::new(vec![1.0, 0.0]).unwrap(),
                EmbeddingVector::new(vec![0.0, 1.0, 0.0]).unwrap(),
            ],
        };
        assert!(wrong_dimensions.validate_for(&request).is_err());
    }
}
