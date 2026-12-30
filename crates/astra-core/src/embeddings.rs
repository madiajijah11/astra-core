//! Provider-neutral embedding contracts for semantic memory retrieval.
//!
//! The core validates embedding identity, batch shape, dimensions, and vector
//! values. Concrete model APIs and credentials belong in provider adapters.

use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use std::sync::Arc;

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
