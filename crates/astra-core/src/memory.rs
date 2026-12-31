//! Native, provider-neutral memory domain and retrieval contracts.
//!
//! Astra Core owns memory semantics. Durable persistence belongs in a separate
//! adapter crate; this module contains no database or embedding-provider types.

use crate::AgentId;
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::Arc,
};
use tokio::sync::RwLock;

const MAX_IDENTIFIER_BYTES: usize = 128;
const MAX_MEMORY_TITLE_CHARS: usize = 200;
const MAX_MEMORY_TAGS: usize = 32;
const MAX_MEMORY_TAG_CHARS: usize = 48;
const MAX_MEMORY_REFERENCE_CHARS: usize = 256;
const MAX_MEMORY_QUERY_CHARS: usize = 512;
pub const MAX_MEMORY_CONTENT_BYTES: usize = 32 * 1024;
pub const MAX_MEMORY_SEARCH_RESULTS: u32 = 100;

/// Stable identifier for one persisted memory record.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MemoryId(String);

impl MemoryId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_identifier(&value, "memory_id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MemoryId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Visibility boundary for a memory record.
///
/// Shared memories are visible across agents. Agent memories are private to
/// the named agent; there is no implicit cross-agent access.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "scope", rename_all = "snake_case")]
pub enum MemoryNamespace {
    Shared,
    Agent { agent_id: AgentId },
}

impl MemoryNamespace {
    pub fn agent(agent_id: impl Into<AgentId>) -> Result<Self> {
        let namespace = Self::Agent {
            agent_id: agent_id.into(),
        };
        namespace.validate()?;
        Ok(namespace)
    }

    pub fn validate(&self) -> Result<()> {
        if let Self::Agent { agent_id } = self {
            validate_identifier(agent_id, "memory.agent_id")?;
        }
        Ok(())
    }
}

/// Broad semantic category of one memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryKind {
    Fact,
    Preference,
    Procedure,
    Episode,
    Note,
}

/// Where a memory claim originated. Origin is provenance, not a truth guarantee.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryOrigin {
    UserProvided,
    ConversationExtracted,
    ToolObserved,
    Imported,
}

/// Provenance metadata retained with the memory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryProvenance {
    pub origin: MemoryOrigin,
    pub reference: Option<String>,
}

impl MemoryProvenance {
    pub fn validate(&self) -> Result<()> {
        if let Some(reference) = &self.reference {
            validate_bounded_text(
                reference,
                "memory.provenance.reference",
                MAX_MEMORY_REFERENCE_CHARS,
                false,
            )?;
        }
        Ok(())
    }
}

/// Retrieval lifecycle of a memory record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryStatus {
    Active,
    Archived,
}

/// A validated, persisted memory record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryRecord {
    pub id: MemoryId,
    pub namespace: MemoryNamespace,
    pub kind: MemoryKind,
    pub title: Option<String>,
    pub content: String,
    pub tags: Vec<String>,
    pub provenance: MemoryProvenance,
    /// Caller-assigned confidence on a 0–100 integer scale.
    pub confidence: u8,
    /// Relative retrieval importance, from 1 (lowest) to 5 (highest).
    pub importance: u8,
    pub status: MemoryStatus,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub expires_at_ms: Option<i64>,
    /// Incremented for each successful mutation.
    pub version: u64,
}

impl MemoryRecord {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.id.as_str(), "memory_id")?;
        self.namespace.validate()?;
        validate_memory_fields(MemoryFields {
            title: self.title.as_deref(),
            content: &self.content,
            tags: &self.tags,
            provenance: &self.provenance,
            confidence: self.confidence,
            importance: self.importance,
            created_at_ms: self.created_at_ms,
            expires_at_ms: self.expires_at_ms,
        })?;
        if self.updated_at_ms < self.created_at_ms {
            bail!("memory.updated_at_ms must not precede created_at_ms");
        }
        if self.version == 0 {
            bail!("memory.version must be greater than zero");
        }
        Ok(())
    }
}

/// Insert-only input for one memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewMemory {
    pub id: MemoryId,
    pub namespace: MemoryNamespace,
    pub kind: MemoryKind,
    pub title: Option<String>,
    pub content: String,
    pub tags: Vec<String>,
    pub provenance: MemoryProvenance,
    pub confidence: u8,
    pub importance: u8,
    pub created_at_ms: i64,
    pub expires_at_ms: Option<i64>,
}

impl NewMemory {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.id.as_str(), "memory_id")?;
        self.namespace.validate()?;
        validate_memory_fields(MemoryFields {
            title: self.title.as_deref(),
            content: &self.content,
            tags: &self.tags,
            provenance: &self.provenance,
            confidence: self.confidence,
            importance: self.importance,
            created_at_ms: self.created_at_ms,
            expires_at_ms: self.expires_at_ms,
        })
    }

    /// Canonicalize tags before persistence so adapters share one representation.
    pub fn normalized(mut self) -> Result<Self> {
        self.validate()?;
        self.tags = normalize_tags(self.tags)?;
        Ok(self)
    }

    pub fn into_record(self) -> Result<MemoryRecord> {
        let input = self.normalized()?;
        let record = MemoryRecord {
            id: input.id,
            namespace: input.namespace,
            kind: input.kind,
            title: input.title,
            content: input.content,
            tags: input.tags,
            provenance: input.provenance,
            confidence: input.confidence,
            importance: input.importance,
            status: MemoryStatus::Active,
            created_at_ms: input.created_at_ms,
            updated_at_ms: input.created_at_ms,
            expires_at_ms: input.expires_at_ms,
            version: 1,
        };
        record.validate()?;
        Ok(record)
    }
}

/// Optimistic update of mutable memory content and retrieval metadata.
///
/// Namespace, kind, and provenance are immutable in the first domain version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateMemoryRequest {
    pub id: MemoryId,
    pub expected_version: u64,
    pub title: Option<String>,
    pub content: String,
    pub tags: Vec<String>,
    pub confidence: u8,
    pub importance: u8,
    pub expires_at_ms: Option<i64>,
    pub updated_at_ms: i64,
}

impl UpdateMemoryRequest {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.id.as_str(), "memory_id")?;
        if self.expected_version == 0 {
            bail!("memory.expected_version must be greater than zero");
        }
        validate_memory_fields(MemoryFields {
            title: self.title.as_deref(),
            content: &self.content,
            tags: &self.tags,
            provenance: &MemoryProvenance {
                origin: MemoryOrigin::UserProvided,
                reference: None,
            },
            confidence: self.confidence,
            importance: self.importance,
            created_at_ms: self.updated_at_ms,
            expires_at_ms: self.expires_at_ms,
        })?;
        Ok(())
    }

    pub fn normalized(mut self) -> Result<Self> {
        self.validate()?;
        self.tags = normalize_tags(self.tags)?;
        Ok(self)
    }
}

/// Archive a memory only if its current version matches the caller's version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveMemoryRequest {
    pub id: MemoryId,
    pub expected_version: u64,
    pub archived_at_ms: i64,
}

impl ArchiveMemoryRequest {
    pub fn validate(&self) -> Result<()> {
        validate_identifier(self.id.as_str(), "memory_id")?;
        if self.expected_version == 0 {
            bail!("memory.expected_version must be greater than zero");
        }
        if self.archived_at_ms < 0 {
            bail!("memory.archived_at_ms must not be negative");
        }
        Ok(())
    }
}

/// Explicit retrieval boundary for a search request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemorySearchScope {
    /// Search only records in the shared namespace.
    Shared,
    /// Search one agent's private namespace and optionally Shared.
    Agent {
        agent_id: AgentId,
        include_shared: bool,
    },
}

impl MemorySearchScope {
    pub fn agent(agent_id: impl Into<AgentId>, include_shared: bool) -> Result<Self> {
        let scope = Self::Agent {
            agent_id: agent_id.into(),
            include_shared,
        };
        scope.validate()?;
        Ok(scope)
    }

    pub fn validate(&self) -> Result<()> {
        if let Self::Agent { agent_id, .. } = self {
            validate_identifier(agent_id, "memory_search.agent_id")?;
        }
        Ok(())
    }

    fn includes(&self, namespace: &MemoryNamespace) -> bool {
        match (self, namespace) {
            (Self::Shared, MemoryNamespace::Shared) => true,
            (
                Self::Agent {
                    agent_id,
                    include_shared: _,
                },
                MemoryNamespace::Agent {
                    agent_id: memory_agent,
                },
            ) => agent_id == memory_agent,
            (
                Self::Agent {
                    include_shared: true,
                    ..
                },
                MemoryNamespace::Shared,
            ) => true,
            _ => false,
        }
    }
}

/// Bounded retrieval request. Text matching is deterministic and adapter-neutral.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemorySearchQuery {
    pub scope: MemorySearchScope,
    pub text: Option<String>,
    pub kinds: Vec<MemoryKind>,
    /// OR semantics: at least one requested tag must match.
    pub tags: Vec<String>,
    pub min_importance: Option<u8>,
    /// UTC Unix timestamp in milliseconds used for expiry evaluation.
    pub as_of_ms: i64,
    pub limit: u32,
}

impl MemorySearchQuery {
    pub fn validate(&self) -> Result<()> {
        self.scope.validate()?;
        if self.as_of_ms < 0 {
            bail!("memory_search.as_of_ms must not be negative");
        }
        if !(1..=MAX_MEMORY_SEARCH_RESULTS).contains(&self.limit) {
            bail!("memory_search.limit must be between 1 and {MAX_MEMORY_SEARCH_RESULTS}");
        }
        if let Some(text) = &self.text {
            validate_bounded_text(text, "memory_search.text", MAX_MEMORY_QUERY_CHARS, false)?;
            if memory_query_terms(text).is_empty() {
                bail!("memory_search.text must contain at least one searchable term");
            }
        }
        if self.kinds.is_empty() && self.tags.is_empty() && self.text.is_none() {
            bail!("memory search requires at least one text, kind, or tag filter");
        }
        if self
            .min_importance
            .is_some_and(|value| !(1..=5).contains(&value))
        {
            bail!("memory_search.min_importance must be between 1 and 5");
        }
        if self.tags.len() > MAX_MEMORY_TAGS {
            bail!("memory_search.tags must not exceed {MAX_MEMORY_TAGS} entries");
        }
        for tag in &self.tags {
            validate_tag(tag)?;
        }
        let unique_tags: BTreeSet<_> = self.tags.iter().map(|tag| tag.to_lowercase()).collect();
        if unique_tags.len() != self.tags.len() {
            bail!("memory_search.tags must not contain duplicates");
        }
        Ok(())
    }

    pub fn normalized(mut self) -> Result<Self> {
        self.validate()?;
        self.tags = normalize_tags(self.tags)?;
        if let Some(text) = self.text.take() {
            self.text = Some(text.trim().to_lowercase());
        }
        Ok(self)
    }
}

/// One scored retrieval result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemorySearchResult {
    pub memory: MemoryRecord,
    /// Deterministic lexical score. Structured-only searches use zero.
    pub score: u32,
}

/// Provider- and storage-neutral memory persistence port.
///
/// Implementations must enforce namespace filters, lifecycle, expiry, bounds,
/// optimistic versions, and the ordering contract documented by MemorySearchQuery.
#[async_trait]
pub trait MemoryStore: Send + Sync {
    async fn create_memory(&self, memory: NewMemory) -> Result<MemoryRecord>;

    async fn get_memory(&self, id: MemoryId) -> Result<Option<MemoryRecord>>;

    async fn update_memory(&self, request: UpdateMemoryRequest) -> Result<MemoryRecord>;

    async fn archive_memory(&self, request: ArchiveMemoryRequest) -> Result<MemoryRecord>;

    async fn search_memories(&self, query: MemorySearchQuery) -> Result<Vec<MemorySearchResult>>;
}

/// Bounded cursor query for deterministic active-memory maintenance scans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryScanQuery {
    pub after_id: Option<MemoryId>,
    pub as_of_ms: i64,
    pub limit: u32,
}

impl MemoryScanQuery {
    pub fn validate(&self) -> Result<()> {
        if self.as_of_ms < 0 {
            bail!("memory_scan.as_of_ms must not be negative");
        }
        if !(1..=MAX_MEMORY_SEARCH_RESULTS).contains(&self.limit) {
            bail!("memory_scan.limit must be between 1 and {MAX_MEMORY_SEARCH_RESULTS}");
        }
        Ok(())
    }
}

/// Cursor-based port for trusted maintenance scans.
#[async_trait]
pub trait MemoryScanStore: Send + Sync {
    /// Return active, unexpired rows ordered by MemoryId ascending and strictly
    /// greater than after_id. Implementations must honor the exact page limit.
    async fn scan_active_memories(&self, query: MemoryScanQuery) -> Result<Vec<MemoryRecord>>;
}

/// Core-owned facade that validates requests before reaching the selected store.
#[derive(Clone)]
pub struct MemoryEngine {
    store: Arc<dyn MemoryStore>,
}

impl MemoryEngine {
    pub fn new(store: Arc<dyn MemoryStore>) -> Self {
        Self { store }
    }

    pub async fn remember(&self, memory: NewMemory) -> Result<MemoryRecord> {
        self.store
            .create_memory(memory.normalized()?)
            .await
            .context("failed to persist memory")
    }

    pub async fn get(&self, id: MemoryId) -> Result<Option<MemoryRecord>> {
        self.store.get_memory(id).await
    }

    pub async fn update(&self, request: UpdateMemoryRequest) -> Result<MemoryRecord> {
        self.store
            .update_memory(request.normalized()?)
            .await
            .context("failed to update memory")
    }

    pub async fn archive(&self, request: ArchiveMemoryRequest) -> Result<MemoryRecord> {
        request.validate()?;
        self.store
            .archive_memory(request)
            .await
            .context("failed to archive memory")
    }

    pub async fn recall(&self, query: MemorySearchQuery) -> Result<Vec<MemorySearchResult>> {
        self.store
            .search_memories(query.normalized()?)
            .await
            .context("failed to retrieve memories")
    }
}

/// Volatile adapter for tests and local development. It is not durable storage.
#[derive(Default)]
pub struct InMemoryMemoryStore {
    memories: RwLock<BTreeMap<MemoryId, MemoryRecord>>,
}

impl InMemoryMemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl MemoryScanStore for InMemoryMemoryStore {
    async fn scan_active_memories(&self, query: MemoryScanQuery) -> Result<Vec<MemoryRecord>> {
        query.validate()?;
        let memories = self.memories.read().await;
        let mut records = memories
            .values()
            .filter(|memory| {
                memory.status == MemoryStatus::Active
                    && memory
                        .expires_at_ms
                        .map_or(true, |expires_at_ms| expires_at_ms > query.as_of_ms)
                    && query
                        .after_id
                        .as_ref()
                        .map_or(true, |after_id| &memory.id > after_id)
            })
            .cloned()
            .collect::<Vec<_>>();
        records.sort_by(|left, right| left.id.cmp(&right.id));
        records.truncate(query.limit as usize);
        Ok(records)
    }
}

#[async_trait]
impl MemoryStore for InMemoryMemoryStore {
    async fn create_memory(&self, input: NewMemory) -> Result<MemoryRecord> {
        let record = input.into_record()?;
        let mut memories = self.memories.write().await;
        if memories.contains_key(&record.id) {
            bail!("memory '{}' already exists", record.id);
        }
        memories.insert(record.id.clone(), record.clone());
        Ok(record)
    }

    async fn get_memory(&self, id: MemoryId) -> Result<Option<MemoryRecord>> {
        Ok(self.memories.read().await.get(&id).cloned())
    }

    async fn update_memory(&self, request: UpdateMemoryRequest) -> Result<MemoryRecord> {
        let request = request.normalized()?;
        let mut memories = self.memories.write().await;
        let memory = memories
            .get_mut(&request.id)
            .with_context(|| format!("memory '{}' does not exist", request.id))?;
        if memory.status != MemoryStatus::Active {
            bail!("archived memory '{}' cannot be updated", request.id);
        }
        if memory.version != request.expected_version {
            bail!(
                "memory '{}' version conflict: expected {}, current {}",
                request.id,
                request.expected_version,
                memory.version
            );
        }
        if request.updated_at_ms < memory.updated_at_ms {
            bail!("memory.updated_at_ms must not move backwards");
        }
        let next_version = memory
            .version
            .checked_add(1)
            .context("memory version overflow")?;
        memory.title = request.title;
        memory.content = request.content;
        memory.tags = request.tags;
        memory.confidence = request.confidence;
        memory.importance = request.importance;
        memory.expires_at_ms = request.expires_at_ms;
        memory.updated_at_ms = request.updated_at_ms;
        memory.version = next_version;
        memory.validate()?;
        Ok(memory.clone())
    }

    async fn archive_memory(&self, request: ArchiveMemoryRequest) -> Result<MemoryRecord> {
        request.validate()?;
        let mut memories = self.memories.write().await;
        let memory = memories
            .get_mut(&request.id)
            .with_context(|| format!("memory '{}' does not exist", request.id))?;
        if memory.status == MemoryStatus::Archived {
            return Ok(memory.clone());
        }
        if memory.version != request.expected_version {
            bail!(
                "memory '{}' version conflict: expected {}, current {}",
                request.id,
                request.expected_version,
                memory.version
            );
        }
        if request.archived_at_ms < memory.updated_at_ms {
            bail!("memory.archived_at_ms must not precede updated_at_ms");
        }
        memory.status = MemoryStatus::Archived;
        memory.updated_at_ms = request.archived_at_ms;
        memory.version = memory
            .version
            .checked_add(1)
            .context("memory version overflow")?;
        memory.validate()?;
        Ok(memory.clone())
    }

    async fn search_memories(&self, query: MemorySearchQuery) -> Result<Vec<MemorySearchResult>> {
        let query = query.normalized()?;
        let memories = self.memories.read().await;
        let mut results = Vec::new();

        for memory in memories.values() {
            if memory.status != MemoryStatus::Active
                || memory
                    .expires_at_ms
                    .is_some_and(|expires_at_ms| expires_at_ms <= query.as_of_ms)
                || !query.scope.includes(&memory.namespace)
                || query
                    .min_importance
                    .is_some_and(|min| memory.importance < min)
                || (!query.kinds.is_empty() && !query.kinds.contains(&memory.kind))
                || (!query.tags.is_empty()
                    && !query
                        .tags
                        .iter()
                        .any(|tag| memory.tags.iter().any(|saved| saved == tag)))
            {
                continue;
            }

            let score = match &query.text {
                Some(text) => match memory_relevance_score(memory, text) {
                    Some(score) => score,
                    None => continue,
                },
                None => 0,
            };
            results.push(MemorySearchResult {
                memory: memory.clone(),
                score,
            });
        }

        sort_memory_search_results(&mut results);
        results.truncate(query.limit as usize);
        Ok(results)
    }
}

pub fn sort_memory_search_results(results: &mut [MemorySearchResult]) {
    results.sort_by(|left, right| {
        right
            .score
            .cmp(&left.score)
            .then_with(|| right.memory.importance.cmp(&left.memory.importance))
            .then_with(|| right.memory.updated_at_ms.cmp(&left.memory.updated_at_ms))
            .then_with(|| left.memory.id.cmp(&right.memory.id))
    });
}

/// Shared scoring function for every MemoryStore adapter.
///
/// Every query term must occur in title, content, or tags. Exact title phrase
/// and matches in title/tags receive deterministic boosts over content matches.
pub fn memory_relevance_score(memory: &MemoryRecord, query: &str) -> Option<u32> {
    let terms = memory_query_terms(query);
    if terms.is_empty() {
        return None;
    }

    let title = memory.title.as_deref().unwrap_or_default().to_lowercase();
    let content = memory.content.to_lowercase();
    let tags = memory.tags.join(" ").to_lowercase();
    if terms
        .iter()
        .any(|term| !title.contains(term) && !content.contains(term) && !tags.contains(term))
    {
        return None;
    }

    let phrase = query.trim().to_lowercase();
    let mut score: u32 = if !phrase.is_empty() && title.contains(&phrase) {
        1_000
    } else {
        0
    };

    for term in terms {
        if title.contains(&term) {
            score = score.saturating_add(100);
        }
        if tags.contains(&term) {
            score = score.saturating_add(50);
        }
        if content.contains(&term) {
            score = score.saturating_add(10);
        }
    }
    Some(score)
}

pub fn memory_query_terms(query: &str) -> Vec<String> {
    let mut terms = BTreeSet::new();
    for term in query
        .split(|character: char| !character.is_alphanumeric())
        .filter(|term| !term.is_empty())
    {
        terms.insert(term.to_lowercase());
    }
    terms.into_iter().collect()
}

struct MemoryFields<'a> {
    title: Option<&'a str>,
    content: &'a str,
    tags: &'a [String],
    provenance: &'a MemoryProvenance,
    confidence: u8,
    importance: u8,
    created_at_ms: i64,
    expires_at_ms: Option<i64>,
}

fn validate_memory_fields(fields: MemoryFields<'_>) -> Result<()> {
    if let Some(title) = fields.title {
        validate_bounded_text(title, "memory.title", MAX_MEMORY_TITLE_CHARS, false)?;
    }
    if fields.content.trim().is_empty() {
        bail!("memory.content must not be empty");
    }
    if fields.content.len() > MAX_MEMORY_CONTENT_BYTES {
        bail!("memory.content must not exceed {MAX_MEMORY_CONTENT_BYTES} bytes");
    }
    if fields
        .content
        .chars()
        .any(|character| character.is_control() && !matches!(character, '\n' | '\r' | '\t'))
    {
        bail!("memory.content must not contain disallowed control characters");
    }
    if fields.tags.len() > MAX_MEMORY_TAGS {
        bail!("memory.tags must not exceed {MAX_MEMORY_TAGS} entries");
    }
    let mut unique_tags = BTreeSet::new();
    for tag in fields.tags {
        validate_tag(tag)?;
        if !unique_tags.insert(tag.to_lowercase()) {
            bail!("memory.tags must not contain duplicates");
        }
    }
    fields.provenance.validate()?;
    if fields.confidence > 100 {
        bail!("memory.confidence must be between 0 and 100");
    }
    if !(1..=5).contains(&fields.importance) {
        bail!("memory.importance must be between 1 and 5");
    }
    if fields.created_at_ms < 0 {
        bail!("memory.created_at_ms must not be negative");
    }
    if fields
        .expires_at_ms
        .is_some_and(|expires_at_ms| expires_at_ms <= fields.created_at_ms)
    {
        bail!("memory.expires_at_ms must be later than created_at_ms");
    }
    Ok(())
}

fn validate_tag(tag: &str) -> Result<()> {
    if tag.trim().is_empty() || tag != tag.trim() {
        bail!("memory tag must not be empty or padded with whitespace");
    }
    if tag.chars().count() > MAX_MEMORY_TAG_CHARS {
        bail!("memory tag must not exceed {MAX_MEMORY_TAG_CHARS} characters");
    }
    if tag.chars().any(char::is_control) {
        bail!("memory tag must not contain control characters");
    }
    Ok(())
}

fn normalize_tags(tags: Vec<String>) -> Result<Vec<String>> {
    let mut normalized = BTreeSet::new();
    for tag in tags {
        validate_tag(&tag)?;
        let tag = tag.to_lowercase();
        if !normalized.insert(tag) {
            bail!("memory tags contain duplicates after normalization");
        }
    }
    Ok(normalized.into_iter().collect())
}

fn validate_identifier(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value != value.trim() {
        bail!("{field} must not be empty or padded with whitespace");
    }
    if value.len() > MAX_IDENTIFIER_BYTES {
        bail!("{field} must not exceed {MAX_IDENTIFIER_BYTES} bytes");
    }
    if value.chars().any(char::is_control) {
        bail!("{field} must not contain control characters");
    }
    Ok(())
}

fn validate_bounded_text(
    value: &str,
    field: &str,
    max_chars: usize,
    allow_empty: bool,
) -> Result<()> {
    if (!allow_empty && value.trim().is_empty()) || value != value.trim() {
        bail!("{field} must not be empty or padded with whitespace");
    }
    if value.chars().count() > max_chars {
        bail!("{field} must not exceed {max_chars} characters");
    }
    if value.chars().any(char::is_control) {
        bail!("{field} must not contain control characters");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::join;

    fn memory(id: &str, namespace: MemoryNamespace, title: &str, content: &str) -> NewMemory {
        NewMemory {
            id: MemoryId::new(id).unwrap(),
            namespace,
            kind: MemoryKind::Fact,
            title: Some(title.into()),
            content: content.into(),
            tags: vec!["Project".into(), "Astra".into()],
            provenance: MemoryProvenance {
                origin: MemoryOrigin::UserProvided,
                reference: Some("conversation:turn-1".into()),
            },
            confidence: 95,
            importance: 4,
            created_at_ms: 1_000,
            expires_at_ms: None,
        }
    }

    fn query(scope: MemorySearchScope, text: Option<&str>) -> MemorySearchQuery {
        MemorySearchQuery {
            scope,
            text: text.map(str::to_owned),
            kinds: Vec::new(),
            tags: Vec::new(),
            min_importance: None,
            as_of_ms: 2_000,
            limit: 20,
        }
    }

    async fn engine() -> (MemoryEngine, Arc<InMemoryMemoryStore>) {
        let store = Arc::new(InMemoryMemoryStore::new());
        let engine = MemoryEngine::new(store.clone());
        (engine, store)
    }

    #[test]
    fn normalizes_tags_and_preserves_provenance() {
        let input = memory(
            "memory-1",
            MemoryNamespace::Shared,
            "Astra Core",
            "Astra is an independent agent runtime.",
        );
        let record = input.into_record().unwrap();
        assert_eq!(record.tags, vec!["astra", "project"]);
        assert_eq!(record.provenance.origin, MemoryOrigin::UserProvided);
        assert_eq!(
            record.provenance.reference.as_deref(),
            Some("conversation:turn-1")
        );
        assert_eq!(record.version, 1);
        assert_eq!(record.status, MemoryStatus::Active);
    }

    #[test]
    fn validates_memory_content_limits_and_numeric_bounds() {
        let mut input = memory(
            "memory-1",
            MemoryNamespace::Shared,
            "Astra",
            "A useful memory",
        );
        input.content = " ".into();
        assert!(input.validate().is_err());

        let mut input = memory(
            "memory-2",
            MemoryNamespace::Shared,
            "Astra",
            "A useful memory",
        );
        input.confidence = 101;
        assert!(input.validate().is_err());

        let mut input = memory(
            "memory-3",
            MemoryNamespace::Shared,
            "Astra",
            "A useful memory",
        );
        input.importance = 0;
        assert!(input.validate().is_err());

        let mut input = memory(
            "memory-4",
            MemoryNamespace::Shared,
            "Astra",
            "A useful memory",
        );
        input.expires_at_ms = Some(input.created_at_ms);
        assert!(input.validate().is_err());
    }

    #[tokio::test]
    async fn shared_and_agent_namespaces_are_isolated() {
        let (engine, _) = engine().await;
        engine
            .remember(memory(
                "shared-1",
                MemoryNamespace::Shared,
                "Shared memory",
                "All agents may retrieve this Astra fact.",
            ))
            .await
            .unwrap();
        engine
            .remember(memory(
                "agent-a-1",
                MemoryNamespace::agent("agent-a").unwrap(),
                "Agent private",
                "Private memory for agent a.",
            ))
            .await
            .unwrap();
        engine
            .remember(memory(
                "agent-b-1",
                MemoryNamespace::agent("agent-b").unwrap(),
                "Agent private",
                "Private memory for agent b.",
            ))
            .await
            .unwrap();

        let agent_a = engine
            .recall(query(
                MemorySearchScope::agent("agent-a", false).unwrap(),
                Some("private"),
            ))
            .await
            .unwrap();
        assert_eq!(agent_a.len(), 1);
        assert_eq!(agent_a[0].memory.id.as_str(), "agent-a-1");

        let agent_a_with_shared = engine
            .recall(query(
                MemorySearchScope::agent("agent-a", true).unwrap(),
                Some("memory"),
            ))
            .await
            .unwrap();
        assert_eq!(agent_a_with_shared.len(), 2);
        assert!(agent_a_with_shared
            .iter()
            .any(|result| result.memory.namespace == MemoryNamespace::Shared));

        let shared_only = engine
            .recall(query(MemorySearchScope::Shared, Some("agents")))
            .await
            .unwrap();
        assert_eq!(shared_only.len(), 1);
        assert_eq!(shared_only[0].memory.id.as_str(), "shared-1");
    }

    #[tokio::test]
    async fn lexical_scoring_prioritizes_exact_title_then_title_tags_and_content() {
        let (engine, _) = engine().await;
        engine
            .remember(memory(
                "content",
                MemoryNamespace::Shared,
                "Runtime notes",
                "Astra engine has independent memory support.",
            ))
            .await
            .unwrap();
        engine
            .remember(memory(
                "tags",
                MemoryNamespace::Shared,
                "General notes",
                "Astra engine supports independent execution.",
            ))
            .await
            .unwrap();
        engine
            .remember(memory(
                "title",
                MemoryNamespace::Shared,
                "Astra engine",
                "Independent runtime.",
            ))
            .await
            .unwrap();

        let results = engine
            .recall(query(MemorySearchScope::Shared, Some("Astra engine")))
            .await
            .unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].memory.id.as_str(), "title");
        assert!(results[0].score > results[1].score);
    }

    #[tokio::test]
    async fn structured_filters_use_tag_or_semantics_and_importance() {
        let (engine, _) = engine().await;
        engine
            .remember(memory(
                "fact",
                MemoryNamespace::Shared,
                "Astra memory",
                "A fact about memory.",
            ))
            .await
            .unwrap();
        let mut preference = memory(
            "preference",
            MemoryNamespace::Shared,
            "Astra preference",
            "Prefer concise memory retrieval.",
        );
        preference.kind = MemoryKind::Preference;
        preference.tags = vec!["writing".into()];
        preference.importance = 5;
        engine.remember(preference).await.unwrap();

        let results = engine
            .recall(MemorySearchQuery {
                scope: MemorySearchScope::Shared,
                text: None,
                kinds: vec![MemoryKind::Preference],
                tags: vec!["writing".into(), "unknown".into()],
                min_importance: Some(5),
                as_of_ms: 2_000,
                limit: 20,
            })
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].memory.id.as_str(), "preference");
        assert_eq!(results[0].score, 0);
    }

    #[tokio::test]
    async fn expired_and_archived_memories_are_not_recalled() {
        let (engine, _) = engine().await;
        let mut expires = memory(
            "expires",
            MemoryNamespace::Shared,
            "Temporary",
            "Temporary note about deployment.",
        );
        expires.expires_at_ms = Some(1_500);
        engine.remember(expires).await.unwrap();

        engine
            .remember(memory(
                "archive",
                MemoryNamespace::Shared,
                "Archived",
                "Archived deployment note.",
            ))
            .await
            .unwrap();
        engine
            .archive(ArchiveMemoryRequest {
                id: MemoryId::new("archive").unwrap(),
                expected_version: 1,
                archived_at_ms: 1_800,
            })
            .await
            .unwrap();

        let results = engine
            .recall(query(MemorySearchScope::Shared, Some("deployment")))
            .await
            .unwrap();
        assert!(results.is_empty());
    }

    #[tokio::test]
    async fn updates_require_expected_version_and_increment_once() {
        let (engine, _) = engine().await;
        engine
            .remember(memory(
                "memory-1",
                MemoryNamespace::Shared,
                "Initial title",
                "Initial content.",
            ))
            .await
            .unwrap();

        let updated = engine
            .update(UpdateMemoryRequest {
                id: MemoryId::new("memory-1").unwrap(),
                expected_version: 1,
                title: Some("Updated title".into()),
                content: "Updated content.".into(),
                tags: vec!["NewTag".into()],
                confidence: 90,
                importance: 5,
                expires_at_ms: None,
                updated_at_ms: 2_000,
            })
            .await
            .unwrap();
        assert_eq!(updated.version, 2);
        assert_eq!(updated.tags, vec!["newtag"]);
        assert_eq!(updated.namespace, MemoryNamespace::Shared);

        let stale = engine
            .update(UpdateMemoryRequest {
                id: MemoryId::new("memory-1").unwrap(),
                expected_version: 1,
                title: None,
                content: "Stale content.".into(),
                tags: Vec::new(),
                confidence: 90,
                importance: 3,
                expires_at_ms: None,
                updated_at_ms: 3_000,
            })
            .await;
        assert!(stale.is_err());
    }

    #[tokio::test]
    async fn concurrent_updates_with_same_version_allow_only_one_writer() {
        let (engine, _) = engine().await;
        engine
            .remember(memory(
                "memory-1",
                MemoryNamespace::Shared,
                "Initial",
                "Concurrent version test.",
            ))
            .await
            .unwrap();

        let first = engine.update(UpdateMemoryRequest {
            id: MemoryId::new("memory-1").unwrap(),
            expected_version: 1,
            title: Some("Writer one".into()),
            content: "Writer one wins.".into(),
            tags: Vec::new(),
            confidence: 80,
            importance: 4,
            expires_at_ms: None,
            updated_at_ms: 2_000,
        });
        let second = engine.update(UpdateMemoryRequest {
            id: MemoryId::new("memory-1").unwrap(),
            expected_version: 1,
            title: Some("Writer two".into()),
            content: "Writer two wins.".into(),
            tags: Vec::new(),
            confidence: 80,
            importance: 4,
            expires_at_ms: None,
            updated_at_ms: 2_000,
        });
        let (first, second) = join!(first, second);
        assert_ne!(first.is_ok(), second.is_ok());
        let saved = engine
            .get(MemoryId::new("memory-1").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.version, 2);
    }

    #[tokio::test]
    async fn archive_is_idempotent_and_archived_memory_is_immutable() {
        let (engine, _) = engine().await;
        engine
            .remember(memory(
                "memory-1",
                MemoryNamespace::Shared,
                "To archive",
                "Archived memories are retained.",
            ))
            .await
            .unwrap();

        let request = ArchiveMemoryRequest {
            id: MemoryId::new("memory-1").unwrap(),
            expected_version: 1,
            archived_at_ms: 2_000,
        };
        let archived = engine.archive(request.clone()).await.unwrap();
        let repeated = engine.archive(request).await.unwrap();
        assert_eq!(archived, repeated);
        assert_eq!(archived.status, MemoryStatus::Archived);
        assert_eq!(archived.version, 2);

        let update = engine
            .update(UpdateMemoryRequest {
                id: archived.id.clone(),
                expected_version: archived.version,
                title: None,
                content: "Cannot update after archive.".into(),
                tags: Vec::new(),
                confidence: archived.confidence,
                importance: archived.importance,
                expires_at_ms: None,
                updated_at_ms: 3_000,
            })
            .await;
        assert!(update.is_err());
    }

    #[tokio::test]
    async fn duplicate_memory_ids_are_rejected() {
        let (engine, _) = engine().await;
        let item = memory(
            "memory-1",
            MemoryNamespace::Shared,
            "Duplicate",
            "This memory ID is unique.",
        );
        engine.remember(item.clone()).await.unwrap();
        assert!(engine.remember(item).await.is_err());
    }

    #[tokio::test]
    async fn lexical_search_matches_unicode_case_insensitively() {
        let (engine, _) = engine().await;
        engine
            .remember(memory(
                "unicode",
                MemoryNamespace::Shared,
                "Économie française",
                "Une note sur l’architecture.",
            ))
            .await
            .unwrap();

        let results = engine
            .recall(query(MemorySearchScope::Shared, Some("économie")))
            .await
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].memory.id.as_str(), "unicode");
    }

    #[tokio::test]
    async fn equal_score_results_use_memory_id_tiebreak_before_limit() {
        let (engine, _) = engine().await;
        for id in ["tie-c", "tie-b", "tie-a"] {
            engine
                .remember(memory(
                    id,
                    MemoryNamespace::Shared,
                    "Common title",
                    "Common search content.",
                ))
                .await
                .unwrap();
        }

        let mut search = query(MemorySearchScope::Shared, Some("common"));
        search.limit = 2;
        let results = engine.recall(search).await.unwrap();
        assert_eq!(
            results
                .iter()
                .map(|item| item.memory.id.as_str())
                .collect::<Vec<_>>(),
            vec!["tie-a", "tie-b"]
        );
    }

    #[tokio::test]
    async fn search_validation_requires_scope_filter_and_bounded_page() {
        let mut invalid = query(MemorySearchScope::Shared, None);
        assert!(invalid.validate().is_err());

        invalid.text = Some("valid query".into());
        invalid.limit = MAX_MEMORY_SEARCH_RESULTS + 1;
        assert!(invalid.validate().is_err());

        let invalid_scope = MemorySearchScope::agent(" ", false);
        assert!(invalid_scope.is_err());
    }
}
