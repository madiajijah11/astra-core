//! Astra Core runtime and agent execution foundations.

pub mod agent;
pub mod config;
pub mod consolidation_workflow;
pub mod conversation;
pub mod deduplication;
pub mod embeddings;
pub mod events;
pub mod memory;
pub mod memory_context;
pub mod memory_context_snapshot;
pub mod memory_governance;
pub mod memory_import_journal;
pub mod memory_interop;

pub mod memory_lifecycle;
pub mod memory_lifecycle_automation;
pub mod memory_lineage;
pub mod memory_maintenance;
pub mod memory_relations;
pub mod memory_review;
pub mod recovery;
pub mod retrieval;
pub mod runtime;
pub mod sessions;
pub mod tool_use;
pub mod tools;

pub use agent::{
    AgentEngine, AgentId, AgentProfile, AgentRunHistoryRequest, AgentRunRequest, AgentRunResult,
    FinishReason, GenerationConfig, MessageRole, ModelEventStream, ModelMessage, ModelProvider,
    ModelRequest, ModelResponse, ModelRoute, ModelStreamEvent, ModelToolCall, ModelToolCallDelta,
    ModelToolDefinition, ModelToolExchange, ModelToolResult, TokenUsage,
};
pub use config::{
    ApiConfig, AstraConfig, ConversationApiConfig, ConversationToolConfig, MemoryMaintenanceConfig,
    ObservabilityConfig,
    RuntimeConfig,
};
pub use conversation::{
    ConversationEventStream, ConversationRequest, ConversationResponse, ConversationService,
    ConversationServiceConfig, ConversationStreamEvent,
};
pub use events::{CoreEvent, EventBus};
pub use recovery::{
    ConversationRecoveryCandidate, ConversationRecoveryCoordinator, ConversationRecoveryReport,
    MAX_TOOL_CALLS_PER_TURN,
};
pub use runtime::{AstraRuntime, RuntimeState};
pub use tool_use::{
    AgentToolUseConfig, AgentToolUseEventStream, AgentToolUseRequest, AgentToolUseResponse,
    AgentToolUseService, AgentToolUseStreamEvent,
};
pub use tools::{
    tool_input_sha256, ConsumeToolApprovalRequest, DefaultDenyToolPolicy, InMemoryToolAuditSink,
    ToolAllowlistPolicy, ToolApprovalDecision, ToolApprovalDecisionRequest, ToolApprovalId,
    ToolApprovalRecord, ToolApprovalStatus, ToolApprovalStore, ToolApprovalStoreError,
    ToolApprovalStoreErrorCode, ToolAuditEvent, ToolAuditEventKind, ToolAuditSink,
    ToolBatchCheckpoint, ToolBatchCheckpointState, ToolCallId, ToolCheckpointCall, ToolDefinition,
    ToolDiscoveryRequest, ToolEngine, ToolErrorCode, ToolExecutionCheckpointContext,
    ToolExecutionClass, ToolExecutionContext, ToolExecutionError, ToolExecutionLedger,
    ToolExecutionLedgerRecord, ToolExecutionLedgerStatus, ToolExecutionRequest,
    ToolExecutionResolution, ToolExecutionResult, ToolHandler, ToolId, ToolPolicy,
    ToolPolicyDecision, ToolPolicyRequest, ToolRegistry, ToolResultCheckpoint,
};

pub use sessions::{
    AssistantExecutionMetadata, BeginTurnRequest, CompleteTurnRequest, ConversationMessage,
    ConversationRole, ConversationTurn, ConversationTurnLease, ConversationTurnStore,
    FailTurnRequest, MessageId, MessageListQuery, NewConversationMessage, NewSession,
    PendingTurnQuery, Session, SessionId, SessionListQuery, SessionStatus, SessionStore,
    TurnFailureCode, TurnId, TurnStatus, MAX_PAGE_SIZE,
};

pub use memory::{
    memory_query_terms, memory_relevance_score, sort_memory_search_results, ArchiveMemoryRequest,
    InMemoryMemoryStore, MemoryEngine, MemoryId, MemoryKind, MemoryNamespace, MemoryOrigin,
    MemoryProvenance, MemoryRecord, MemorySearchQuery, MemorySearchResult, MemorySearchScope,
    MemoryStatus, MemoryStore, NewMemory, UpdateMemoryRequest, MAX_MEMORY_CONTENT_BYTES,
    MAX_MEMORY_SEARCH_RESULTS,
};

pub use embeddings::{
    cosine_similarity, memory_content_sha256, sort_memory_vector_search_results, EmbeddingEngine,
    EmbeddingModel, EmbeddingProvider, EmbeddingPurpose, EmbeddingRequest, EmbeddingResponse,
    EmbeddingVector, MemoryEmbedding, MemoryVectorSearchQuery, MemoryVectorSearchResult,
    MemoryVectorStore, MAX_EMBEDDING_BATCH_SIZE, MAX_EMBEDDING_DIMENSIONS,
    MAX_EMBEDDING_INPUT_BYTES,
};

pub use retrieval::{
    MemoryHybridSearchQuery, MemoryHybridSearchResult, MemoryRetrievalEngine,
    DEFAULT_RRF_RANK_CONSTANT, MAX_HYBRID_CANDIDATES_PER_BRANCH,
};

pub use memory_relations::{
    MemoryRelation, MemoryRelationId, MemoryRelationKind, MemoryRelationStore, MemorySupersession,
    NewMemoryRelation, SupersedeMemoryRequest,
};

pub use memory_review::{
    ApproveMemoryReviewRequest, MemoryReviewCandidate, MemoryReviewDecision, MemoryReviewEngine,
    MemoryReviewId, MemoryReviewListQuery, MemoryReviewStatus, MemoryReviewStore,
    RejectMemoryReviewRequest, SubmitMemoryReviewRequest, MAX_MEMORY_REVIEW_RESULTS,
};

pub use deduplication::{
    MemoryConsolidationPlan, MemoryConsolidationSourceSnapshot, MemoryDeduplicationEngine,
    MemoryDeduplicationPolicy, MemoryDeduplicationReport, MemoryDeduplicationRequest,
    MemoryDuplicateMatch, MemoryDuplicateReason, MAX_CONSOLIDATION_SOURCES,
    MAX_DEDUPLICATION_CANDIDATES, MAX_DEDUPLICATION_RESULTS, MIN_CONSOLIDATION_SOURCES,
};

pub use consolidation_workflow::{
    MemoryConsolidationWorkflow, MemoryConsolidationWorkflowItemResult,
    MemoryConsolidationWorkflowItemStatus, MemoryConsolidationWorkflowRequest,
    MemoryConsolidationWorkflowResult, MAX_MEMORY_CONSOLIDATION_BATCH_CANDIDATES,
    MAX_MEMORY_CONSOLIDATION_BATCH_ITEMS,
};

pub use memory::{MemoryScanQuery, MemoryScanStore};
pub use memory_context::{
    HostMemoryWriteGate, HostMemoryWriteRequest, MemoryContext, MemoryContextConfig,
    MemoryContextEngine, MemoryWritePolicy, MAX_MEMORY_CONTEXT_RECORDS, MAX_MEMORY_CONTEXT_TOKENS,
};
pub use memory_context_snapshot::{
    memory_context_query_sha256, ConversationMemoryContextSnapshot,
    ConversationMemoryContextSnapshotStore, MAX_MEMORY_CONTEXT_SNAPSHOT_BYTES,
    MEMORY_CONTEXT_SNAPSHOT_FORMAT_VERSION,
};
pub use memory_import_journal::{
    MemoryImportBatch, MemoryImportBatchId, MemoryImportBatchStatus, MemoryImportConflictCode,
    MemoryImportDetails, MemoryImportItemOutcome, MemoryImportItemReceipt,
    MemoryImportJournalErrorCode, MemoryImportJournalStore, MemoryImportListQuery,
    MemoryImportManifest, MemoryImportManifestInput, MemoryImportRelationshipOutcome,
    MemoryImportRelationshipReceipt,
};
pub use memory_interop::{
    MemoryExportRequest, MemoryExportScope, MemoryImportItemStatus, MemoryImportPlan,
    MemoryImportPlanItem, MemoryImportPlanRelation, MemoryImportReport, MemoryImportTarget,
    MemoryInterchangeBundle, MemoryInterchangeRecord, MemoryInterchangeRelation,
    MemoryInteroperabilityEngine, ObsidianMemoryNote, MAX_MEMORY_INTERCHANGE_BYTES,
    MAX_MEMORY_INTERCHANGE_RECORDS, MAX_MEMORY_INTERCHANGE_RELATIONS,
    MEMORY_INTERCHANGE_FORMAT_VERSION,
};

pub use memory_governance::{
    MemorySourceEventListQuery, MemorySourceGovernanceEngine, MemorySourceGovernanceStore,
    MemorySourceListQuery, MemorySourceRecord, MemorySourceTrust, MemorySourceTrustEvent,
    RegisterMemorySourceRequest, SetMemorySourceTrustRequest, MAX_MEMORY_SOURCE_EVENTS,
    MAX_MEMORY_SOURCE_RESULTS,
};
pub use memory_maintenance::{
    MemoryMaintenanceCandidateSource, MemoryMaintenanceCheckpoint, MemoryMaintenanceClock,
    MemoryMaintenanceFailureCode, MemoryMaintenanceLease, MemoryMaintenanceRunReport,
    MemoryMaintenanceSchedule, MemoryMaintenanceScheduleId, MemoryMaintenanceScheduler,
    MemoryMaintenanceStore, SystemMemoryMaintenanceClock,
};

pub use memory_lineage::{
    MemorySourceLineageEngine, MemorySourceLineageObjectKind, MemorySourceLineageOutcome,
    MemorySourceLineageQuery, MemorySourceLineageRecord, MemorySourceLineageStore,
    MemorySourceLineageTarget, MAX_MEMORY_SOURCE_LINEAGE_RESULTS,
};

pub use memory_lifecycle_automation::{
    AcknowledgeMemoryLifecycleReminderRequest, MemoryLifecycleAutomationCheckpoint,
    MemoryLifecycleAutomationReport, MemoryLifecycleAutomationScheduler,
    MemoryLifecycleAutomationStore, MemoryLifecycleReminder,
    MemoryLifecycleReminderAcknowledgement, MemoryLifecycleReminderId,
    MemoryLifecycleReminderQuery, MemoryLifecycleReminderRecord, MAX_MEMORY_LIFECYCLE_REMINDERS,
};

pub use memory_lifecycle::{
    MemoryLifecycleCase, MemoryLifecycleCaseId, MemoryLifecycleCaseItem,
    MemoryLifecycleCaseListQuery, MemoryLifecycleCaseManifest, MemoryLifecycleDecision,
    MemoryLifecycleDecisionKind, MemoryLifecycleDecisionRequest, MemoryLifecycleTrigger,
    MemorySourceLifecycleEngine, MemorySourceLifecycleStore, MemorySourceRetentionPolicy,
    MemorySourceRetentionPolicyEvent, SetMemorySourceRetentionPolicyRequest,
    MAX_MEMORY_SOURCE_LIFECYCLE_CASES, MAX_MEMORY_SOURCE_LIFECYCLE_ITEMS,
};
