//! Astra Core runtime and agent execution foundations.

pub mod agent;
pub mod config;
pub mod conversation;
pub mod events;
pub mod runtime;
pub mod sessions;
pub mod tools;

pub use agent::{
    AgentEngine, AgentId, AgentProfile, AgentRunHistoryRequest, AgentRunRequest, AgentRunResult,
    FinishReason, GenerationConfig, MessageRole, ModelEventStream, ModelMessage, ModelProvider,
    ModelRequest, ModelResponse, ModelRoute, ModelStreamEvent, TokenUsage,
};
pub use config::{ApiConfig, AstraConfig, ObservabilityConfig, RuntimeConfig};
pub use conversation::{
    ConversationEventStream, ConversationRequest, ConversationResponse, ConversationService,
    ConversationServiceConfig, ConversationStreamEvent,
};
pub use events::{CoreEvent, EventBus};
pub use runtime::{AstraRuntime, RuntimeState};
pub use tools::{
    DefaultDenyToolPolicy, InMemoryToolAuditSink, ToolAllowlistPolicy, ToolAuditEvent,
    ToolAuditEventKind, ToolAuditSink, ToolCallId, ToolDefinition, ToolEngine, ToolErrorCode,
    ToolExecutionClass, ToolExecutionContext, ToolExecutionError, ToolExecutionRequest,
    ToolExecutionResult, ToolHandler, ToolId, ToolPolicy, ToolPolicyDecision, ToolPolicyRequest,
    ToolRegistry,
};

pub use sessions::{
    AssistantExecutionMetadata, BeginTurnRequest, CompleteTurnRequest, ConversationMessage,
    ConversationRole, ConversationTurn, ConversationTurnStore, FailTurnRequest, MessageId,
    MessageListQuery, NewConversationMessage, NewSession, PendingTurnQuery, Session, SessionId,
    SessionListQuery, SessionStatus, SessionStore, TurnFailureCode, TurnId, TurnStatus,
    MAX_PAGE_SIZE,
};
