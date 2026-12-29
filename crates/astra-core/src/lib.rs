//! Astra Core runtime and agent execution foundations.

pub mod agent;
pub mod config;
pub mod conversation;
pub mod events;
pub mod runtime;
pub mod sessions;

pub use agent::{
    AgentEngine, AgentId, AgentProfile, AgentRunHistoryRequest, AgentRunRequest, AgentRunResult,
    FinishReason,
    GenerationConfig, MessageRole, ModelEventStream, ModelMessage, ModelProvider, ModelRequest,
    ModelResponse, ModelRoute, ModelStreamEvent, TokenUsage,
};
pub use config::{ApiConfig, AstraConfig, ObservabilityConfig, RuntimeConfig};
pub use conversation::{
    ConversationRequest, ConversationResponse, ConversationService, ConversationServiceConfig,
};
pub use events::{CoreEvent, EventBus};
pub use runtime::{AstraRuntime, RuntimeState};

pub use sessions::{
    AssistantExecutionMetadata, ConversationMessage, ConversationRole, MessageId, MessageListQuery,
    NewConversationMessage, NewSession, Session, SessionId, SessionListQuery, SessionStatus,
    SessionStore, MAX_PAGE_SIZE, BeginTurnRequest, CompleteTurnRequest, ConversationTurn,
    ConversationTurnStore, FailTurnRequest, PendingTurnQuery, TurnFailureCode, TurnId, TurnStatus,
};
