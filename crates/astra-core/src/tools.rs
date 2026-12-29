//! Provider-neutral tool contracts and process-local registration.
//!
//! This module deliberately does not execute registered handlers yet. Dispatch,
//! policy evaluation, execution deadlines, and auditing are introduced by the
//! next Tool Engine slice.

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use boon::{Compiler, Draft, SchemaIndex, Schemas, SchemeUrlLoader};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fmt, sync::Arc};
use tokio::sync::RwLock;

use crate::{AgentId, SessionId};

const MAX_TOOL_IDENTIFIER_BYTES: usize = 128;
const TOOL_SCHEMA_RESOURCE: &str = "https://astra.invalid/tool-input-schema.json";

/// Stable identifier for a registered native tool.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ToolId(String);

impl ToolId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_tool_identifier(&value, "tool_id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ToolId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Stable identifier for one logical tool invocation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ToolCallId(String);

impl ToolCallId {
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        validate_tool_identifier(&value, "tool_call_id")?;
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ToolCallId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

fn validate_tool_identifier(value: &str, field: &str) -> Result<()> {
    if value.is_empty() {
        bail!("{field} must not be empty");
    }
    if value.len() > MAX_TOOL_IDENTIFIER_BYTES {
        bail!("{field} must not exceed {MAX_TOOL_IDENTIFIER_BYTES} bytes");
    }
    if !value.is_ascii()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.:".contains(&byte))
    {
        bail!("{field} contains unsupported characters");
    }

    Ok(())
}

/// Broad execution classification used by future authorization policies.
///
/// This is descriptive metadata, not a security boundary or proof of safety.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExecutionClass {
    ReadOnly,
    SideEffecting,
}

/// Immutable metadata and JSON Schema contract for one native tool.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDefinition {
    pub id: ToolId,
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    pub execution_class: ToolExecutionClass,
    pub timeout_ms: u64,
    pub max_input_bytes: usize,
    pub max_output_bytes: usize,
    pub max_concurrent_calls: usize,
}

impl ToolDefinition {
    /// Validate metadata and compile the input schema without permitting external
    /// file or network schema references.
    pub fn validate(&self) -> Result<()> {
        self.validate_metadata()?;
        self.compile_input_schema().map(|_| ())
    }

    fn validate_metadata(&self) -> Result<()> {
        validate_tool_identifier(self.id.as_str(), "tool_id")?;

        if self.name.trim().is_empty() {
            bail!("tool.name must not be empty");
        }
        if self.name.chars().any(char::is_control) {
            bail!("tool.name must not contain control characters");
        }
        if self.description.trim().is_empty() {
            bail!("tool.description must not be empty");
        }
        if self.timeout_ms == 0 {
            bail!("tool.timeout_ms must be greater than zero");
        }
        if self.max_input_bytes == 0 {
            bail!("tool.max_input_bytes must be greater than zero");
        }
        if self.max_output_bytes == 0 {
            bail!("tool.max_output_bytes must be greater than zero");
        }
        if self.max_concurrent_calls == 0 {
            bail!("tool.max_concurrent_calls must be greater than zero");
        }
        if self.input_schema.get("type").and_then(Value::as_str) != Some("object") {
            bail!("tool.input_schema root type must be object");
        }

        Ok(())
    }

    fn compile_input_schema(&self) -> Result<CompiledInputSchema> {
        let mut compiler = Compiler::new();
        compiler.set_default_draft(Draft::V2020_12);

        // Do not allow JSON Schema references to read local files or fetch remote
        // resources. In-document references such as #/$defs/... remain supported.
        compiler.use_loader(Box::new(SchemeUrlLoader::new()));
        compiler
            .add_resource(TOOL_SCHEMA_RESOURCE, self.input_schema.clone())
            .map_err(|_| anyhow!("tool input schema could not be registered"))?;

        let mut schemas = Schemas::new();
        let schema_index = compiler
            .compile(TOOL_SCHEMA_RESOURCE, &mut schemas)
            .map_err(|_| anyhow!("tool input schema is invalid"))?;

        if !schemas.contains(schema_index) {
            bail!("tool input schema compilation returned an invalid handle");
        }

        Ok(CompiledInputSchema {
            schemas,
            schema_index,
        })
    }
}

struct CompiledInputSchema {
    schemas: Schemas,
    schema_index: SchemaIndex,
}

impl CompiledInputSchema {
    fn validate(&self, input: &Value) -> Result<()> {
        self.schemas
            .validate(input, self.schema_index)
            .map_err(|_| anyhow!("tool input does not match the declared JSON Schema"))
    }
}

/// Context passed to a handler when the governed dispatcher is introduced.
#[derive(Debug, Clone)]
pub struct ToolExecutionContext {
    pub call_id: ToolCallId,
    pub agent_id: AgentId,
    pub session_id: Option<SessionId>,
}

/// Implemented by trusted Astra-native tool handlers.
///
/// The handler contract is defined here so tool implementations can be built
/// independently of a provider protocol. Only the future ToolEngine dispatcher
/// should invoke handlers after policy authorization.
#[async_trait]
pub trait ToolHandler: Send + Sync {
    fn definition(&self) -> &ToolDefinition;

    async fn execute(&self, context: ToolExecutionContext, input: Value) -> Result<Value>;
}

struct RegisteredTool {
    definition: Arc<ToolDefinition>,
    input_schema: Arc<CompiledInputSchema>,
    #[allow(dead_code)]
    handler: Arc<dyn ToolHandler>,
}

/// In-memory registry for immutable native tool registrations.
///
/// This registry provides discovery and input validation only. It does not
/// expose registered handlers for direct invocation and therefore cannot be
/// used as an authorization bypass.
#[derive(Clone, Default)]
pub struct ToolRegistry {
    tools: Arc<RwLock<BTreeMap<ToolId, RegisteredTool>>>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a validated definition and its handler as one immutable unit.
    pub async fn register(&self, handler: Arc<dyn ToolHandler>) -> Result<()> {
        let definition = handler.definition().clone();
        definition.validate_metadata()?;
        let input_schema = Arc::new(definition.compile_input_schema()?);
        let tool_id = definition.id.clone();

        let mut tools = self.tools.write().await;
        if tools.contains_key(&tool_id) {
            bail!("tool '{tool_id}' is already registered");
        }

        tools.insert(
            tool_id,
            RegisteredTool {
                definition: Arc::new(definition),
                input_schema,
                handler,
            },
        );

        Ok(())
    }

    /// Retrieve a definition without exposing or invoking its handler.
    pub async fn get_definition(&self, tool_id: &ToolId) -> Option<ToolDefinition> {
        self.tools
            .read()
            .await
            .get(tool_id)
            .map(|tool| tool.definition.as_ref().clone())
    }

    /// Return registered definitions in stable ToolId order.
    pub async fn list_definitions(&self) -> Vec<ToolDefinition> {
        self.tools
            .read()
            .await
            .values()
            .map(|tool| tool.definition.as_ref().clone())
            .collect()
    }

    /// Validate an input payload using the schema compiled at registration.
    pub async fn validate_input(&self, tool_id: &ToolId, input: &Value) -> Result<()> {
        let tools = self.tools.read().await;
        let tool = tools
            .get(tool_id)
            .ok_or_else(|| anyhow!("tool '{tool_id}' is not registered"))?;

        if !input.is_object() {
            bail!("tool input must be a JSON object");
        }

        let input_bytes = serde_json::to_vec(input)
            .context("tool input could not be serialized for size validation")?;
        if input_bytes.len() > tool.definition.max_input_bytes {
            bail!("tool input exceeds the configured size limit");
        }

        tool.input_schema.validate(input)
    }

    pub async fn len(&self) -> usize {
        self.tools.read().await.len()
    }

    pub async fn is_empty(&self) -> bool {
        self.tools.read().await.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    struct MockTool {
        definition: ToolDefinition,
    }

    #[async_trait]
    impl ToolHandler for MockTool {
        fn definition(&self) -> &ToolDefinition {
            &self.definition
        }

        async fn execute(&self, _context: ToolExecutionContext, input: Value) -> Result<Value> {
            Ok(input)
        }
    }

    fn definition(id: &str) -> ToolDefinition {
        ToolDefinition {
            id: ToolId::new(id).expect("valid tool ID"),
            name: format!("{id} tool"),
            description: "A test-only tool.".into(),
            input_schema: json!({
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "object",
                "properties": {
                    "query": { "type": "string", "minLength": 1 }
                },
                "required": ["query"],
                "additionalProperties": false
            }),
            execution_class: ToolExecutionClass::ReadOnly,
            timeout_ms: 5_000,
            max_input_bytes: 1_024,
            max_output_bytes: 1_024,
            max_concurrent_calls: 2,
        }
    }

    fn handler(id: &str) -> Arc<dyn ToolHandler> {
        Arc::new(MockTool {
            definition: definition(id),
        })
    }

    #[test]
    fn validates_tool_and_call_identifiers() {
        assert!(ToolId::new("web.search").is_ok());
        assert!(ToolCallId::new("call_01-abc").is_ok());
        assert!(ToolId::new("").is_err());
        assert!(ToolId::new("two words").is_err());
        assert!(ToolId::new("tool\nname").is_err());
        assert!(ToolCallId::new("a".repeat(MAX_TOOL_IDENTIFIER_BYTES + 1)).is_err());
    }

    #[test]
    fn validates_tool_definition_and_schema() {
        assert!(definition("search").validate().is_ok());

        let mut invalid = definition("invalid");
        invalid.name = "  ".into();
        assert!(invalid.validate().is_err());

        let mut invalid = definition("invalid");
        invalid.timeout_ms = 0;
        assert!(invalid.validate().is_err());

        let mut invalid = definition("invalid");
        invalid.max_concurrent_calls = 0;
        assert!(invalid.validate().is_err());

        let mut invalid = definition("invalid");
        invalid.input_schema = json!({ "type": "array" });
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn rejects_invalid_json_schema_documents() {
        let mut invalid = definition("invalid");
        invalid.input_schema = json!({
            "type": "object",
            "required": "query"
        });
        assert!(invalid.validate().is_err());

        let mut invalid = definition("invalid");
        invalid.input_schema = json!({
            "type": "object",
            "properties": {
                "query": { "type": "not-a-json-type" }
            }
        });
        assert!(invalid.validate().is_err());
    }

    #[tokio::test]
    async fn supports_local_json_schema_definitions() {
        let mut tool = definition("search");
        tool.input_schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "properties": {
                "count": { "$ref": "#/$defs/positiveInteger" }
            },
            "required": ["count"],
            "additionalProperties": false,
            "$defs": {
                "positiveInteger": {
                    "type": "integer",
                    "minimum": 1
                }
            }
        });

        let registry = ToolRegistry::new();
        registry
            .register(Arc::new(MockTool { definition: tool }))
            .await
            .expect("register schema with local reference");

        let id = ToolId::new("search").expect("tool ID");
        assert!(registry
            .validate_input(&id, &json!({"count": 3}))
            .await
            .is_ok());
        assert!(registry
            .validate_input(&id, &json!({"count": 0}))
            .await
            .is_err());
    }

    #[test]
    fn rejects_external_schema_references() {
        let mut tool = definition("unsafe");
        tool.input_schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "$ref": "file:///etc/passwd"
        });
        assert!(tool.validate().is_err());

        tool.input_schema = json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "type": "object",
            "$ref": "https://example.invalid/remote-schema.json"
        });
        assert!(tool.validate().is_err());
    }

    #[tokio::test]
    async fn registers_and_lists_tool_definitions_in_stable_order() {
        let registry = ToolRegistry::new();
        registry
            .register(handler("zeta"))
            .await
            .expect("register zeta");
        registry
            .register(handler("alpha"))
            .await
            .expect("register alpha");

        let definitions = registry.list_definitions().await;
        assert_eq!(definitions.len(), 2);
        assert_eq!(definitions[0].id.as_str(), "alpha");
        assert_eq!(definitions[1].id.as_str(), "zeta");
        assert_eq!(registry.len().await, 2);
        assert!(!registry.is_empty().await);
    }

    #[tokio::test]
    async fn rejects_duplicate_tool_registration_without_overwriting() {
        let registry = ToolRegistry::new();
        registry
            .register(handler("search"))
            .await
            .expect("first registration");

        let mut replacement = definition("search");
        replacement.description = "Replacement definition.".into();
        assert!(registry
            .register(Arc::new(MockTool {
                definition: replacement
            }))
            .await
            .is_err());

        let registered = registry
            .get_definition(&ToolId::new("search").expect("tool ID"))
            .await
            .expect("registered definition");
        assert_eq!(registered.description, "A test-only tool.");
        assert_eq!(registry.len().await, 1);
    }

    #[tokio::test]
    async fn validates_input_before_any_handler_execution_path() {
        let registry = ToolRegistry::new();
        registry
            .register(handler("search"))
            .await
            .expect("register tool");
        let id = ToolId::new("search").expect("tool ID");

        assert!(registry
            .validate_input(&id, &json!({"query": "Astra"}))
            .await
            .is_ok());
        assert!(registry
            .validate_input(&id, &json!({"query": ""}))
            .await
            .is_err());
        assert!(registry.validate_input(&id, &json!({})).await.is_err());
        assert!(registry
            .validate_input(&id, &json!({"query": "Astra", "extra": true}))
            .await
            .is_err());
        assert!(registry
            .validate_input(&id, &json!(["not", "an", "object"]))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn enforces_input_byte_limit() {
        let registry = ToolRegistry::new();
        let mut tool = definition("search");
        tool.max_input_bytes = 16;
        registry
            .register(Arc::new(MockTool { definition: tool }))
            .await
            .expect("register tool");

        let id = ToolId::new("search").expect("tool ID");
        assert!(registry
            .validate_input(&id, &json!({"query": "x"}))
            .await
            .is_ok());
        assert!(registry
            .validate_input(&id, &json!({"query": "this is too long"}))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn rejects_unknown_tool_input_validation() {
        let registry = ToolRegistry::new();
        let unknown = ToolId::new("missing").expect("tool ID");
        assert!(registry
            .validate_input(&unknown, &json!({"query": "Astra"}))
            .await
            .is_err());
        assert!(registry.get_definition(&unknown).await.is_none());
    }

    #[tokio::test]
    async fn concurrent_duplicate_registration_allows_only_one_handler() {
        let registry = ToolRegistry::new();
        let (left, right) = tokio::join!(
            registry.register(handler("search")),
            registry.register(handler("search"))
        );

        assert_ne!(left.is_ok(), right.is_ok());
        assert_eq!(registry.len().await, 1);
    }
}
