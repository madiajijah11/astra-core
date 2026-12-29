# Initial Architecture Decisions

## ADR-001: Astra Core is independently implemented

Status: Accepted

Moltis and Hermes are research benchmarks only. Astra Core must not require either project at runtime and must not embed them as execution engines.

## ADR-002: Rust workspace for the core

Status: Provisional

Rust is selected for the initial runtime foundation because of async execution, memory safety, and deployment characteristics. Provider and tool interfaces remain language-agnostic where practical. Revisit after benchmarks.

## ADR-003: Event-driven runtime

Status: Accepted for Milestone 1

Internal lifecycle and task notifications use typed events. The initial broadcast bus is in-process only; durable event delivery is deferred until persistence requirements are designed.

## ADR-004: Security before arbitrary tool execution

Status: Accepted

No arbitrary shell execution, browser access, or third-party tool execution is enabled in Milestone 1. Permission policy, sandbox boundaries, and approval semantics must be designed before those capabilities are added.

## ADR-005: Provider-neutral native Agent Engine

Status: Accepted for Milestone 2A

Astra owns agent profile validation, provider selection, request normalization, timeout handling, and execution results. Provider adapters implement Astra's ModelProvider contract. Agent Engine must not depend on an external agent framework or store provider credentials in agent profiles.

## ADR-006: Tool execution is policy-gated and fail-closed

Status: Accepted for Milestone 2C.4

Astra owns its native Tool Engine and every tool invocation must pass through
an explicit authorization policy before dispatch. The default policy denies all
tools. Registration is not authorization, and an approval-required decision
must not be treated as approval.

The initial Tool Engine provides validated contracts, an in-memory registry,
bounded dispatch, and sanitized audit events. It does not ship arbitrary shell,
browser, filesystem, or unrestricted network capabilities. A policy check is
not a sandbox; untrusted native handlers require a separately designed isolation
boundary before they can be registered.

The Tool Engine is independent of Agent Engine provider protocols, Conversation
storage adapters, and external agent frameworks. Model-mediated tool-call loops,
human approval workflows, durable execution ledgers, and multi-agent delegation
remain separate milestones.
