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
