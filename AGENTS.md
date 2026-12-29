# Astra Core Engineering Rules

1. Do not add Moltis or Hermes as runtime dependencies. They are external research references only.
2. Keep core crates independent from concrete LLM providers and storage backends.
3. Do not execute shell commands, scripts, or tools without an explicit policy and approval design.
4. Never store credentials in source control. Use environment variables or a future vault adapter.
5. Every public subsystem interface must have tests and documented failure behavior.
6. Prefer async APIs for I/O; do not block Tokio executor threads.
7. Keep changes small, typed, observable, and backward-compatible where practical.
8. Do not claim a feature is implemented unless it has code and tests.
