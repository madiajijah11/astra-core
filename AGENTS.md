# Astra Core Engineering Rules

1. Astra Core is an independent implementation. Moltis and Hermes are research references only, never runtime dependencies.
2. Keep core crates independent from concrete LLM providers and storage backends.
3. Do not execute shell commands, scripts, browsers, or third-party tools without an explicit permission and approval design.
4. Never store credentials in source control. Use environment variables or a future vault adapter.
5. Every public subsystem interface must have tests and documented failure behavior.
6. Prefer async APIs for I/O; do not block Tokio executor threads.
7. Keep changes small, typed, observable, and backward-compatible where practical.
8. Do not claim a feature is implemented unless it has code and tests.
9. Preserve the user's existing Moltis, Hermes, Mnemosyne, and Obsidian installations and configurations.
