# Benchmark plan

Milestone 1 establishes the harness only. Do not publish performance claims until measurements are reproducible.

Planned measurements:
- process startup to health-ready
- idle resident memory
- CPU idle usage
- request latency for `/health`
- event publish/receive throughput

Record OS, CPU, RAM, Rust version, commit SHA, sample count, warm/cold state, and percentile statistics.
