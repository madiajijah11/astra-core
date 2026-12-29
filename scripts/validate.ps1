$ErrorActionPreference = "Stop"

Write-Host "== Astra Core: local validation ==" -ForegroundColor Cyan
cargo --version

Write-Host "`n[1/5] Formatting" -ForegroundColor Yellow
cargo fmt --all -- --check

Write-Host "`n[2/5] Workspace tests" -ForegroundColor Yellow
cargo test --workspace

Write-Host "`n[3/5] Clippy" -ForegroundColor Yellow
cargo clippy --workspace --all-targets -- -D warnings

Write-Host "`n[4/5] CLI status" -ForegroundColor Yellow
cargo run -p astra-cli -- status

Write-Host "`n[5/5] Example configuration" -ForegroundColor Yellow
cargo run -p astra-cli -- check-config config/astra.example.toml

Write-Host "`nAll local validation commands passed." -ForegroundColor Green
