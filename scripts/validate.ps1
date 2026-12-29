$ErrorActionPreference = "Stop"

function Invoke-Cargo {
    param(
        [Parameter(Mandatory = $true)]
        [string[]] $CargoArgs
    )

    & cargo @CargoArgs
    $exitCode = $LASTEXITCODE

    if ($exitCode -ne 0) {
        $commandLine = "cargo " + ($CargoArgs -join " ")
        throw "'$commandLine' failed with exit code $exitCode."
    }
}

Write-Host "== Astra Core: local validation ==" -ForegroundColor Cyan
Invoke-Cargo -CargoArgs @("--version")

Write-Host "`n[1/5] Formatting" -ForegroundColor Yellow
Invoke-Cargo -CargoArgs @("fmt", "--all", "--", "--check")

Write-Host "`n[2/5] Workspace tests" -ForegroundColor Yellow
Invoke-Cargo -CargoArgs @("test", "--workspace")

Write-Host "`n[3/5] Clippy" -ForegroundColor Yellow
Invoke-Cargo -CargoArgs @("clippy", "--workspace", "--all-targets", "--", "-D", "warnings")

Write-Host "`n[4/5] CLI status" -ForegroundColor Yellow
Invoke-Cargo -CargoArgs @("run", "-p", "astra-cli", "--", "status")

Write-Host "`n[5/5] Example configuration" -ForegroundColor Yellow
Invoke-Cargo -CargoArgs @(
    "run",
    "-p", "astra-cli",
    "--",
    "check-config",
    "config/astra.example.toml"
)

Write-Host "`nAll local validation commands passed." -ForegroundColor Green
