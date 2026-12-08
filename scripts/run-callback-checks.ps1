# Repeatable acceptance gate for the payment-callback convergence work on
# Windows PowerShell. Runs the same probes as scripts/run-callback-checks.sh.
#
# Usage (from the repository root):
#   powershell -ExecutionPolicy Bypass -File scripts\run-callback-checks.ps1
#   $env:DEMO_RUNS="1"; powershell -ExecutionPolicy Bypass -File scripts\run-callback-checks.ps1
param(
    [int]$DemoRuns = 3
)

$ErrorActionPreference = "Continue"
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

$failures = 0

function Invoke-Step {
    param([string]$Name, [scriptblock]$Command)
    Write-Host ""
    Write-Host "=================================================================="
    Write-Host ">>> $Name"
    Write-Host "=================================================================="
    & $Command
    if ($LASTEXITCODE -eq 0) {
        Write-Host ">>> PASS: $Name"
    } else {
        Write-Host ">>> FAIL: $Name (exit $LASTEXITCODE)"
        $script:failures++
    }
}

Write-Host "Repository: $RepoRoot"
go version

Invoke-Step "P1 TestPaymentCallback x5 (payment+order)" {
    go test ./payment/... ./order/... -run TestPaymentCallback -count=5
}
Invoke-Step "P2 TestConcurrentCallbacks -race x3" {
    go test ./payment/... -run TestConcurrentCallbacks -race -count=3
}
Invoke-Step "P3 BenchmarkCallbackThroughput -benchtime=200x -count=3" {
    go test ./payment/... -bench BenchmarkCallbackThroughput -benchtime=200x -count=3
}
Invoke-Step "P4 TestDownstreamRecovery x3" {
    go test ./order/... -run TestDownstreamRecovery -count=3
}
Invoke-Step "settlement kernel tests" {
    go test ./settlement/... -count=1
}
Invoke-Step "standalone callback sample ($DemoRuns runs)" {
    go run ./cmd/callbackdemo -runs:$DemoRuns
}
Invoke-Step "build touched trees" {
    go build ./settlement/... ./payment/... ./order/... ./cmd/...
}
Invoke-Step "vet touched trees" {
    go vet ./settlement/... ./payment/internal/ ./order/internal/ ./cmd/callbackdemo
}

Write-Host ""
Write-Host "=================================================================="
if ($failures -eq 0) {
    Write-Host "CALLBACK_ACCEPTANCE_GATE=PASS"
    exit 0
}
Write-Host "CALLBACK_ACCEPTANCE_GATE=FAIL ($failures step(s) failed)"
exit 1
