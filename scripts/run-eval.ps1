param(
    [string]$Provider = "deepseek",
    [string]$RunId = "",
    [double]$ApprovalTimeoutSeconds = 0
)

$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
$env:PYTHONPATH = $root
$env:PYTHONIOENCODING = "utf-8"

if ($Provider -eq "deepseek" -and -not $env:DEEPSEEK_API_KEY) {
    $userKey = [Environment]::GetEnvironmentVariable("DEEPSEEK_API_KEY", "User")
    if ($userKey) {
        $env:DEEPSEEK_API_KEY = $userKey
    }
}

# One scenario only: the 8-candidate Background Check campaign adapted from
# Temporal's official Background Check reference application. Conditions are
# fixed to temporal_only vs attention_org.
$evalArgs = @(
    "-m", "attention_org.evaluation_background",
    "--provider", $Provider
)
if ($RunId) {
    $evalArgs += @("--run-id", $RunId)
}
if ($ApprovalTimeoutSeconds -gt 0) {
    $evalArgs += @("--approval-timeout-seconds", "$ApprovalTimeoutSeconds")
}
& (Join-Path $root ".venv\Scripts\python.exe") @evalArgs
