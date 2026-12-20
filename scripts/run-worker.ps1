$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
$env:PYTHONPATH = $root

# The secret is kept in the Windows user environment, never in this repo.
if (-not $env:DEEPSEEK_API_KEY) {
    $userKey = [Environment]::GetEnvironmentVariable("DEEPSEEK_API_KEY", "User")
    if ($userKey) {
        $env:DEEPSEEK_API_KEY = $userKey
    }
}

& (Join-Path $root ".venv\Scripts\python.exe") -m attention_org.worker
