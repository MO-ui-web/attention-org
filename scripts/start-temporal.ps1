param(
    [int]$Port = 7233,
    [string]$DbFile = "",
    [switch]$NoUi
)

$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
if (-not $DbFile) {
    $DbFile = Join-Path $root "runs\local-temporal\temporal.db"
}
$cliDir = Join-Path $root ".temporal-cli"
$cli = Get-ChildItem -LiteralPath $cliDir -Filter "temporal-sdk-python-*.exe" -ErrorAction SilentlyContinue |
    Sort-Object Name -Descending |
    Select-Object -First 1
if (-not $cli) {
    throw "Temporal CLI not found in $cliDir. Run: .\.venv\Scripts\python.exe scripts\bootstrap_temporal_cli.py"
}
New-Item -ItemType Directory -Force -Path (Split-Path $DbFile -Parent) | Out-Null

$temporalArgs = @(
    "server", "start-dev",
    "--port", "$Port",
    "--db-filename", $DbFile
)
if ($NoUi) {
    $temporalArgs += "--headless"
}
else {
    $temporalArgs += @("--ui-port", "$($Port + 1000)")
}

Write-Host "Temporal gRPC: 127.0.0.1:$Port"
if (-not $NoUi) {
    Write-Host "Temporal UI:   http://localhost:$($Port + 1000)"
}
& $cli.FullName @temporalArgs
