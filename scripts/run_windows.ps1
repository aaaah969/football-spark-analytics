# Windows equivalent of run.sh: full pipeline, stops at the first failing stage.
#   .\scripts\run_windows.ps1
$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot
. (Join-Path $PSScriptRoot "setup_env.ps1")
$py = $env:PYSPARK_PYTHON

$stages = @(
    @("src/ingestion.py", "--output-path", "./output/events"),
    @("src/transformations.py", "--events-path", "./output/events", "--matches-path", "./output/matches"),
    @("src/streaming.py", "--events-path", "./output/events"),
    @("src/ml_pipeline.py", "--events-path", "./output/events")
)
# Spark and Java write normal log lines and warnings to stderr. Windows
# PowerShell 5.1 turns stderr into errors, so with "Stop" a harmless Java
# warning would kill the stage. Judge each stage by its exit code instead.
$ErrorActionPreference = "Continue"
foreach ($s in $stages) {
    Write-Host "`n=== $($s[0]) ===" -ForegroundColor Cyan
    & $py @s 2>&1 | ForEach-Object { "$_" }
    if ($LASTEXITCODE -ne 0) { throw "Stage failed: $($s[0]) (exit $LASTEXITCODE)" }
}
