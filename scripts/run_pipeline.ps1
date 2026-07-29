[CmdletBinding()]
param(
    [string]$SourceDir = '',
    [switch]$DryRun,
    [switch]$SkipPreflight
)

$ErrorActionPreference = 'Stop'
$project = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $project

$python = Join-Path $project '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python)) {
    throw "Project Python was not found at $python. Create the venv first."
}

if (-not $SkipPreflight) {
    if ($DryRun) {
        & (Join-Path $project 'scripts\check_environment.ps1') -SkipCapacityCheck
    } else {
        & (Join-Path $project 'scripts\check_environment.ps1')
    }
    if (-not $?) { throw 'Environment preflight failed.' }
}

$inventorySource = if ($SourceDir) { $SourceDir } else { 'D:\DataPlatform\nyc-tlc-data\source' }
& (Join-Path $project 'scripts\inventory_sources.ps1') -SourceDir $inventorySource
if (-not $?) { throw 'Source inventory failed.' }

$ingestionArgs = @((Join-Path $project 'scripts\ingest_landing.py'))
if ($SourceDir) { $ingestionArgs += @('--source-dir', $SourceDir) }
if ($DryRun) { $ingestionArgs += '--dry-run' }

Write-Host 'Step 1: validate and ingest 13 source files into MinIO Bronze.'
& $python @ingestionArgs
if ($LASTEXITCODE -ne 0) { throw 'Python ingestion failed. Read the manifest and retry the failed source.' }

Write-Host ''
Write-Host 'Bronze ingestion gate passed.'
Write-Host 'Next gates: build Iceberg Silver, run DQ/reconciliation, run dbt build/test, then refresh Power BI.'
Write-Host 'No Airbyte connection, HTTP file server or Airbyte job is required by this pipeline.'
