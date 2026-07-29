[CmdletBinding()]
param(
    [string]$SourceDir = '',
    [switch]$DryRun,
    [switch]$SkipPreflight,
    [switch]$Full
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
if ($Full) {
    if ($DryRun) { throw '-Full cannot be combined with -DryRun.' }

    Write-Host 'Step 2: build Silver Parquet and Iceberg table.'
    & $python (Join-Path $project 'src\silver\build_silver.py')
    if ($LASTEXITCODE -ne 0) { throw 'Silver build failed.' }

    Write-Host 'Step 3: run Silver data-quality gate.'
    & $python (Join-Path $project 'src\quality\run_quality.py')
    if ($LASTEXITCODE -ne 0) { throw 'Data-quality gate failed.' }

    Write-Host 'Step 4: load validated Silver into ClickHouse.'
    & $python (Join-Path $project 'scripts\load_clickhouse.py') --replace
    if ($LASTEXITCODE -ne 0) { throw 'ClickHouse load failed.' }

    $dbt = Join-Path $project '.venv\Scripts\dbt.exe'
    if (-not (Test-Path -LiteralPath $dbt)) {
        throw "dbt was not found at $dbt. Install requirements.txt first."
    }
    Write-Host 'Step 5: build and test dbt Gold models.'
    Push-Location (Join-Path $project 'dbt_nyc')
    try {
        & $dbt debug --profiles-dir .
        if ($LASTEXITCODE -ne 0) { throw 'dbt debug failed.' }
        & $dbt build --profiles-dir .
        if ($LASTEXITCODE -ne 0) { throw 'dbt build failed.' }
        & $dbt test --profiles-dir .
        if ($LASTEXITCODE -ne 0) { throw 'dbt test failed.' }
    } finally {
        Pop-Location
    }
    Write-Host 'Full pipeline gate passed. Connect Power BI to ClickHouse gold tables.'
} else {
    Write-Host 'Next gates: build Iceberg Silver, run DQ/reconciliation, run dbt build/test, then refresh Power BI.'
}
Write-Host 'No Airbyte connection, HTTP file server or Airbyte job is required by this pipeline.'
