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
    $preflightArgs = @{
        ProjectRoot = $project
    }
    if ($SourceDir) { $preflightArgs.SourceDir = $SourceDir }
    if ($DryRun) {
        $preflightArgs.SkipCapacityCheck = $true
    } else {
        $preflightArgs.SkipCapacityCheck = $false
    }
    & (Join-Path $project 'scripts\check_environment.ps1') @preflightArgs
    if (-not $?) { throw 'Environment preflight failed.' }
}

$inventorySource = if ($SourceDir) { $SourceDir } else { 'D:\DataPlatform\nyc-tlc-data\source' }
& (Join-Path $project 'scripts\inventory_sources.ps1') -SourceDir $inventorySource
if (-not $?) { throw 'Source inventory failed.' }

$ingestionArgs = @((Join-Path $project 'ingestion\python\ingest_landing.py'))
if ($SourceDir) { $ingestionArgs += @('--source-dir', $SourceDir) }
if ($DryRun) { $ingestionArgs += '--dry-run' }

Write-Host 'Step 1: upload 12 Yellow trip files and one lookup directly into verified immutable MinIO Bronze.'
& $python @ingestionArgs
if ($LASTEXITCODE -ne 0) { throw 'Python ingestion failed. Read the manifest and retry the failed source.' }

Write-Host ''
Write-Host 'Bronze ingestion gate passed.'
if ($Full) {
    if ($DryRun) { throw '-Full cannot be combined with -DryRun.' }

    Write-Host 'Step 2: read raw MinIO Bronze and build the Silver Iceberg table without a local Parquet copy.'
    $silverArgs = @((Join-Path $project 'processing\silver\build_silver.py'))
    & $python @silverArgs
    if ($LASTEXITCODE -ne 0) { throw 'Silver build failed.' }

    Write-Host 'Step 3: register Silver MinIO Iceberg as temporary ClickHouse query views.'
    & $python (Join-Path $project 'scripts\register_minio_views.py') --silver-only
    if ($LASTEXITCODE -ne 0) { throw 'Silver external-view registration failed.' }

    Write-Host 'Step 4: run the Silver Iceberg data-quality and reconciliation gate.'
    & $python (Join-Path $project 'validation\validate_silver_iceberg.py')
    if ($LASTEXITCODE -ne 0) { throw 'Silver Iceberg data-quality gate failed.' }

    Write-Host 'Step 5: clear old Gold views so dbt can create compute-only SQL views.'
    & $python (Join-Path $project 'scripts\register_minio_views.py') --prepare-gold
    if ($LASTEXITCODE -ne 0) { throw 'Gold staging preparation failed.' }

    $dbt = Join-Path $project '.venv\Scripts\dbt.exe'
    if (-not (Test-Path -LiteralPath $dbt)) {
        throw "dbt was not found at $dbt. Install requirements.txt first."
    }
    Write-Host 'Step 6: build and test dbt Gold compute-only views.'
    Push-Location (Join-Path $project 'dbt_nyc')
    try {
        & $dbt debug --profiles-dir .
        if ($LASTEXITCODE -ne 0) { throw 'dbt debug failed.' }
        & $dbt run --profiles-dir . --threads 2
        if ($LASTEXITCODE -ne 0) { throw 'dbt run failed.' }
        & $dbt test --profiles-dir . --threads 1
        if ($LASTEXITCODE -ne 0) { throw 'dbt test failed.' }
    } finally {
        Pop-Location
    }
    Write-Host 'Step 7: publish a validated, run-scoped Gold Iceberg release and manifest.'
    & $python (Join-Path $project 'scripts\publish_gold_iceberg.py') --replace --fact-by-month --fact-shards 8 --batch-size 200000
    if ($LASTEXITCODE -ne 0) { throw 'Gold Iceberg publication failed.' }

    Write-Host 'Step 8: mount promoted Gold Iceberg tables as ClickHouse views.'
    & $python (Join-Path $project 'scripts\register_minio_views.py')
    if ($LASTEXITCODE -ne 0) { throw 'Final MinIO-view registration failed.' }

    Write-Host 'Step 9: generate dbt lineage/catalog artifacts.'
    Push-Location (Join-Path $project 'dbt_nyc')
    try {
        & $dbt docs generate --profiles-dir .
        if ($LASTEXITCODE -ne 0) { throw 'dbt docs generate failed.' }
    } finally {
        Pop-Location
    }
    Write-Host 'Step 10: report snapshot/orphan maintenance candidates (dry-run only).'
    & $python (Join-Path $project 'scripts\iceberg_maintenance.py') --remove-orphan-data
    if ($LASTEXITCODE -ne 0) { throw 'Iceberg maintenance audit failed.' }
    Write-Host 'Full pipeline gate passed. MinIO stores Bronze/Silver/Gold; ClickHouse serves external views for BI.'
} else {
    Write-Host 'Next gates: build Iceberg Silver, run DQ/reconciliation, publish Silver reference, run dbt build/test, publish Gold Iceberg, then refresh Power BI.'
}
Write-Host 'No Airbyte connection, HTTP file server or Airbyte job is required by this pipeline.'
