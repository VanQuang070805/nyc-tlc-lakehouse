[CmdletBinding()]
param(
    [string]$SourceDir = 'D:\DataPlatform\nyc-tlc-data\source'
)

$ErrorActionPreference = 'Stop'
$project = Split-Path -Parent $PSScriptRoot
Set-Location $project

& "$project\scripts\check_environment.ps1"
& "$project\scripts\inventory_sources.ps1" -SourceDir $SourceDir

Write-Host 'Step 1: sync the 13 Airbyte connections sequentially.'
Write-Host 'Step 2: run the Silver build after all ingestion jobs succeed.'
Write-Host 'Step 3: run data quality and annual reconciliation.'
Write-Host 'Step 4: run dbt build and dbt test.'
Write-Host 'Step 5: refresh Power BI only after all checks pass.'

throw 'Orchestration skeleton only: configure Airbyte connection IDs and Silver/dbt commands before scheduling.'
