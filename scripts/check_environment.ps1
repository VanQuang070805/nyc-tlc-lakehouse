[CmdletBinding()]
param(
    [string]$ProjectRoot = (Get-Location).Path,
    [string]$SourceDir = '',
    [switch]$SkipCapacityCheck
)

$ErrorActionPreference = 'Stop'
Write-Host "Project: $ProjectRoot"
$ProjectRoot = (Resolve-Path -LiteralPath $ProjectRoot).Path

function Test-HttpEndpoint {
    param(
        [string]$Name,
        [string]$Uri
    )

    try {
        $response = Invoke-WebRequest -UseBasicParsing -Uri $Uri -TimeoutSec 5
        if ($response.StatusCode -ne 200) {
            throw "$Name returned HTTP $($response.StatusCode)."
        }
        Write-Host "$Name health check passed: $Uri"
    } catch {
        throw "$Name health check failed at $Uri. Start the service before running the pipeline. $($_.Exception.Message)"
    }
}

docker version
docker info --format '{{.OSType}} {{.Architecture}}'
Get-PSDrive C
Get-PSDrive D
Get-NetTCPConnection -LocalPort 8123,9000,9001 -ErrorAction SilentlyContinue

$python = Join-Path $ProjectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python)) {
    throw "Project Python was not found at $python. Create the project virtual environment first."
}
& $python --version

$dbt = Join-Path $ProjectRoot '.venv\Scripts\dbt.exe'
if (-not (Test-Path -LiteralPath $dbt)) {
    throw "dbt was not found at $dbt. Install requirements.txt first."
}
& $dbt --version

Test-HttpEndpoint -Name 'MinIO API' -Uri 'http://localhost:9000/minio/health/live'
Test-HttpEndpoint -Name 'ClickHouse HTTP' -Uri 'http://localhost:8123/ping'

if ($SourceDir) {
    if (-not (Test-Path -LiteralPath $SourceDir -PathType Container)) {
        throw "Source directory was not found: $SourceDir"
    }
    Write-Host "Source directory exists: $SourceDir"
}

$drive = Get-PSDrive D
if (-not $SkipCapacityCheck -and $drive.Free -lt 15GB) {
    throw 'Drive D has less than 15 GB free. Do not run the 12-month pipeline yet.'
}
if ($SkipCapacityCheck -and $drive.Free -lt 15GB) {
    Write-Warning 'Drive D has less than 15 GB free; capacity check is skipped because this is a dry-run.'
}
Write-Host 'Environment preflight passed for MinIO, ClickHouse, Python ingestion and dbt.'
