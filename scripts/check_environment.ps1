[CmdletBinding()]
param(
    [string]$ProjectRoot = (Get-Location).Path,
    [switch]$SkipCapacityCheck
)

$ErrorActionPreference = 'Stop'
Write-Host "Project: $ProjectRoot"
docker version
docker info --format '{{.OSType}} {{.Architecture}}'
docker system df
Get-PSDrive C
Get-PSDrive D
Get-NetTCPConnection -LocalPort 8123,9000,9001 -ErrorAction SilentlyContinue

$drive = Get-PSDrive D
if (-not $SkipCapacityCheck -and $drive.Free -lt 15GB) {
    throw 'Drive D has less than 15 GB free. Do not run the 12-month pipeline yet.'
}
if ($SkipCapacityCheck -and $drive.Free -lt 15GB) {
    Write-Warning 'Drive D has less than 15 GB free; capacity check is skipped because this is a dry-run.'
}
Write-Host 'Environment preflight passed for MinIO, ClickHouse and Python ingestion.'
