[CmdletBinding()]
param(
    [string]$ProjectRoot = (Get-Location).Path
)

$ErrorActionPreference = 'Stop'
Write-Host "Project: $ProjectRoot"
docker version
docker info --format '{{.OSType}} {{.Architecture}}'
docker system df
Get-PSDrive C
Get-PSDrive D
Get-NetTCPConnection -LocalPort 8000,8123,9000,9001 -ErrorAction SilentlyContinue

$drive = Get-PSDrive D
if ($drive.Free -lt 15GB) {
    throw 'Drive D has less than 15 GB free. Do not run the 12-month pipeline yet.'
}
Write-Host 'Environment preflight passed.'
