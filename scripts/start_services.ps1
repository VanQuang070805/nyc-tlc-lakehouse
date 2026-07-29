[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'
$project = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $project

if (-not (Test-Path -LiteralPath '.env')) {
    throw 'Missing .env. Copy .env.example to .env and set the MinIO password first.'
}

docker info --format '{{.ServerVersion}}' | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Docker Desktop is not ready.' }

# MinIO may have been created by an earlier manual install rather than by this
# Compose project. Reuse it so its existing data volume is never recreated.
$existingMinio = docker ps -a --filter 'name=^/minio$' --format '{{.Names}}'
if ($existingMinio -eq 'minio') {
    $runningMinio = docker ps --filter 'name=^/minio$' --format '{{.Names}}'
    if ($runningMinio -ne 'minio') {
        docker start minio | Out-Null
        if ($LASTEXITCODE -ne 0) { throw 'The existing MinIO container could not be started.' }
    }
    Write-Host 'Reusing existing MinIO container: minio'
} else {
    docker compose --env-file .env up -d minio
    if ($LASTEXITCODE -ne 0) { throw 'Docker Compose could not create MinIO.' }
}

docker compose --env-file .env up -d --no-deps clickhouse
if ($LASTEXITCODE -ne 0) { throw 'Docker Compose could not start ClickHouse.' }

Write-Host 'MinIO API:     http://localhost:9000'
Write-Host 'MinIO Console: http://localhost:9001'
Write-Host 'ClickHouse:    http://localhost:8123/ping'
