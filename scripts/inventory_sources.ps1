[CmdletBinding()]
param(
    [string]$SourceDir = 'D:\DataPlatform\nyc-tlc-data\source',
    [string]$Output = 'config\source_inventory.csv'
)

$ErrorActionPreference = 'Stop'
if (-not (Test-Path -LiteralPath $SourceDir)) { throw "Source directory not found: $SourceDir" }

$parquet = @(Get-ChildItem -LiteralPath $SourceDir -File -Filter 'yellow_tripdata_*.parquet' | Sort-Object Name)
$lookup = @(Get-ChildItem -LiteralPath $SourceDir -File | Where-Object { $_.Name -like 'taxi*zone*.csv' })
if ($parquet.Count -ne 12) { throw "Expected exactly 12 Yellow Parquet files, found $($parquet.Count)." }
if ($lookup.Count -lt 1) { throw 'No taxi zone lookup CSV found.' }

$rows = foreach ($file in $parquet) {
    $match = [regex]::Match($file.BaseName, '(?<year>20\d{2})[-_](?<month>0[1-9]|1[0-2])')
    if (-not $match.Success) { throw "Cannot derive YYYY-MM from file name: $($file.Name)" }
    if ($file.BaseName -notmatch '^yellow_tripdata_') { throw "Unsupported taxi service in file name: $($file.Name)" }
    [pscustomobject]@{
        source_month = "$($match.Groups['year'].Value)-$($match.Groups['month'].Value)"
        source_file = $file.Name
        size_bytes = $file.Length
        last_write_time = $file.LastWriteTimeUtc.ToString('o')
        status = 'discovered'
    }
}
$rows += [pscustomobject]@{
    source_month = 'lookup'
    source_file = $lookup[0].Name
    size_bytes = $lookup[0].Length
    last_write_time = $lookup[0].LastWriteTimeUtc.ToString('o')
    status = 'discovered'
}

$parent = Split-Path -Parent $Output
if ($parent -and -not (Test-Path $parent)) { New-Item -ItemType Directory -Force -Path $parent | Out-Null }
$rows | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $Output
$rows | Format-Table -AutoSize
Write-Host 'Source inventory passed: 12 Yellow Parquet files + lookup CSV.'
