<#
.SYNOPSIS
    Backup dan uji pemulihan (restore test) database PostgreSQL `bansos` di container `pg-bansos`.

.EXAMPLE
    .\scripts\backup_bansos.ps1
    .\scripts\backup_bansos.ps1 -VerifyRestore
#>
param(
    [string]$Container = "pg-bansos",
    [string]$Database = "bansos",
    [string]$User = "postgres",
    [string]$OutputDir = "backups",
    [switch]$VerifyRestore
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$BackupPath = if ([System.IO.Path]::IsPathRooted($OutputDir)) { $OutputDir } else { Join-Path $RepoRoot $OutputDir }
if (-not (Test-Path $BackupPath)) {
    New-Item -ItemType Directory -Path $BackupPath | Out-Null
}

$Timestamp = Get-Date -Format "yyyyMMdd_HHmmss"
$DumpFile = Join-Path $BackupPath "${Database}_${Timestamp}.dump"
$ContainerTmp = "/tmp/${Database}_${Timestamp}.dump"

Write-Host "[1/2] Membuat backup database '$Database' dari container '$Container'..."
docker exec $Container pg_dump -U $User -Fc -f $ContainerTmp $Database
if ($LASTEXITCODE -ne 0) { throw "pg_dump gagal dengan exit code $LASTEXITCODE" }

docker cp "${Container}:${ContainerTmp}" $DumpFile
if ($LASTEXITCODE -ne 0) { throw "docker cp gagal dengan exit code $LASTEXITCODE" }

docker exec $Container rm -f $ContainerTmp | Out-Null
$SizeKB = [math]::Round((Get-Item $DumpFile).Length / 1KB, 2)
Write-Host "OK -> $DumpFile ($SizeKB KB)"

if ($VerifyRestore) {
    $TestDb = "${Database}_restore_test"
    Write-Host "[2/2] Menguji restore ke database sementara '$TestDb'..."
    docker cp $DumpFile "${Container}:${ContainerTmp}"
    docker exec $Container psql -U $User -c "DROP DATABASE IF EXISTS `"$TestDb`";" -c "CREATE DATABASE `"$TestDb`";" | Out-Null
    docker exec $Container pg_restore -U $User -d $TestDb --no-owner --role=postgres $ContainerTmp
    if ($LASTEXITCODE -ne 0) { throw "pg_restore gagal dengan exit code $LASTEXITCODE" }

    docker exec $Container psql -U $User -d $TestDb -c "SELECT count(*) AS tx_dw FROM dw.fact_penyaluran; SELECT count(*) AS kpi_rows FROM mart.vw_kpi_per_divisi;"
    docker exec $Container psql -U $User -c "DROP DATABASE IF EXISTS `"$TestDb`";" | Out-Null
    docker exec $Container rm -f $ContainerTmp | Out-Null
    Write-Host "OK -> Restore test di '$TestDb' berhasil diverifikasi dan dibersihkan."
}
