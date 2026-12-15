<#
 Satu perintah untuk menyalakan seluruh lingkungan dashboard:
   1. start container pg-bansos & metabase-bansos
   2. menunggu PostgreSQL siap
   3. menjalankan Panel Admin ETL (jadwal harian aktif otomatis)
   4. membuka Panel Admin ETL dan Metabase di browser

 Kredensial dibaca dari file .env di root proyek (sudah di-.gitignore), contoh:
   PGUSER=postgres
   PGPASSWORD=password-anda
   ETL_JADWAL=harian
   ETL_JAM=02:00
   ETL_SAAT_START=1

 Jalankan:  .\scripts\start_dashboard.ps1
#>
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

if (-not (Test-Path "$root\.env")) {
    Write-Host "File .env belum ada. Buat $root\.env berisi PGUSER dan PGPASSWORD (lihat komentar skrip)." -ForegroundColor Red
    exit 1
}

Write-Host "Menyalakan container Docker..." -ForegroundColor Cyan
docker start pg-bansos metabase-bansos | Out-Null

Write-Host "Menunggu PostgreSQL siap..." -ForegroundColor Cyan
for ($i = 0; $i -lt 30; $i++) {
    docker exec pg-bansos pg_isready -U postgres 2>$null | Out-Null
    if ($LASTEXITCODE -eq 0) { break }
    Start-Sleep -Seconds 2
}

Start-Process "http://localhost:8500"
Start-Process "http://localhost:3000/dashboard/2-monitoring-penyaluran-bansos"

Write-Host "Panel Admin ETL berjalan di http://localhost:8500 (Ctrl+C untuk berhenti)" -ForegroundColor Green
python app/16_etl_admin_panel.py
