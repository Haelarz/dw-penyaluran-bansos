# Data Warehouse & Dashboard Analitik Penyaluran Bantuan Sosial (DTKS)

Proyek Data Warehouse, Pipeline ETL Terkelola, dan Dashboard Analitik Penyaluran Bantuan Sosial berbasis aturan bisnis **DTKS** pada PostgreSQL 16. Seluruh data dalam repositori ini berstatus **sintetis** (tidak mengandung data NIK/KK nyata).

## Arsitektur Singkat

```text
  OLTP (bansos: 17 tabel) ──[watermark / full]──┐
                                                  ├──► Staging (stg: 13 tabel, bebas PII)
  CSV BPS (data/referensi_bps_wilayah.csv) ──────┘         │
                                                            ▼  (DQ SUMBER -> STG -> DW: 30 aturan)
                                                   Data Warehouse (dw: 8 dim, 4 fact)
                                                            │
                                                            ▼
                                                   Data Mart (mart: kpi_target + 10 views)
                                                            │  (role bi_reader: read-only)
                                                            ▼
                                                   Metabase Dashboard (port 3000)
                                                   & Panel Admin ETL (port 8500)
```

## Struktur Direktori

```text
dw-penyaluran-bansos/
├── app/                   Panel Admin Web ETL, DQ & Query Runner (16)
├── data/                  referensi_bps_wilayah.csv (sumber eksternal BPS)
├── diagrams/              ERD OLTP & skema Data Warehouse (.dbml, .dbdiagram, .png)
├── docs/                  Panduan setup dashboard Metabase
├── etl/                   Generator data sintetis (02) & runner CLI ETL (10)
├── scripts/               Skrip PowerShell start dashboard & backup/restore DB
├── sql/
│   ├── 1_oltp/            Skema, seed sintetis, dan validasi OLTP (01, 03, 04)
│   ├── 2_dw/              Skema DW, ETL awal, validasi, dan query bisnis (06–09)
│   ├── 3_etl/             Audit & DQ, staging inkremental, sumber CSV BPS (11–13)
│   └── 4_mart_security/   Role least-privilege & view Data Mart (14–15)
├── tests/                 Uji regresi otomatis pytest
├── .env.example           Template variabel lingkungan koneksi database
├── .gitignore
└── requirements.txt
```

## Daftar Komponen Utama

Urutan eksekusi SQL mengikuti nomor file (`01` → `15`) lintas folder `sql/`:

- [diagrams/00_erd_bansos.dbml](diagrams/00_erd_bansos.dbml) & [sql/1_oltp/01_schema_bansos.sql](sql/1_oltp/01_schema_bansos.sql) — ERD & DDL OLTP (`bansos`, 17 tabel, constraint & trigger integritas)
- [etl/02_generate_bansos_data.py](etl/02_generate_bansos_data.py) & [sql/1_oltp/03_seed_bansos.sql](sql/1_oltp/03_seed_bansos.sql) — Generator & seed data sintetis (1.000 transaksi)
- [sql/1_oltp/04_validasi_bansos.sql](sql/1_oltp/04_validasi_bansos.sql) — Validasi konsistensi OLTP
- [diagrams/05_dw_star_schema.dbml](diagrams/05_dw_star_schema.dbml) & [sql/2_dw/06_dw_schema.sql](sql/2_dw/06_dw_schema.sql) — Skema dimensional Data Warehouse (`dw`: 8 dimensi, 3 fakta awal)
- [sql/2_dw/07_dw_etl.sql](sql/2_dw/07_dw_etl.sql) — Prosedur ETL awal (*deprecated*, dipertahankan untuk referensi full-load)
- [sql/2_dw/08_dw_validasi.sql](sql/2_dw/08_dw_validasi.sql) & [sql/2_dw/09_dw_queries.sql](sql/2_dw/09_dw_queries.sql) — Rekonsiliasi OLTP vs DW & 4 query bisnis utama
- [etl/10_run_etl.py](etl/10_run_etl.py) — Runner CLI Python (muat CSV inkremental + panggil `etl.run_pipeline()`, exit codes `0/1/2/3`)
- [sql/3_etl/11_etl_audit_dq.sql](sql/3_etl/11_etl_audit_dq.sql) — Audit log (`etl`), 21 aturan DQ awal, dan sub-transaksi atomik
- [sql/3_etl/12_staging_incremental.sql](sql/3_etl/12_staging_incremental.sql) — Schema `stg` bebas PII, `etl.etl_watermark`, 6 aturan DQ staging (`G01`–`G06`), ETL inkremental v3, `pg_try_advisory_lock`, pengamanan `search_path`
- [sql/3_etl/13_csv_source_bps.sql](sql/3_etl/13_csv_source_bps.sql) — Sumber data kedua CSV BPS ([data/referensi_bps_wilayah.csv](data/referensi_bps_wilayah.csv)), `dw.fact_target_wilayah`, aturan DQ `G07`–`G09` (total 30 aturan)
- [sql/4_mart_security/14_security_roles.sql](sql/4_mart_security/14_security_roles.sql) — Role least-privilege `etl_user` & `bi_reader`
- [sql/4_mart_security/15_mart_views.sql](sql/4_mart_security/15_mart_views.sql) — Schema `mart`, tabel `mart.kpi_target`, dan 10 view KPI/dashboard
- [app/16_etl_admin_panel.py](app/16_etl_admin_panel.py) — Panel Admin Web (port `8500`) untuk monitoring, penjadwalan ETL, pemeriksaan DQ, dan query runner
- [tests/test_bansos_pipeline.py](tests/test_bansos_pipeline.py) — Suite uji regresi `pytest` (uji negatif OLTP, idempotensi, SCD2, soft-delete, rollback DQ)
- [docs/PANDUAN_DASHBOARD_METABASE.md](docs/PANDUAN_DASHBOARD_METABASE.md) — Panduan koneksi `bi_reader` & pembuatan panel dashboard di Metabase

## Cara Menjalankan

### 1. Konfigurasi Lingkungan

Salin `.env.example` menjadi `.env` lalu isi kredensial PostgreSQL Anda:

```powershell
Copy-Item .env.example .env
```

### 2. Pasang Dependensi Python

```powershell
pip install -r requirements.txt
```

### 3. Jalankan Pipeline ETL, Panel Admin, dan Uji Regresi

```powershell
# Jalankan pipeline ETL + muat CSV inkremental
$env:PGPASSWORD = "<password-db>"
python etl/10_run_etl.py

# Jalankan Panel Admin Web ETL & DQ (http://localhost:8500)
python app/16_etl_admin_panel.py

# Atau jalankan Docker (PostgreSQL + Metabase) sekaligus Panel Admin
.\scripts\start_dashboard.ps1

# Jalankan uji regresi otomatis (pada database sementara bansos_test)
pytest -v

# Buat backup & uji restore database
.\scripts\backup_bansos.ps1 -VerifyRestore
```
