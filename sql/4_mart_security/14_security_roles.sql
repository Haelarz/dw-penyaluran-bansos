-- =====================================================================
--  KEAMANAN & HAK AKSES DATABASE (Least Privilege)
--  Prasyarat: 01..13 sudah dijalankan (atau jalankan ulang setelah 15_mart_views.sql).
--
--  Peran (role) yang dibuat:
--    1. etl_user  : menjalankan pipeline ETL (`etl.run_pipeline`, baca OLTP,
--                   tulis ke stg/dw/etl log, TIDAK boleh mengubah `etl.dq_rule`
--                   dan TIDAK boleh menulis ke schema `bansos`).
--    2. bi_reader : hanya-baca (SELECT) untuk dashboard Metabase / Power BI
--                   pada schema `dw` dan `mart` SAJA. Diblokir dari PII di `bansos`,
--                   diblokir dari `stg`, dan diblokir dari `etl.dq_rule`.
--
--  CATATAN KEAMANAN:
--    Password tidak disimpan di file ini. Setelah menjalankan skrip ini,
--    atur password masing-masing role secara lokal di DataGrip / psql:
--      ALTER ROLE etl_user  WITH PASSWORD '<password_etl_kuat>';
--      ALTER ROLE bi_reader WITH PASSWORD '<password_bi_kuat>';
-- =====================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'etl_user') THEN
        CREATE ROLE etl_user LOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader') THEN
        CREATE ROLE bi_reader LOGIN;
    END IF;
END $$;

-- Pastikan schema mart ada jika skrip ini dijalankan sebelum 15_mart_views.sql
CREATE SCHEMA IF NOT EXISTS mart;

-- Cabut akses bawaan PUBLIC pada seluruh schema aplikasi
REVOKE ALL ON SCHEMA bansos, stg, dw, etl, mart FROM PUBLIC;
REVOKE ALL ON ALL TABLES IN SCHEMA bansos, stg, dw, etl, mart FROM PUBLIC;

-- Konektivitas database saat ini
DO $$
DECLARE
    v_db text := current_database();
BEGIN
    EXECUTE format('GRANT CONNECT, TEMP ON DATABASE %I TO etl_user', v_db);
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO bi_reader', v_db);
END $$;

-- ---------------------------------------------------------------------
-- 1. HAK AKSES `etl_user` (ETL Runner)
-- ---------------------------------------------------------------------
GRANT USAGE ON SCHEMA bansos, stg, dw, etl, mart TO etl_user;

-- Baca OLTP saja (tidak boleh INSERT/UPDATE/DELETE ke OLTP)
GRANT SELECT ON ALL TABLES IN SCHEMA bansos TO etl_user;

-- Baca & tulis staging + data warehouse
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA stg TO etl_user;
GRANT SELECT, INSERT, UPDATE, DELETE           ON ALL TABLES IN SCHEMA dw  TO etl_user;
GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA stg, dw TO etl_user;

-- Kontrol ETL: hanya baca katalog aturan `etl.dq_rule` (mencegah injeksi SQL dinamis)
GRANT SELECT ON etl.dq_rule TO etl_user;
GRANT SELECT, INSERT, UPDATE ON etl.etl_run_log, etl.etl_step_log, etl.dq_result, etl.etl_watermark TO etl_user;
GRANT SELECT ON etl.vw_riwayat_etl, etl.vw_langkah_run_terakhir, etl.vw_dq_run_terakhir, etl.vw_watermark TO etl_user;
GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA etl TO etl_user;

GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA stg, dw TO etl_user;
GRANT EXECUTE ON ALL PROCEDURES IN SCHEMA etl, dw TO etl_user;

-- Default privileges untuk tabel/sequence baru yang dibuat oleh owner (postgres)
ALTER DEFAULT PRIVILEGES IN SCHEMA stg GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO etl_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA dw  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO etl_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA stg, dw GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO etl_user;

-- ---------------------------------------------------------------------
-- 2. HAK AKSES `bi_reader` (Dashboard Metabase / Power BI)
-- ---------------------------------------------------------------------
REVOKE ALL ON SCHEMA bansos, stg, etl FROM bi_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA bansos, stg, etl FROM bi_reader;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA bansos, stg, etl FROM bi_reader;
REVOKE ALL ON ALL PROCEDURES IN SCHEMA bansos, stg, etl FROM bi_reader;

GRANT USAGE ON SCHEMA dw, mart TO bi_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA dw, mart TO bi_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA dw, mart GRANT SELECT ON TABLES TO bi_reader;
