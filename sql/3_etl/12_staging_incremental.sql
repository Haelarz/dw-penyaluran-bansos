-- =====================================================================
--  STAGING LAYER (schema stg) + WATERMARK + ETL INKREMENTAL (Pipeline v3)
--  Prasyarat: 01_schema_bansos.sql, 06_dw_schema.sql, 07_dw_etl.sql,
--             11_etl_audit_dq.sql sudah dijalankan.
--
--  Perubahan utama dibanding v2 (11_etl_audit_dq.sql):
--    1. Schema `stg`: 11 tabel cermin minimal (tanpa PII: nik, no_kk, nama, alamat)
--       - 6 tabel referensi: full refresh per batch
--       - 5 tabel besar: ekstrak inkremental berbasis watermark (_batch_id = run_id)
--    2. `etl.etl_watermark` + `etl.vw_watermark` + `etl.sp_reset_watermark()`
--    3. Kolom `baris_diproses` pada `etl.etl_step_log` & `etl.vw_langkah_run_terakhir`
--    4. 6 aturan DQ baru pada tahap `STG` (G01..G06) -> total 27 aturan DQ
--    5. Prosedur DW inkremental membaca HANYA dari `stg.*`
--    6. `etl.run_pipeline()` v3 (8 langkah, advisory lock, tanggal efektif Asia/Jakarta)
--    7. Pengamanan `search_path` pada fungsi `bansos.*` dan `dw.fn_date_key_*`
--
--  Pemakaian setelah skrip ini dijalankan:
--    CALL etl.run_pipeline();
--    CALL etl.run_pipeline(DATE '2026-12-11');
--    CALL etl.sp_reset_watermark();  -- bila ingin ekstrak ulang penuh berikutnya
-- =====================================================================

-- ---------------------------------------------------------------------
-- 0. PENGAMANAN SEARCH_PATH FUNGSI EKSISTING (D20)
-- ---------------------------------------------------------------------
ALTER FUNCTION bansos.fn_set_updated_at()           SET search_path = bansos, public;
ALTER FUNCTION bansos.fn_validasi_transaksi_baru()  SET search_path = bansos, public;
ALTER FUNCTION bansos.fn_transisi_status_sah(text, text) SET search_path = bansos, public;
ALTER FUNCTION bansos.fn_validasi_log_status()      SET search_path = bansos, public;
ALTER FUNCTION bansos.fn_log_immutable()            SET search_path = bansos, public;
ALTER FUNCTION bansos.fn_cek_integritas_transaksi(uuid) SET search_path = bansos, public;
ALTER FUNCTION bansos.fn_trg_cek_integritas()       SET search_path = bansos, public;

ALTER FUNCTION dw.fn_date_key_ts(timestamptz)       SET search_path = dw, public;
ALTER FUNCTION dw.fn_date_key_d(date)               SET search_path = dw, public;

CREATE OR REPLACE VIEW bansos.vw_dim_wilayah AS
SELECT kd.kode_kelurahan_desa, kd.nama_kelurahan_desa, kd.jenis AS jenis_kelurahan_desa,
       kc.kode_kecamatan, kc.nama_kecamatan,
       kk.kode_kabupaten_kota, kk.nama_kabupaten_kota, kk.jenis AS jenis_kabupaten_kota,
       p.kode_provinsi, p.nama_provinsi
FROM bansos.kelurahan_desa kd
JOIN bansos.kecamatan kc      ON kc.kode_kecamatan = kd.kode_kecamatan
JOIN bansos.kabupaten_kota kk ON kk.kode_kabupaten_kota = kc.kode_kabupaten_kota
JOIN bansos.provinsi p        ON p.kode_provinsi = kk.kode_provinsi
WHERE kd.deleted_at IS NULL
  AND kc.deleted_at IS NULL
  AND kk.deleted_at IS NULL
  AND p.deleted_at IS NULL;

-- ---------------------------------------------------------------------
-- 1. SCHEMA STAGING (stg) - 11 TABEL MINIMAL (TANPA PII)
-- ---------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS stg;

-- 6 tabel referensi (full refresh)
CREATE TABLE IF NOT EXISTS stg.wilayah (
    kode_kelurahan_desa  CHAR(10)     PRIMARY KEY,
    nama_kelurahan_desa  VARCHAR(100),
    jenis_kelurahan_desa VARCHAR(10),
    kode_kecamatan       CHAR(6),
    nama_kecamatan       VARCHAR(100),
    kode_kabupaten_kota  CHAR(4),
    nama_kabupaten_kota  VARCHAR(100),
    jenis_kabupaten_kota VARCHAR(10),
    kode_provinsi        CHAR(2),
    nama_provinsi        VARCHAR(100),
    _batch_id            BIGINT       NOT NULL,
    _diekstrak_pada      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS stg.program_bansos (
    id_program       SMALLINT     PRIMARY KEY,
    kode_program     VARCHAR(20),
    nama_program     VARCHAR(150),
    kategori_bantuan VARCHAR(10),
    sumber_dana      VARCHAR(20),
    _batch_id        BIGINT       NOT NULL,
    _diekstrak_pada  TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS stg.periode_penyaluran (
    id_periode          INTEGER       PRIMARY KEY,
    id_program          SMALLINT,
    kode_program        VARCHAR(20),
    label_periode       VARCHAR(60),
    tahun_anggaran      SMALLINT,
    tahap               SMALLINT,
    tanggal_mulai       DATE,
    tanggal_selesai     DATE,
    total_pagu_anggaran NUMERIC(18,2),
    kuota_kpm           INTEGER,
    status_periode      VARCHAR(10),
    _batch_id           BIGINT        NOT NULL,
    _diekstrak_pada     TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS stg.kanal_penyaluran (
    id_kanal        SMALLINT     PRIMARY KEY,
    kode_kanal      VARCHAR(20),
    nama_kanal      VARCHAR(100),
    jenis_kanal     VARCHAR(10),
    _batch_id       BIGINT       NOT NULL,
    _diekstrak_pada TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS stg.ref_alasan_status (
    kode_alasan       VARCHAR(40)  PRIMARY KEY,
    deskripsi         VARCHAR(255),
    kategori          VARCHAR(15),
    bisa_dicoba_ulang BOOLEAN,
    _batch_id         BIGINT       NOT NULL,
    _diekstrak_pada   TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS stg.petugas_lapangan (
    id_petugas          BIGINT       PRIMARY KEY,
    nomor_induk_petugas VARCHAR(30),
    nama_lengkap        VARCHAR(150),
    jenis_petugas       VARCHAR(25),
    _batch_id           BIGINT       NOT NULL,
    _diekstrak_pada     TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- 5 tabel transaksional / besar (ekstrak inkremental berbasis watermark)
CREATE TABLE IF NOT EXISTS stg.kartu_keluarga (
    id_kk                    BIGINT      PRIMARY KEY,
    kode_kelurahan_desa      CHAR(10),
    skor_desil_kesejahteraan SMALLINT,
    status_dtks              VARCHAR(20),
    status_kepemilikan_rumah VARCHAR(20),
    daya_listrik_va          INTEGER,
    jenis_lantai             VARCHAR(20),
    deleted_at               TIMESTAMPTZ,
    updated_at               TIMESTAMPTZ NOT NULL,
    _batch_id                BIGINT      NOT NULL,
    _diekstrak_pada          TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_stg_kk_batch ON stg.kartu_keluarga (_batch_id);

CREATE TABLE IF NOT EXISTS stg.anggota_keluarga (
    id_anggota      BIGINT      PRIMARY KEY,
    id_kk           BIGINT      NOT NULL,
    deleted_at      TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL,
    _batch_id       BIGINT      NOT NULL,
    _diekstrak_pada TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_stg_agt_batch  ON stg.anggota_keluarga (_batch_id);
CREATE INDEX IF NOT EXISTS ix_stg_anggota_kk ON stg.anggota_keluarga (id_kk);

CREATE TABLE IF NOT EXISTS stg.transaksi_penyaluran (
    id_transaksi    UUID          PRIMARY KEY,
    id_kk           BIGINT        NOT NULL,
    id_periode      INTEGER       NOT NULL,
    id_kanal        SMALLINT      NOT NULL,
    nominal_bantuan NUMERIC(15,2) NOT NULL,
    status_terkini  VARCHAR(25)   NOT NULL,
    tanggal_cair    DATE,
    deleted_at      TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ   NOT NULL,
    _batch_id       BIGINT        NOT NULL,
    _diekstrak_pada TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_stg_trx_batch  ON stg.transaksi_penyaluran (_batch_id);
CREATE INDEX IF NOT EXISTS ix_stg_trx_kk_per ON stg.transaksi_penyaluran (id_kk, id_periode);

CREATE TABLE IF NOT EXISTS stg.log_status_penyaluran (
    id_log           BIGINT      PRIMARY KEY,
    id_transaksi     UUID        NOT NULL,
    status_asal      VARCHAR(25),
    status_baru      VARCHAR(25) NOT NULL,
    kode_alasan      VARCHAR(40),
    waktu_perubahan  TIMESTAMPTZ NOT NULL,
    sumber_perubahan VARCHAR(20) NOT NULL,
    _batch_id        BIGINT      NOT NULL,
    _diekstrak_pada  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_stg_log_batch ON stg.log_status_penyaluran (_batch_id);
CREATE INDEX IF NOT EXISTS ix_stg_log_trx   ON stg.log_status_penyaluran (id_transaksi);

CREATE TABLE IF NOT EXISTS stg.hasil_verifikasi_kelayakan (
    id_verifikasi   BIGINT      PRIMARY KEY,
    id_kk           BIGINT      NOT NULL,
    id_periode      INTEGER     NOT NULL,
    id_petugas      BIGINT      NOT NULL,
    tanggal_survei  DATE        NOT NULL,
    metode_survei   VARCHAR(20) NOT NULL,
    status_hasil    VARCHAR(25) NOT NULL,
    deleted_at      TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL,
    _batch_id       BIGINT      NOT NULL,
    _diekstrak_pada TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_stg_ver_batch ON stg.hasil_verifikasi_kelayakan (_batch_id);

-- ---------------------------------------------------------------------
-- 2. EKSTENSI AUDIT, WATERMARK & VIEW PEMANTAUAN (schema etl)
-- ---------------------------------------------------------------------
ALTER TABLE etl.etl_step_log ADD COLUMN IF NOT EXISTS baris_diproses BIGINT;

CREATE OR REPLACE VIEW etl.vw_langkah_run_terakhir AS
SELECT l.run_id, l.urutan, l.nama_langkah, l.tabel_target, l.durasi_detik,
       l.baris_sebelum, l.baris_sesudah, l.baris_ditambah, l.status, l.baris_diproses
FROM etl.etl_step_log l
WHERE l.run_id = (SELECT max(run_id) FROM etl.etl_run_log)
ORDER BY l.urutan;

ALTER TABLE etl.dq_rule DROP CONSTRAINT IF EXISTS ck_dq_tahap;
ALTER TABLE etl.dq_rule ADD CONSTRAINT ck_dq_tahap CHECK (tahap IN ('SUMBER', 'STG', 'DW'));

CREATE TABLE IF NOT EXISTS etl.etl_watermark (
    nama_tabel      VARCHAR(60) PRIMARY KEY,
    tipe            VARCHAR(2)  NOT NULL,
    kolom           VARCHAR(30) NOT NULL,
    nilai_ts        TIMESTAMPTZ NOT NULL DEFAULT '-infinity'::timestamptz,
    nilai_id        BIGINT      NOT NULL DEFAULT 0,
    overlap_menit   INTEGER     NOT NULL DEFAULT 0,
    diperbarui_pada TIMESTAMPTZ,
    CONSTRAINT ck_wm_tipe CHECK (tipe IN ('TS', 'ID'))
);

INSERT INTO etl.etl_watermark (nama_tabel, tipe, kolom) VALUES
    ('kartu_keluarga',             'TS', 'updated_at'),
    ('anggota_keluarga',           'TS', 'updated_at'),
    ('transaksi_penyaluran',       'TS', 'updated_at'),
    ('log_status_penyaluran',      'ID', 'id_log'),
    ('hasil_verifikasi_kelayakan', 'TS', 'updated_at')
ON CONFLICT (nama_tabel) DO NOTHING;

CREATE OR REPLACE VIEW etl.vw_watermark AS
SELECT nama_tabel, tipe, kolom,
       CASE WHEN tipe = 'TS' THEN nilai_ts::text ELSE nilai_id::text END AS nilai_watermark,
       overlap_menit, diperbarui_pada
FROM etl.etl_watermark
ORDER BY nama_tabel;

CREATE OR REPLACE PROCEDURE etl.sp_reset_watermark()
LANGUAGE plpgsql
SET search_path = etl, public
AS $$
BEGIN
    UPDATE etl.etl_watermark
    SET nilai_ts = '-infinity'::timestamptz,
        nilai_id = 0,
        diperbarui_pada = NULL;
END $$;

-- ---------------------------------------------------------------------
-- 3. PROSEDUR EKSTRAK KE STAGING (schema etl)
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE etl.sp_extract_referensi(p_run_id bigint)
LANGUAGE plpgsql
SET search_path = etl, stg, bansos, public
AS $$
DECLARE
    v_ts timestamptz := clock_timestamp();
BEGIN
    TRUNCATE TABLE stg.wilayah;
    INSERT INTO stg.wilayah (
        kode_kelurahan_desa, nama_kelurahan_desa, jenis_kelurahan_desa,
        kode_kecamatan, nama_kecamatan, kode_kabupaten_kota, nama_kabupaten_kota,
        jenis_kabupaten_kota, kode_provinsi, nama_provinsi, _batch_id, _diekstrak_pada
    )
    SELECT kode_kelurahan_desa, nama_kelurahan_desa, jenis_kelurahan_desa,
           kode_kecamatan, nama_kecamatan, kode_kabupaten_kota, nama_kabupaten_kota,
           jenis_kabupaten_kota, kode_provinsi, nama_provinsi, p_run_id, v_ts
    FROM bansos.vw_dim_wilayah;

    TRUNCATE TABLE stg.program_bansos;
    INSERT INTO stg.program_bansos (
        id_program, kode_program, nama_program, kategori_bantuan, sumber_dana,
        _batch_id, _diekstrak_pada
    )
    SELECT id_program, kode_program, nama_program, kategori_bantuan, sumber_dana,
           p_run_id, v_ts
    FROM bansos.program_bansos;

    TRUNCATE TABLE stg.periode_penyaluran;
    INSERT INTO stg.periode_penyaluran (
        id_periode, id_program, kode_program, label_periode, tahun_anggaran, tahap,
        tanggal_mulai, tanggal_selesai, total_pagu_anggaran, kuota_kpm, status_periode,
        _batch_id, _diekstrak_pada
    )
    SELECT p.id_periode, p.id_program, g.kode_program, p.label_periode, p.tahun_anggaran, p.tahap,
           p.tanggal_mulai, p.tanggal_selesai, p.total_pagu_anggaran, p.kuota_kpm, p.status_periode,
           p_run_id, v_ts
    FROM bansos.periode_penyaluran p
    JOIN bansos.program_bansos g USING (id_program);

    TRUNCATE TABLE stg.kanal_penyaluran;
    INSERT INTO stg.kanal_penyaluran (
        id_kanal, kode_kanal, nama_kanal, jenis_kanal, _batch_id, _diekstrak_pada
    )
    SELECT id_kanal, kode_kanal, nama_kanal, jenis_kanal, p_run_id, v_ts
    FROM bansos.kanal_penyaluran;

    TRUNCATE TABLE stg.ref_alasan_status;
    INSERT INTO stg.ref_alasan_status (
        kode_alasan, deskripsi, kategori, bisa_dicoba_ulang, _batch_id, _diekstrak_pada
    )
    SELECT kode_alasan, deskripsi, kategori, bisa_dicoba_ulang, p_run_id, v_ts
    FROM bansos.ref_alasan_status;

    TRUNCATE TABLE stg.petugas_lapangan;
    INSERT INTO stg.petugas_lapangan (
        id_petugas, nomor_induk_petugas, nama_lengkap, jenis_petugas, _batch_id, _diekstrak_pada
    )
    SELECT id_petugas, nomor_induk_petugas, nama_lengkap, jenis_petugas, p_run_id, v_ts
    FROM bansos.petugas_lapangan;
END $$;

CREATE OR REPLACE PROCEDURE etl.sp_extract_inkremental(p_run_id bigint)
LANGUAGE plpgsql
SET search_path = etl, stg, bansos, public
AS $$
DECLARE
    v_wm     etl.etl_watermark%ROWTYPE;
    v_max_ts timestamptz;
    v_max_id bigint;
    v_cnt    bigint;
    v_now    timestamptz := clock_timestamp();
BEGIN
    -- 1. kartu_keluarga
    SELECT * INTO v_wm FROM etl.etl_watermark WHERE nama_tabel = 'kartu_keluarga' FOR UPDATE;
    WITH src AS (
        SELECT id_kk, kode_kelurahan_desa, skor_desil_kesejahteraan, status_dtks,
               status_kepemilikan_rumah, daya_listrik_va, jenis_lantai, deleted_at, updated_at
        FROM bansos.kartu_keluarga
        WHERE updated_at > v_wm.nilai_ts - make_interval(mins => v_wm.overlap_menit)
    ), ins AS (
        INSERT INTO stg.kartu_keluarga (
            id_kk, kode_kelurahan_desa, skor_desil_kesejahteraan, status_dtks,
            status_kepemilikan_rumah, daya_listrik_va, jenis_lantai, deleted_at, updated_at,
            _batch_id, _diekstrak_pada
        )
        SELECT id_kk, kode_kelurahan_desa, skor_desil_kesejahteraan, status_dtks,
               status_kepemilikan_rumah, daya_listrik_va, jenis_lantai, deleted_at, updated_at,
               p_run_id, v_now
        FROM src
        ON CONFLICT (id_kk) DO UPDATE SET
            kode_kelurahan_desa      = EXCLUDED.kode_kelurahan_desa,
            skor_desil_kesejahteraan = EXCLUDED.skor_desil_kesejahteraan,
            status_dtks              = EXCLUDED.status_dtks,
            status_kepemilikan_rumah = EXCLUDED.status_kepemilikan_rumah,
            daya_listrik_va          = EXCLUDED.daya_listrik_va,
            jenis_lantai             = EXCLUDED.jenis_lantai,
            deleted_at               = EXCLUDED.deleted_at,
            updated_at               = EXCLUDED.updated_at,
            _batch_id                = EXCLUDED._batch_id,
            _diekstrak_pada          = EXCLUDED._diekstrak_pada
        RETURNING 1
    )
    SELECT max(updated_at), (SELECT count(*) FROM ins) INTO v_max_ts, v_cnt FROM src;
    IF v_cnt > 0 THEN
        UPDATE etl.etl_watermark SET nilai_ts = v_max_ts, diperbarui_pada = v_now
        WHERE nama_tabel = 'kartu_keluarga';
    END IF;

    -- 2. anggota_keluarga (tanpa PII: hanya id_anggota, id_kk, deleted_at, updated_at)
    SELECT * INTO v_wm FROM etl.etl_watermark WHERE nama_tabel = 'anggota_keluarga' FOR UPDATE;
    WITH src AS (
        SELECT id_anggota, id_kk, deleted_at, updated_at
        FROM bansos.anggota_keluarga
        WHERE updated_at > v_wm.nilai_ts - make_interval(mins => v_wm.overlap_menit)
    ), ins AS (
        INSERT INTO stg.anggota_keluarga (
            id_anggota, id_kk, deleted_at, updated_at, _batch_id, _diekstrak_pada
        )
        SELECT id_anggota, id_kk, deleted_at, updated_at, p_run_id, v_now
        FROM src
        ON CONFLICT (id_anggota) DO UPDATE SET
            id_kk           = EXCLUDED.id_kk,
            deleted_at      = EXCLUDED.deleted_at,
            updated_at      = EXCLUDED.updated_at,
            _batch_id       = EXCLUDED._batch_id,
            _diekstrak_pada = EXCLUDED._diekstrak_pada
        RETURNING 1
    )
    SELECT max(updated_at), (SELECT count(*) FROM ins) INTO v_max_ts, v_cnt FROM src;
    IF v_cnt > 0 THEN
        UPDATE etl.etl_watermark SET nilai_ts = v_max_ts, diperbarui_pada = v_now
        WHERE nama_tabel = 'anggota_keluarga';
    END IF;

    -- 3. transaksi_penyaluran
    SELECT * INTO v_wm FROM etl.etl_watermark WHERE nama_tabel = 'transaksi_penyaluran' FOR UPDATE;
    WITH src AS (
        SELECT id_transaksi, id_kk, id_periode, id_kanal, nominal_bantuan,
               status_terkini, tanggal_cair, deleted_at, updated_at
        FROM bansos.transaksi_penyaluran
        WHERE updated_at > v_wm.nilai_ts - make_interval(mins => v_wm.overlap_menit)
    ), ins AS (
        INSERT INTO stg.transaksi_penyaluran (
            id_transaksi, id_kk, id_periode, id_kanal, nominal_bantuan,
            status_terkini, tanggal_cair, deleted_at, updated_at, _batch_id, _diekstrak_pada
        )
        SELECT id_transaksi, id_kk, id_periode, id_kanal, nominal_bantuan,
               status_terkini, tanggal_cair, deleted_at, updated_at, p_run_id, v_now
        FROM src
        ON CONFLICT (id_transaksi) DO UPDATE SET
            id_kk           = EXCLUDED.id_kk,
            id_periode      = EXCLUDED.id_periode,
            id_kanal        = EXCLUDED.id_kanal,
            nominal_bantuan = EXCLUDED.nominal_bantuan,
            status_terkini  = EXCLUDED.status_terkini,
            tanggal_cair    = EXCLUDED.tanggal_cair,
            deleted_at      = EXCLUDED.deleted_at,
            updated_at      = EXCLUDED.updated_at,
            _batch_id       = EXCLUDED._batch_id,
            _diekstrak_pada = EXCLUDED._diekstrak_pada
        RETURNING 1
    )
    SELECT max(updated_at), (SELECT count(*) FROM ins) INTO v_max_ts, v_cnt FROM src;
    IF v_cnt > 0 THEN
        UPDATE etl.etl_watermark SET nilai_ts = v_max_ts, diperbarui_pada = v_now
        WHERE nama_tabel = 'transaksi_penyaluran';
    END IF;

    -- 4. log_status_penyaluran (append-only, watermark berdasar id_log)
    SELECT * INTO v_wm FROM etl.etl_watermark WHERE nama_tabel = 'log_status_penyaluran' FOR UPDATE;
    WITH src AS (
        SELECT id_log, id_transaksi, status_asal, status_baru, kode_alasan,
               waktu_perubahan, sumber_perubahan
        FROM bansos.log_status_penyaluran
        WHERE id_log > v_wm.nilai_id
    ), ins AS (
        INSERT INTO stg.log_status_penyaluran (
            id_log, id_transaksi, status_asal, status_baru, kode_alasan,
            waktu_perubahan, sumber_perubahan, _batch_id, _diekstrak_pada
        )
        SELECT id_log, id_transaksi, status_asal, status_baru, kode_alasan,
               waktu_perubahan, sumber_perubahan, p_run_id, v_now
        FROM src
        ON CONFLICT (id_log) DO NOTHING
        RETURNING 1
    )
    SELECT max(id_log), (SELECT count(*) FROM ins) INTO v_max_id, v_cnt FROM src;
    IF v_cnt > 0 THEN
        UPDATE etl.etl_watermark SET nilai_id = v_max_id, diperbarui_pada = v_now
        WHERE nama_tabel = 'log_status_penyaluran';
    END IF;

    -- 5. hasil_verifikasi_kelayakan
    SELECT * INTO v_wm FROM etl.etl_watermark WHERE nama_tabel = 'hasil_verifikasi_kelayakan' FOR UPDATE;
    WITH src AS (
        SELECT id_verifikasi, id_kk, id_periode, id_petugas, tanggal_survei,
               metode_survei, status_hasil, deleted_at, updated_at
        FROM bansos.hasil_verifikasi_kelayakan
        WHERE updated_at > v_wm.nilai_ts - make_interval(mins => v_wm.overlap_menit)
    ), ins AS (
        INSERT INTO stg.hasil_verifikasi_kelayakan (
            id_verifikasi, id_kk, id_periode, id_petugas, tanggal_survei,
            metode_survei, status_hasil, deleted_at, updated_at, _batch_id, _diekstrak_pada
        )
        SELECT id_verifikasi, id_kk, id_periode, id_petugas, tanggal_survei,
               metode_survei, status_hasil, deleted_at, updated_at, p_run_id, v_now
        FROM src
        ON CONFLICT (id_verifikasi) DO UPDATE SET
            id_kk           = EXCLUDED.id_kk,
            id_periode      = EXCLUDED.id_periode,
            id_petugas      = EXCLUDED.id_petugas,
            tanggal_survei  = EXCLUDED.tanggal_survei,
            metode_survei   = EXCLUDED.metode_survei,
            status_hasil    = EXCLUDED.status_hasil,
            deleted_at      = EXCLUDED.deleted_at,
            updated_at      = EXCLUDED.updated_at,
            _batch_id       = EXCLUDED._batch_id,
            _diekstrak_pada = EXCLUDED._diekstrak_pada
        RETURNING 1
    )
    SELECT max(updated_at), (SELECT count(*) FROM ins) INTO v_max_ts, v_cnt FROM src;
    IF v_cnt > 0 THEN
        UPDATE etl.etl_watermark SET nilai_ts = v_max_ts, diperbarui_pada = v_now
        WHERE nama_tabel = 'hasil_verifikasi_kelayakan';
    END IF;
END $$;

-- ---------------------------------------------------------------------
-- 4. FUNGSI BANTU PERUBAHAN DI STAGING (schema stg)
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION stg.fn_kk_berubah(p_run bigint) RETURNS SETOF bigint
LANGUAGE sql STABLE
SET search_path = stg, public
AS $$
    SELECT id_kk FROM stg.kartu_keluarga WHERE _batch_id = p_run
    UNION
    SELECT id_kk FROM stg.anggota_keluarga WHERE _batch_id = p_run
$$;

CREATE OR REPLACE FUNCTION stg.fn_keluarga_berubah(p_run bigint)
RETURNS TABLE (
    id_kk                    bigint,
    kode_kelurahan_desa      character(10),
    skor_desil_kesejahteraan smallint,
    kelompok_desil           character varying(15),
    status_dtks              character varying(20),
    status_kepemilikan_rumah character varying(20),
    daya_listrik_va          integer,
    jenis_lantai             character varying(20),
    jumlah_anggota           smallint,
    hash_atribut             character(32)
)
LANGUAGE sql STABLE
SET search_path = stg, public
AS $$
    SELECT k.id_kk,
           k.kode_kelurahan_desa,
           k.skor_desil_kesejahteraan,
           (CASE WHEN k.skor_desil_kesejahteraan IS NULL THEN 'TANPA_DESIL'
                 WHEN k.skor_desil_kesejahteraan <= 4 THEN 'DESIL_1_4'
                 WHEN k.skor_desil_kesejahteraan <= 7 THEN 'DESIL_5_7'
                 ELSE 'DESIL_8_10' END)::varchar(15) AS kelompok_desil,
           k.status_dtks,
           k.status_kepemilikan_rumah,
           k.daya_listrik_va,
           k.jenis_lantai,
           COALESCE(cnt.jml, 0)::smallint AS jumlah_anggota,
           md5(concat_ws('|',
               k.kode_kelurahan_desa, k.skor_desil_kesejahteraan, k.status_dtks,
               k.status_kepemilikan_rumah, k.daya_listrik_va, k.jenis_lantai,
               COALESCE(cnt.jml, 0)))::char(32) AS hash_atribut
    FROM stg.kartu_keluarga k
    JOIN stg.fn_kk_berubah(p_run) AS chg(id_kk) ON chg.id_kk = k.id_kk
    LEFT JOIN LATERAL (
        SELECT count(*) AS jml
        FROM stg.anggota_keluarga a
        WHERE a.id_kk = k.id_kk AND a.deleted_at IS NULL
    ) cnt ON TRUE
$$;

CREATE OR REPLACE FUNCTION stg.fn_tx_berubah(p_run bigint) RETURNS SETOF uuid
LANGUAGE sql STABLE
SET search_path = stg, public
AS $$
    SELECT id_transaksi FROM stg.transaksi_penyaluran WHERE _batch_id = p_run
    UNION
    SELECT id_transaksi FROM stg.log_status_penyaluran WHERE _batch_id = p_run
$$;

CREATE OR REPLACE FUNCTION stg.fn_verifikasi_berubah(p_run bigint) RETURNS SETOF bigint
LANGUAGE sql STABLE
SET search_path = stg, public
AS $$
    SELECT v.id_verifikasi
    FROM stg.hasil_verifikasi_kelayakan v
    WHERE v._batch_id = p_run
       OR EXISTS (
           SELECT 1 FROM stg.transaksi_penyaluran t
           WHERE t.id_kk = v.id_kk
             AND t.id_periode = v.id_periode
             AND t._batch_id = p_run
       )
$$;

-- ---------------------------------------------------------------------
-- 5. PROSEDUR TRANSFORM & LOAD INKREMENTAL DARI STAGING (schema dw)
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE dw.sp_load_dim_referensi_stg()
LANGUAGE plpgsql
SET search_path = dw, stg, public
AS $$
BEGIN
    INSERT INTO dw.dim_wilayah (
        kode_kelurahan_desa, nama_kelurahan_desa, jenis_kelurahan_desa,
        kode_kecamatan, nama_kecamatan, kode_kabupaten_kota, nama_kabupaten_kota,
        jenis_kabupaten_kota, kode_provinsi, nama_provinsi
    )
    SELECT kode_kelurahan_desa, nama_kelurahan_desa, jenis_kelurahan_desa,
           kode_kecamatan, nama_kecamatan, kode_kabupaten_kota, nama_kabupaten_kota,
           jenis_kabupaten_kota, kode_provinsi, nama_provinsi
    FROM stg.wilayah
    ON CONFLICT (kode_kelurahan_desa) DO UPDATE SET
        nama_kelurahan_desa  = EXCLUDED.nama_kelurahan_desa,
        jenis_kelurahan_desa = EXCLUDED.jenis_kelurahan_desa,
        kode_kecamatan       = EXCLUDED.kode_kecamatan,
        nama_kecamatan       = EXCLUDED.nama_kecamatan,
        kode_kabupaten_kota  = EXCLUDED.kode_kabupaten_kota,
        nama_kabupaten_kota  = EXCLUDED.nama_kabupaten_kota,
        jenis_kabupaten_kota = EXCLUDED.jenis_kabupaten_kota,
        kode_provinsi        = EXCLUDED.kode_provinsi,
        nama_provinsi        = EXCLUDED.nama_provinsi,
        etl_updated_at       = now();

    INSERT INTO dw.dim_program (id_program, kode_program, nama_program, kategori_bantuan, sumber_dana)
    SELECT id_program, kode_program, nama_program, kategori_bantuan, sumber_dana
    FROM stg.program_bansos
    ON CONFLICT (id_program) DO UPDATE SET
        kode_program     = EXCLUDED.kode_program,
        nama_program     = EXCLUDED.nama_program,
        kategori_bantuan = EXCLUDED.kategori_bantuan,
        sumber_dana      = EXCLUDED.sumber_dana,
        etl_updated_at   = now();

    INSERT INTO dw.dim_periode (
        id_periode, kode_program, label_periode, tahun_anggaran, tahap,
        tanggal_mulai, tanggal_selesai, total_pagu_anggaran, kuota_kpm, status_periode
    )
    SELECT id_periode, kode_program, label_periode, tahun_anggaran, tahap,
           tanggal_mulai, tanggal_selesai, total_pagu_anggaran, kuota_kpm, status_periode
    FROM stg.periode_penyaluran
    ON CONFLICT (id_periode) DO UPDATE SET
        kode_program        = EXCLUDED.kode_program,
        label_periode       = EXCLUDED.label_periode,
        tahun_anggaran      = EXCLUDED.tahun_anggaran,
        tahap               = EXCLUDED.tahap,
        tanggal_mulai       = EXCLUDED.tanggal_mulai,
        tanggal_selesai     = EXCLUDED.tanggal_selesai,
        total_pagu_anggaran = EXCLUDED.total_pagu_anggaran,
        kuota_kpm           = EXCLUDED.kuota_kpm,
        status_periode      = EXCLUDED.status_periode,
        etl_updated_at      = now();

    INSERT INTO dw.dim_kanal (id_kanal, kode_kanal, nama_kanal, jenis_kanal)
    SELECT id_kanal, kode_kanal, nama_kanal, jenis_kanal
    FROM stg.kanal_penyaluran
    ON CONFLICT (id_kanal) DO UPDATE SET
        kode_kanal     = EXCLUDED.kode_kanal,
        nama_kanal     = EXCLUDED.nama_kanal,
        jenis_kanal    = EXCLUDED.jenis_kanal,
        etl_updated_at = now();

    INSERT INTO dw.dim_alasan (kode_alasan, deskripsi, kategori, bisa_dicoba_ulang)
    SELECT kode_alasan, deskripsi, kategori, bisa_dicoba_ulang
    FROM stg.ref_alasan_status
    ON CONFLICT (kode_alasan) DO UPDATE SET
        deskripsi         = EXCLUDED.deskripsi,
        kategori          = EXCLUDED.kategori,
        bisa_dicoba_ulang = EXCLUDED.bisa_dicoba_ulang,
        etl_updated_at    = now();

    INSERT INTO dw.dim_alasan (kode_alasan, deskripsi, kategori, bisa_dicoba_ulang)
    VALUES ('TIDAK_ADA', 'Tidak ada alasan (bukan kegagalan)', 'ADMINISTRATIF', FALSE)
    ON CONFLICT (kode_alasan) DO NOTHING;

    INSERT INTO dw.dim_petugas (id_petugas, nomor_induk_petugas, nama_lengkap, jenis_petugas)
    SELECT id_petugas, nomor_induk_petugas, nama_lengkap, jenis_petugas
    FROM stg.petugas_lapangan
    ON CONFLICT (id_petugas) DO UPDATE SET
        nomor_induk_petugas = EXCLUDED.nomor_induk_petugas,
        nama_lengkap        = EXCLUDED.nama_lengkap,
        jenis_petugas       = EXCLUDED.jenis_petugas,
        etl_updated_at      = now();
END $$;

CREATE OR REPLACE PROCEDURE dw.sp_load_dim_keluarga_inc(
    p_tanggal_efektif date,
    p_run_id          bigint
)
LANGUAGE plpgsql
SET search_path = dw, stg, public
AS $$
BEGIN
    CREATE TEMP TABLE _chg_kk ON COMMIT DROP AS
    SELECT * FROM stg.fn_keluarga_berubah(p_run_id);

    -- (a) koreksi versi yang berlaku mulai >= tanggal efektif: timpa di tempat
    UPDATE dw.dim_keluarga d SET
        kode_kelurahan_desa      = s.kode_kelurahan_desa,
        skor_desil_kesejahteraan = s.skor_desil_kesejahteraan,
        kelompok_desil           = s.kelompok_desil,
        status_dtks              = s.status_dtks,
        status_kepemilikan_rumah = s.status_kepemilikan_rumah,
        daya_listrik_va          = s.daya_listrik_va,
        jenis_lantai             = s.jenis_lantai,
        jumlah_anggota           = s.jumlah_anggota,
        hash_atribut             = s.hash_atribut
    FROM _chg_kk s
    WHERE d.id_kk = s.id_kk
      AND d.is_current
      AND d.hash_atribut <> s.hash_atribut
      AND d.berlaku_dari >= p_tanggal_efektif;

    -- (b) tutup versi lama yang atributnya berubah
    UPDATE dw.dim_keluarga d SET
        berlaku_sampai = p_tanggal_efektif - 1,
        is_current     = FALSE
    FROM _chg_kk s
    WHERE d.id_kk = s.id_kk
      AND d.is_current
      AND d.hash_atribut <> s.hash_atribut;

    -- (c) sisipkan versi baru untuk KK baru (1900-01-01) atau KK yang berubah
    INSERT INTO dw.dim_keluarga (
        id_kk, kode_kelurahan_desa, skor_desil_kesejahteraan, kelompok_desil,
        status_dtks, status_kepemilikan_rumah, daya_listrik_va, jenis_lantai,
        jumlah_anggota, hash_atribut, berlaku_dari, berlaku_sampai, is_current
    )
    SELECT s.id_kk, s.kode_kelurahan_desa, s.skor_desil_kesejahteraan, s.kelompok_desil,
           s.status_dtks, s.status_kepemilikan_rumah, s.daya_listrik_va, s.jenis_lantai,
           s.jumlah_anggota, s.hash_atribut,
           CASE WHEN EXISTS (SELECT 1 FROM dw.dim_keluarga x WHERE x.id_kk = s.id_kk)
                THEN p_tanggal_efektif ELSE DATE '1900-01-01' END,
           DATE '9999-12-31',
           TRUE
    FROM _chg_kk s
    WHERE NOT EXISTS (
        SELECT 1 FROM dw.dim_keluarga d WHERE d.id_kk = s.id_kk AND d.is_current
    );
END $$;

CREATE OR REPLACE PROCEDURE dw.sp_load_fact_penyaluran_inc(p_run_id bigint)
LANGUAGE plpgsql
SET search_path = dw, stg, public
AS $$
BEGIN
    DELETE FROM dw.fact_penyaluran f
    USING stg.transaksi_penyaluran t
    WHERE f.id_transaksi = t.id_transaksi
      AND t._batch_id = p_run_id
      AND t.deleted_at IS NOT NULL;

    WITH chg AS (
        SELECT id_transaksi FROM stg.fn_tx_berubah(p_run_id) AS f(id_transaksi)
    ), agg AS (
        SELECT l.id_transaksi,
               min(l.waktu_perubahan) FILTER (WHERE l.status_baru = 'DIAJUKAN')       AS ts_diajukan,
               min(l.waktu_perubahan) FILTER (WHERE l.status_baru = 'DIVALIDASI')     AS ts_divalidasi_pertama,
               min(l.waktu_perubahan) FILTER (WHERE l.status_baru = 'DIPROSES_KANAL') AS ts_diproses_kanal_pertama,
               min(l.waktu_perubahan) FILTER (WHERE l.status_baru = 'TERSALUR')       AS ts_tersalur,
               min(l.waktu_perubahan) FILTER (WHERE l.status_baru = 'DICAIRKAN')      AS ts_dicairkan,
               min(l.waktu_perubahan) FILTER (WHERE l.status_baru = 'RETUR')          AS ts_retur,
               count(*) FILTER (WHERE l.status_baru = 'GAGAL')                        AS jumlah_kegagalan,
               count(*)                                                               AS jumlah_perubahan_status,
               extract(epoch FROM (min(l.waktu_perubahan) FILTER (WHERE l.status_baru = 'DICAIRKAN')
                                 - min(l.waktu_perubahan) FILTER (WHERE l.status_baru = 'DIAJUKAN'))) / 86400.0
                                                                                      AS lag_hari_diajukan_ke_cair
        FROM stg.log_status_penyaluran l
        JOIN chg ON chg.id_transaksi = l.id_transaksi
        GROUP BY l.id_transaksi
    )
    INSERT INTO dw.fact_penyaluran (
        id_transaksi, keluarga_key, wilayah_key, program_key, periode_key, kanal_key,
        tanggal_diajukan_key, tanggal_divalidasi_key, tanggal_diproses_kanal_key,
        tanggal_tersalur_key, tanggal_cair_key, tanggal_retur_key,
        nominal_bantuan, nominal_dicairkan, jumlah_kegagalan, jumlah_perubahan_status,
        lag_hari_diajukan_ke_tersalur, lag_hari_diajukan_ke_cair,
        status_terkini, is_dicairkan, is_pernah_gagal, is_gagal_atau_retur_final
    )
    SELECT t.id_transaksi, dkel.keluarga_key, dw.wilayah_key, dp.program_key, dpe.periode_key, dkn.kanal_key,
           dw.fn_date_key_ts(a.ts_diajukan),
           dw.fn_date_key_ts(a.ts_divalidasi_pertama),
           dw.fn_date_key_ts(a.ts_diproses_kanal_pertama),
           dw.fn_date_key_ts(a.ts_tersalur),
           dw.fn_date_key_ts(a.ts_dicairkan),
           dw.fn_date_key_ts(a.ts_retur),
           t.nominal_bantuan,
           CASE WHEN t.status_terkini = 'DICAIRKAN' THEN t.nominal_bantuan ELSE 0 END,
           a.jumlah_kegagalan,
           a.jumlah_perubahan_status,
           round((extract(epoch FROM (a.ts_tersalur - a.ts_diajukan)) / 86400.0)::numeric, 2),
           round(a.lag_hari_diajukan_ke_cair::numeric, 2),
           t.status_terkini,
           t.status_terkini = 'DICAIRKAN',
           a.jumlah_kegagalan > 0,
           t.status_terkini IN ('GAGAL', 'RETUR')
    FROM stg.transaksi_penyaluran t
    JOIN chg ON chg.id_transaksi = t.id_transaksi
    JOIN stg.kartu_keluarga kk    ON kk.id_kk = t.id_kk
    JOIN stg.periode_penyaluran pe ON pe.id_periode = t.id_periode
    JOIN agg a                    ON a.id_transaksi = t.id_transaksi
    JOIN dw.dim_wilayah dw        ON dw.kode_kelurahan_desa = kk.kode_kelurahan_desa
    JOIN dw.dim_program dp        ON dp.id_program = pe.id_program
    JOIN dw.dim_periode dpe       ON dpe.id_periode = t.id_periode
    JOIN dw.dim_kanal dkn         ON dkn.id_kanal = t.id_kanal
    JOIN dw.dim_keluarga dkel     ON dkel.id_kk = t.id_kk
         AND (a.ts_diajukan AT TIME ZONE 'Asia/Jakarta')::date BETWEEN dkel.berlaku_dari AND dkel.berlaku_sampai
    WHERE t.deleted_at IS NULL
    ON CONFLICT (id_transaksi) DO UPDATE SET
        keluarga_key               = EXCLUDED.keluarga_key,
        wilayah_key                = EXCLUDED.wilayah_key,
        program_key                = EXCLUDED.program_key,
        periode_key                = EXCLUDED.periode_key,
        kanal_key                  = EXCLUDED.kanal_key,
        tanggal_diajukan_key       = EXCLUDED.tanggal_diajukan_key,
        tanggal_divalidasi_key     = EXCLUDED.tanggal_divalidasi_key,
        tanggal_diproses_kanal_key = EXCLUDED.tanggal_diproses_kanal_key,
        tanggal_tersalur_key       = EXCLUDED.tanggal_tersalur_key,
        tanggal_cair_key           = EXCLUDED.tanggal_cair_key,
        tanggal_retur_key          = EXCLUDED.tanggal_retur_key,
        nominal_bantuan            = EXCLUDED.nominal_bantuan,
        nominal_dicairkan          = EXCLUDED.nominal_dicairkan,
        jumlah_kegagalan           = EXCLUDED.jumlah_kegagalan,
        jumlah_perubahan_status    = EXCLUDED.jumlah_perubahan_status,
        lag_hari_diajukan_ke_tersalur = EXCLUDED.lag_hari_diajukan_ke_tersalur,
        lag_hari_diajukan_ke_cair  = EXCLUDED.lag_hari_diajukan_ke_cair,
        status_terkini             = EXCLUDED.status_terkini,
        is_dicairkan               = EXCLUDED.is_dicairkan,
        is_pernah_gagal            = EXCLUDED.is_pernah_gagal,
        is_gagal_atau_retur_final  = EXCLUDED.is_gagal_atau_retur_final,
        etl_loaded_at              = now();
END $$;

CREATE OR REPLACE PROCEDURE dw.sp_load_fact_status_event_inc(p_run_id bigint)
LANGUAGE plpgsql
SET search_path = dw, stg, public
AS $$
BEGIN
    INSERT INTO dw.fact_status_event (
        id_log, id_transaksi, tanggal_key, waktu_perubahan, wilayah_key,
        program_key, periode_key, kanal_key, alasan_key, status_asal,
        status_baru, sumber_perubahan, is_kegagalan, is_retur
    )
    SELECT l.id_log, l.id_transaksi, dw.fn_date_key_ts(l.waktu_perubahan), l.waktu_perubahan,
           dw.wilayah_key, dp.program_key, dpe.periode_key, dkn.kanal_key, da.alasan_key,
           l.status_asal, l.status_baru, l.sumber_perubahan,
           l.status_baru = 'GAGAL', l.status_baru = 'RETUR'
    FROM stg.log_status_penyaluran l
    JOIN stg.transaksi_penyaluran t  ON t.id_transaksi = l.id_transaksi
    JOIN stg.kartu_keluarga kk       ON kk.id_kk = t.id_kk
    JOIN stg.periode_penyaluran pe   ON pe.id_periode = t.id_periode
    JOIN dw.dim_wilayah dw           ON dw.kode_kelurahan_desa = kk.kode_kelurahan_desa
    JOIN dw.dim_program dp           ON dp.id_program = pe.id_program
    JOIN dw.dim_periode dpe          ON dpe.id_periode = t.id_periode
    JOIN dw.dim_kanal dkn            ON dkn.id_kanal = t.id_kanal
    JOIN dw.dim_alasan da            ON da.kode_alasan = COALESCE(l.kode_alasan, 'TIDAK_ADA')
    WHERE l._batch_id = p_run_id
    ON CONFLICT (id_log) DO NOTHING;
END $$;

CREATE OR REPLACE PROCEDURE dw.sp_load_fact_verifikasi_inc(p_run_id bigint)
LANGUAGE plpgsql
SET search_path = dw, stg, public
AS $$
BEGIN
    DELETE FROM dw.fact_verifikasi f
    USING stg.hasil_verifikasi_kelayakan v
    WHERE f.id_verifikasi = v.id_verifikasi
      AND v._batch_id = p_run_id
      AND v.deleted_at IS NOT NULL;

    INSERT INTO dw.fact_verifikasi (
        id_verifikasi, keluarga_key, wilayah_key, program_key, periode_key,
        petugas_key, tanggal_survei_key, status_hasil, metode_survei,
        is_layak, is_tidak_layak, is_menerima_bantuan
    )
    SELECT v.id_verifikasi, dkel.keluarga_key, dw.wilayah_key, dp.program_key, dpe.periode_key,
           dpt.petugas_key, dw.fn_date_key_d(v.tanggal_survei), v.status_hasil, v.metode_survei,
           v.status_hasil = 'LAYAK',
           v.status_hasil <> 'LAYAK',
           EXISTS (
               SELECT 1 FROM stg.transaksi_penyaluran t
               WHERE t.id_kk = v.id_kk
                 AND t.id_periode = v.id_periode
                 AND t.status_terkini = 'DICAIRKAN'
                 AND t.deleted_at IS NULL
           )
    FROM stg.hasil_verifikasi_kelayakan v
    JOIN stg.fn_verifikasi_berubah(p_run_id) AS chg(id_verifikasi) ON chg.id_verifikasi = v.id_verifikasi
    JOIN stg.kartu_keluarga kk       ON kk.id_kk = v.id_kk
    JOIN stg.periode_penyaluran pe   ON pe.id_periode = v.id_periode
    JOIN dw.dim_wilayah dw           ON dw.kode_kelurahan_desa = kk.kode_kelurahan_desa
    JOIN dw.dim_program dp           ON dp.id_program = pe.id_program
    JOIN dw.dim_periode dpe          ON dpe.id_periode = v.id_periode
    JOIN dw.dim_petugas dpt          ON dpt.id_petugas = v.id_petugas
    JOIN dw.dim_keluarga dkel        ON dkel.id_kk = v.id_kk
         AND v.tanggal_survei BETWEEN dkel.berlaku_dari AND dkel.berlaku_sampai
    WHERE v.deleted_at IS NULL
    ON CONFLICT (id_verifikasi) DO UPDATE SET
        keluarga_key        = EXCLUDED.keluarga_key,
        wilayah_key         = EXCLUDED.wilayah_key,
        program_key         = EXCLUDED.program_key,
        periode_key         = EXCLUDED.periode_key,
        petugas_key         = EXCLUDED.petugas_key,
        tanggal_survei_key  = EXCLUDED.tanggal_survei_key,
        status_hasil        = EXCLUDED.status_hasil,
        metode_survei       = EXCLUDED.metode_survei,
        is_layak            = EXCLUDED.is_layak,
        is_tidak_layak      = EXCLUDED.is_tidak_layak,
        is_menerima_bantuan = EXCLUDED.is_menerima_bantuan,
        etl_loaded_at       = now();
END $$;

-- ---------------------------------------------------------------------
-- 6. ATURAN DQ TAHAP STG (G01..G06) & PENYELARASAN SOFT DELETE SUMBER
-- ---------------------------------------------------------------------
INSERT INTO etl.dq_rule (kode_aturan, tahap, dimensi_dq, severity, tabel_target, deskripsi, sql_pelanggaran) VALUES
('S04','SUMBER','KONSISTENSI','KRITIS','transaksi_penyaluran','Transaksi tanpa verifikasi berstatus LAYAK pada KK x periode yang sama',
 $q$SELECT count(*) FROM bansos.transaksi_penyaluran t WHERE t.deleted_at IS NULL
     AND NOT EXISTS (SELECT 1 FROM bansos.hasil_verifikasi_kelayakan v
                      WHERE v.id_kk = t.id_kk AND v.id_periode = t.id_periode
                        AND v.status_hasil = 'LAYAK' AND v.deleted_at IS NULL)$q$),
('S09','SUMBER','VALIDITAS','PERINGATAN','transaksi_penyaluran','Dana dicairkan sebelum periode dimulai',
 $q$SELECT count(*) FROM bansos.transaksi_penyaluran t JOIN bansos.periode_penyaluran p USING (id_periode)
     WHERE t.deleted_at IS NULL AND t.tanggal_cair IS NOT NULL AND t.tanggal_cair < p.tanggal_mulai$q$),
('S10','SUMBER','VALIDITAS','PERINGATAN','hasil_verifikasi_kelayakan','Survei dilakukan setelah periode berakhir',
 $q$SELECT count(*) FROM bansos.hasil_verifikasi_kelayakan v JOIN bansos.periode_penyaluran p USING (id_periode)
     WHERE v.deleted_at IS NULL AND v.tanggal_survei > p.tanggal_selesai$q$),
('S11','SUMBER','KONSISTENSI','PERINGATAN','transaksi_penyaluran','Penerima dengan desil melebihi batas target program (indikasi salah sasaran)',
 $q$SELECT count(*) FROM bansos.transaksi_penyaluran t
     JOIN bansos.kartu_keluarga k USING (id_kk)
     JOIN bansos.periode_penyaluran pe ON pe.id_periode = t.id_periode
     JOIN bansos.program_bansos pr ON pr.id_program = pe.id_program
     WHERE t.deleted_at IS NULL AND k.deleted_at IS NULL
       AND pr.desil_maksimal_target IS NOT NULL AND k.skor_desil_kesejahteraan > pr.desil_maksimal_target$q$),
('G01','STG','REKONSILIASI','KRITIS','stg.kartu_keluarga','Selisih jumlah KK sumber vs staging',
 $q$SELECT abs((SELECT count(*) FROM bansos.kartu_keluarga) - (SELECT count(*) FROM stg.kartu_keluarga))$q$),
('G02','STG','REKONSILIASI','KRITIS','stg.anggota_keluarga','Selisih jumlah anggota keluarga sumber vs staging',
 $q$SELECT abs((SELECT count(*) FROM bansos.anggota_keluarga) - (SELECT count(*) FROM stg.anggota_keluarga))$q$),
('G03','STG','REKONSILIASI','KRITIS','stg.transaksi_penyaluran','Selisih jumlah transaksi sumber vs staging',
 $q$SELECT abs((SELECT count(*) FROM bansos.transaksi_penyaluran) - (SELECT count(*) FROM stg.transaksi_penyaluran))$q$),
('G04','STG','REKONSILIASI','KRITIS','stg.log_status_penyaluran','Selisih jumlah log status sumber vs staging',
 $q$SELECT abs((SELECT count(*) FROM bansos.log_status_penyaluran) - (SELECT count(*) FROM stg.log_status_penyaluran))$q$),
('G05','STG','REKONSILIASI','KRITIS','stg.hasil_verifikasi_kelayakan','Selisih jumlah verifikasi sumber vs staging',
 $q$SELECT abs((SELECT count(*) FROM bansos.hasil_verifikasi_kelayakan) - (SELECT count(*) FROM stg.hasil_verifikasi_kelayakan))$q$),
('G06','STG','KONSISTENSI','KRITIS','stg.transaksi_penyaluran','Total nominal transaksi sumber vs staging berbeda (rupiah)',
 $q$SELECT abs(COALESCE((SELECT sum(nominal_bantuan) FROM bansos.transaksi_penyaluran), 0)
              - COALESCE((SELECT sum(nominal_bantuan) FROM stg.transaksi_penyaluran), 0))::bigint$q$)
ON CONFLICT (kode_aturan) DO UPDATE SET
    tahap           = EXCLUDED.tahap,
    dimensi_dq      = EXCLUDED.dimensi_dq,
    severity        = EXCLUDED.severity,
    tabel_target    = EXCLUDED.tabel_target,
    deskripsi       = EXCLUDED.deskripsi,
    sql_pelanggaran = EXCLUDED.sql_pelanggaran;

-- ---------------------------------------------------------------------
-- 7. PIPELINE V3 (STAGING + INKREMENTAL + ADVISORY LOCK + AUDIT/DQ)
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE etl.run_pipeline(
    p_tanggal_efektif date DEFAULT (now() AT TIME ZONE 'Asia/Jakarta')::date,
    INOUT p_status text DEFAULT NULL,
    INOUT p_run_id bigint DEFAULT NULL)
LANGUAGE plpgsql
SET search_path = etl, stg, dw, public
AS $$
DECLARE
    v_run_id       bigint;
    v_steps        jsonb := '[]'::jsonb;
    v_dq           jsonb := '[]'::jsonb;
    v_def          jsonb;
    s              record;
    r              record;
    v_cnt          bigint;
    v_kritis       text[];
    v_failed       boolean := false;
    v_err          text;
    v_status       text;
    v_in_step      boolean := false;
    v_urutan       int;
    v_nama         text;
    v_target       text;
    v_t0           timestamptz;
    v_before       bigint;
    v_after        bigint;
    v_proc_rows    bigint;
    v_lulus        int;
    v_warn         int;
    v_krit_n       int;
    v_t_run        timestamptz := clock_timestamp();
    v_lock_key     bigint := hashtext('etl.run_pipeline')::bigint;
    v_locked       boolean := false;
BEGIN
    INSERT INTO etl.etl_run_log (tanggal_efektif, status)
    VALUES (p_tanggal_efektif, 'BERJALAN') RETURNING run_id INTO v_run_id;

    v_locked := pg_try_advisory_lock(v_lock_key);
    IF NOT v_locked THEN
        UPDATE etl.etl_run_log SET
            waktu_selesai = clock_timestamp(),
            durasi_detik  = round(extract(epoch FROM (clock_timestamp() - v_t_run))::numeric, 3),
            status        = 'GAGAL',
            pesan_error   = 'Pipeline sedang berjalan di sesi lain (advisory lock aktif)'
        WHERE run_id = v_run_id;
        p_status := 'GAGAL';
        p_run_id := v_run_id;
        RAISE WARNING 'ETL run % GAGAL: advisory lock aktif', v_run_id;
        RETURN;
    END IF;

    v_def := $j$[
      {"urutan":1,"fase":"EXTRACT","nama":"Ekstrak referensi ke staging (full refresh)",
       "target":"stg.wilayah, program_bansos, periode_penyaluran, kanal_penyaluran, ref_alasan_status, petugas_lapangan",
       "cnt":"SELECT (SELECT count(*) FROM stg.wilayah)+(SELECT count(*) FROM stg.program_bansos)+(SELECT count(*) FROM stg.periode_penyaluran)+(SELECT count(*) FROM stg.kanal_penyaluran)+(SELECT count(*) FROM stg.ref_alasan_status)+(SELECT count(*) FROM stg.petugas_lapangan)",
       "proc":"SELECT (SELECT count(*) FROM stg.wilayah WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.program_bansos WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.periode_penyaluran WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.kanal_penyaluran WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.ref_alasan_status WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.petugas_lapangan WHERE _batch_id={RUN})",
       "call":"CALL etl.sp_extract_referensi({RUN})"},
      {"urutan":2,"fase":"EXTRACT","nama":"Ekstrak inkremental 5 tabel utama ke staging",
       "target":"stg.kartu_keluarga, anggota_keluarga, transaksi_penyaluran, log_status_penyaluran, hasil_verifikasi_kelayakan",
       "cnt":"SELECT (SELECT count(*) FROM stg.kartu_keluarga)+(SELECT count(*) FROM stg.anggota_keluarga)+(SELECT count(*) FROM stg.transaksi_penyaluran)+(SELECT count(*) FROM stg.log_status_penyaluran)+(SELECT count(*) FROM stg.hasil_verifikasi_kelayakan)",
       "proc":"SELECT (SELECT count(*) FROM stg.kartu_keluarga WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.anggota_keluarga WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.transaksi_penyaluran WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.log_status_penyaluran WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.hasil_verifikasi_kelayakan WHERE _batch_id={RUN})",
       "call":"CALL etl.sp_extract_inkremental({RUN})"},
      {"urutan":3,"fase":"TRANSFORM","nama":"Muat dim_tanggal",
       "target":"dw.dim_tanggal",
       "cnt":"SELECT count(*) FROM dw.dim_tanggal",
       "proc":null,
       "call":"CALL dw.sp_load_dim_tanggal()"},
      {"urutan":4,"fase":"TRANSFORM","nama":"Muat dimensi referensi dari staging",
       "target":"dw.dim_wilayah, dim_program, dim_periode, dim_kanal, dim_alasan, dim_petugas",
       "cnt":"SELECT (SELECT count(*) FROM dw.dim_wilayah)+(SELECT count(*) FROM dw.dim_program)+(SELECT count(*) FROM dw.dim_periode)+(SELECT count(*) FROM dw.dim_kanal)+(SELECT count(*) FROM dw.dim_alasan)+(SELECT count(*) FROM dw.dim_petugas)",
       "proc":"SELECT (SELECT count(*) FROM stg.wilayah WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.program_bansos WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.periode_penyaluran WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.kanal_penyaluran WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.ref_alasan_status WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.petugas_lapangan WHERE _batch_id={RUN})",
       "call":"CALL dw.sp_load_dim_referensi_stg()"},
      {"urutan":5,"fase":"TRANSFORM","nama":"Muat dim_keluarga SCD2 (inkremental)",
       "target":"dw.dim_keluarga",
       "cnt":"SELECT count(*) FROM dw.dim_keluarga",
       "proc":"SELECT count(*) FROM stg.fn_kk_berubah({RUN})",
       "call":"CALL dw.sp_load_dim_keluarga_inc({TGL}, {RUN})"},
      {"urutan":6,"fase":"TRANSFORM","nama":"Muat fact_penyaluran (inkremental)",
       "target":"dw.fact_penyaluran",
       "cnt":"SELECT count(*) FROM dw.fact_penyaluran",
       "proc":"SELECT count(*) FROM stg.fn_tx_berubah({RUN})",
       "call":"CALL dw.sp_load_fact_penyaluran_inc({RUN})"},
      {"urutan":7,"fase":"TRANSFORM","nama":"Muat fact_status_event (inkremental)",
       "target":"dw.fact_status_event",
       "cnt":"SELECT count(*) FROM dw.fact_status_event",
       "proc":"SELECT count(*) FROM stg.log_status_penyaluran WHERE _batch_id={RUN}",
       "call":"CALL dw.sp_load_fact_status_event_inc({RUN})"},
      {"urutan":8,"fase":"TRANSFORM","nama":"Muat fact_verifikasi (inkremental)",
       "target":"dw.fact_verifikasi",
       "cnt":"SELECT count(*) FROM dw.fact_verifikasi",
       "proc":"SELECT count(*) FROM stg.fn_verifikasi_berubah({RUN})",
       "call":"CALL dw.sp_load_fact_verifikasi_inc({RUN})"}
    ]$j$::jsonb;

    -- Seluruh pekerjaan EXTRACT + STG + TRANSFORM + DQ ada di sub-transaksi:
    -- bila error / DQ kritis gagal, perubahan stg, watermark, dan dw dibatalkan.
    BEGIN
        -- [1] DQ SUMBER (OLTP)
        v_kritis := ARRAY[]::text[];
        FOR r IN SELECT rule_id, kode_aturan, severity, sql_pelanggaran
                   FROM etl.dq_rule WHERE is_aktif AND tahap = 'SUMBER' ORDER BY kode_aturan LOOP
            EXECUTE r.sql_pelanggaran INTO v_cnt;
            v_dq := v_dq || jsonb_build_array(jsonb_build_object(
                'rule_id', r.rule_id, 'tahap', 'SUMBER', 'severity', r.severity, 'jumlah', v_cnt,
                'status', CASE WHEN v_cnt = 0 THEN 'LULUS' ELSE 'GAGAL' END, 'waktu', clock_timestamp()));
            IF v_cnt > 0 AND r.severity = 'KRITIS' THEN v_kritis := v_kritis || r.kode_aturan::text; END IF;
        END LOOP;
        IF cardinality(v_kritis) > 0 THEN
            RAISE EXCEPTION 'DQ KRITIS gagal pada data sumber: %', array_to_string(v_kritis, ', ');
        END IF;

        -- [2] FASE EXTRACT (langkah 1..2)
        FOR s IN SELECT value FROM jsonb_array_elements(v_def) WHERE value->>'fase' = 'EXTRACT' LOOP
            v_urutan  := (s.value->>'urutan')::int;
            v_nama    := s.value->>'nama';
            v_target  := s.value->>'target';
            v_t0      := clock_timestamp();
            v_in_step := true;
            EXECUTE s.value->>'cnt' INTO v_before;
            EXECUTE replace(s.value->>'call', '{RUN}', v_run_id::text);
            EXECUTE s.value->>'cnt' INTO v_after;
            EXECUTE replace(s.value->>'proc', '{RUN}', v_run_id::text) INTO v_proc_rows;
            v_in_step := false;
            v_steps := v_steps || jsonb_build_array(jsonb_build_object(
                'urutan', v_urutan, 'nama', v_nama, 'target', v_target, 't0', v_t0, 't1', clock_timestamp(),
                'sebelum', v_before, 'sesudah', v_after, 'diproses', v_proc_rows, 'status', 'OK'));
        END LOOP;

        -- [3] DQ STG (rekonsiliasi sumber vs staging)
        v_kritis := ARRAY[]::text[];
        FOR r IN SELECT rule_id, kode_aturan, severity, sql_pelanggaran
                   FROM etl.dq_rule WHERE is_aktif AND tahap = 'STG' ORDER BY kode_aturan LOOP
            EXECUTE r.sql_pelanggaran INTO v_cnt;
            v_dq := v_dq || jsonb_build_array(jsonb_build_object(
                'rule_id', r.rule_id, 'tahap', 'STG', 'severity', r.severity, 'jumlah', v_cnt,
                'status', CASE WHEN v_cnt = 0 THEN 'LULUS' ELSE 'GAGAL' END, 'waktu', clock_timestamp()));
            IF v_cnt > 0 AND r.severity = 'KRITIS' THEN v_kritis := v_kritis || r.kode_aturan::text; END IF;
        END LOOP;
        IF cardinality(v_kritis) > 0 THEN
            RAISE EXCEPTION 'DQ KRITIS gagal pada staging: %', array_to_string(v_kritis, ', ');
        END IF;

        -- [4] FASE TRANSFORM (langkah 3..8)
        FOR s IN SELECT value FROM jsonb_array_elements(v_def) WHERE value->>'fase' = 'TRANSFORM' LOOP
            v_urutan  := (s.value->>'urutan')::int;
            v_nama    := s.value->>'nama';
            v_target  := s.value->>'target';
            v_t0      := clock_timestamp();
            v_in_step := true;
            EXECUTE s.value->>'cnt' INTO v_before;
            EXECUTE replace(replace(s.value->>'call', '{TGL}', quote_literal(p_tanggal_efektif::text)),
                            '{RUN}', v_run_id::text);
            EXECUTE s.value->>'cnt' INTO v_after;
            IF (s.value->>'proc') IS NULL THEN
                v_proc_rows := v_after - v_before;
            ELSE
                EXECUTE replace(s.value->>'proc', '{RUN}', v_run_id::text) INTO v_proc_rows;
            END IF;
            v_in_step := false;
            v_steps := v_steps || jsonb_build_array(jsonb_build_object(
                'urutan', v_urutan, 'nama', v_nama, 'target', v_target, 't0', v_t0, 't1', clock_timestamp(),
                'sebelum', v_before, 'sesudah', v_after, 'diproses', v_proc_rows, 'status', 'OK'));
        END LOOP;

        -- [5] DQ DW + rekonsiliasi OLTP vs DW
        v_kritis := ARRAY[]::text[];
        FOR r IN SELECT rule_id, kode_aturan, severity, sql_pelanggaran
                   FROM etl.dq_rule WHERE is_aktif AND tahap = 'DW' ORDER BY kode_aturan LOOP
            EXECUTE r.sql_pelanggaran INTO v_cnt;
            v_dq := v_dq || jsonb_build_array(jsonb_build_object(
                'rule_id', r.rule_id, 'tahap', 'DW', 'severity', r.severity, 'jumlah', v_cnt,
                'status', CASE WHEN v_cnt = 0 THEN 'LULUS' ELSE 'GAGAL' END, 'waktu', clock_timestamp()));
            IF v_cnt > 0 AND r.severity = 'KRITIS' THEN v_kritis := v_kritis || r.kode_aturan::text; END IF;
        END LOOP;
        IF cardinality(v_kritis) > 0 THEN
            RAISE EXCEPTION 'DQ KRITIS gagal pada data DW (perubahan stg, watermark & DW dibatalkan): %',
                array_to_string(v_kritis, ', ');
        END IF;

    EXCEPTION WHEN OTHERS THEN
        v_failed := true;
        v_err := SQLERRM;
        IF v_in_step THEN
            v_steps := v_steps || jsonb_build_array(jsonb_build_object(
                'urutan', v_urutan, 'nama', v_nama, 'target', v_target, 't0', v_t0, 't1', clock_timestamp(),
                'sebelum', v_before, 'sesudah', NULL, 'diproses', NULL, 'status', 'GAGAL'));
        END IF;
    END;

    -- [6] Simpan audit log di luar sub-transaksi agar tetap tercatat saat rollback
    INSERT INTO etl.etl_step_log (
        run_id, urutan, nama_langkah, tabel_target, waktu_mulai, waktu_selesai,
        durasi_detik, baris_sebelum, baris_sesudah, baris_ditambah, status, baris_diproses
    )
    SELECT v_run_id, (e->>'urutan')::smallint, e->>'nama', e->>'target',
           (e->>'t0')::timestamptz, (e->>'t1')::timestamptz,
           round(extract(epoch FROM ((e->>'t1')::timestamptz - (e->>'t0')::timestamptz))::numeric, 3),
           (e->>'sebelum')::bigint, (e->>'sesudah')::bigint,
           (e->>'sesudah')::bigint - (e->>'sebelum')::bigint, e->>'status',
           (e->>'diproses')::bigint
    FROM jsonb_array_elements(v_steps) e;

    INSERT INTO etl.dq_result (run_id, rule_id, tahap, severity, jumlah_pelanggaran, status, waktu_cek)
    SELECT v_run_id, (e->>'rule_id')::int, e->>'tahap', e->>'severity', (e->>'jumlah')::bigint,
           e->>'status', (e->>'waktu')::timestamptz
    FROM jsonb_array_elements(v_dq) e;

    SELECT count(*) FILTER (WHERE e->>'status' = 'LULUS'),
           count(*) FILTER (WHERE e->>'status' = 'GAGAL' AND e->>'severity' = 'PERINGATAN'),
           count(*) FILTER (WHERE e->>'status' = 'GAGAL' AND e->>'severity' = 'KRITIS')
      INTO v_lulus, v_warn, v_krit_n
      FROM jsonb_array_elements(v_dq) e;

    v_status := CASE WHEN v_failed THEN 'GAGAL'
                     WHEN v_warn > 0 THEN 'SUKSES_PERINGATAN'
                     ELSE 'SUKSES' END;

    UPDATE etl.etl_run_log SET
        waktu_selesai          = clock_timestamp(),
        durasi_detik           = round(extract(epoch FROM (clock_timestamp() - v_t_run))::numeric, 3),
        status                 = v_status,
        jumlah_dq_lulus        = v_lulus,
        jumlah_dq_peringatan   = v_warn,
        jumlah_dq_gagal_kritis = v_krit_n,
        pesan_error            = v_err
    WHERE run_id = v_run_id;

    IF v_locked THEN
        PERFORM pg_advisory_unlock(v_lock_key);
    END IF;

    IF v_failed THEN
        RAISE WARNING 'ETL run % GAGAL: %', v_run_id, v_err;
    ELSE
        RAISE NOTICE 'ETL run % selesai: % (DQ lulus=%, peringatan=%)', v_run_id, v_status, v_lulus, v_warn;
    END IF;

    p_status := v_status;
    p_run_id := v_run_id;
END $$;
