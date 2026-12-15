-- =====================================================================
--  SUMBER DATA KEDUA (CSV): REFERENSI KEMISKINAN & TARGET WILAYAH (BPS)
--  Prasyarat: 01, 06, 07, 11, dan 12_staging_incremental.sql sudah dijalankan.
--
--  Sumber CSV: data/referensi_bps_wilayah.csv
--    - Kode & nama kabupaten/kota: nyata (Kemendagri/BPS)
--    - Angka estimasi_kk_miskin, persen_kemiskinan, target_cakupan_persen:
--      asumsi/sintetis untuk kebutuhan analisis cakupan divisi Pusdatin.
--
--  Alur:
--    [Python 10_run_etl.py] data/referensi_bps_wilayah.csv
--        -> stg.raw_csv_bps_wilayah (upsert hanya jika _hash_baris berubah)
--        -> etl.sp_extract_csv_bps() -> stg.csv_referensi_bps_wilayah
--        -> DQ STG (G07..G09)
--        -> dw.sp_load_fact_target_wilayah_inc() -> dw.fact_target_wilayah
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. TABEL LANDING & STAGING CSV (schema stg)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS stg.raw_csv_bps_wilayah (
    kode_kabupaten_kota   CHAR(4)       NOT NULL,
    nama_kabupaten_kota   VARCHAR(100)  NOT NULL,
    tahun_data            SMALLINT      NOT NULL,
    estimasi_kk_miskin    INTEGER       NOT NULL,
    persen_kemiskinan     NUMERIC(5,2)  NOT NULL,
    target_cakupan_persen NUMERIC(5,2)  NOT NULL,
    sumber_data           VARCHAR(40)   NOT NULL,
    _hash_baris           CHAR(64)      NOT NULL,
    _sumber_file          VARCHAR(255)  NOT NULL,
    _dimuat_pada          TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (kode_kabupaten_kota, tahun_data)
);

CREATE TABLE IF NOT EXISTS stg.csv_referensi_bps_wilayah (
    kode_kabupaten_kota   CHAR(4)       NOT NULL,
    nama_kabupaten_kota   VARCHAR(100)  NOT NULL,
    tahun_data            SMALLINT      NOT NULL,
    estimasi_kk_miskin    INTEGER       NOT NULL,
    persen_kemiskinan     NUMERIC(5,2)  NOT NULL,
    target_cakupan_persen NUMERIC(5,2)  NOT NULL,
    sumber_data           VARCHAR(40)   NOT NULL,
    _hash_baris           CHAR(64)      NOT NULL,
    _batch_id             BIGINT        NOT NULL,
    _diekstrak_pada       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (kode_kabupaten_kota, tahun_data)
);
CREATE INDEX IF NOT EXISTS ix_stg_csv_bps_batch
    ON stg.csv_referensi_bps_wilayah (_batch_id);

-- ---------------------------------------------------------------------
-- 2. TABEL TARGET WILAYAH DI DW (grain: 1 kabupaten/kota x tahun_data)
--    Dipisah dari dim_wilayah (grain kelurahan/desa) agar estimasi_kk_miskin
--    tidak terhitung ganda saat agregasi.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dw.fact_target_wilayah (
    target_wilayah_key    INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kode_kabupaten_kota   CHAR(4)       NOT NULL,
    nama_kabupaten_kota   VARCHAR(100)  NOT NULL,
    kode_provinsi         CHAR(2)       NOT NULL,
    nama_provinsi         VARCHAR(100)  NOT NULL,
    tahun_data            SMALLINT      NOT NULL,
    estimasi_kk_miskin    INTEGER       NOT NULL,
    persen_kemiskinan     NUMERIC(5,2)  NOT NULL,
    target_cakupan_persen NUMERIC(5,2)  NOT NULL,
    sumber_data           VARCHAR(40)   NOT NULL,
    etl_loaded_at         TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT ux_fact_target_wilayah UNIQUE (kode_kabupaten_kota, tahun_data)
);

-- ---------------------------------------------------------------------
-- 3. PROSEDUR EKSTRAK & LOAD INKREMENTAL CSV
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE etl.sp_extract_csv_bps(p_run_id bigint)
LANGUAGE plpgsql
SET search_path = etl, stg, public
AS $$
DECLARE
    v_now timestamptz := clock_timestamp();
BEGIN
    INSERT INTO stg.csv_referensi_bps_wilayah (
        kode_kabupaten_kota, nama_kabupaten_kota, tahun_data,
        estimasi_kk_miskin, persen_kemiskinan, target_cakupan_persen,
        sumber_data, _hash_baris, _batch_id, _diekstrak_pada
    )
    SELECT r.kode_kabupaten_kota, r.nama_kabupaten_kota, r.tahun_data,
           r.estimasi_kk_miskin, r.persen_kemiskinan, r.target_cakupan_persen,
           r.sumber_data, r._hash_baris, p_run_id, v_now
    FROM stg.raw_csv_bps_wilayah r
    LEFT JOIN stg.csv_referensi_bps_wilayah s
           ON s.kode_kabupaten_kota = r.kode_kabupaten_kota
          AND s.tahun_data = r.tahun_data
    WHERE s.kode_kabupaten_kota IS NULL
       OR s._hash_baris IS DISTINCT FROM r._hash_baris
    ON CONFLICT (kode_kabupaten_kota, tahun_data) DO UPDATE SET
        nama_kabupaten_kota   = EXCLUDED.nama_kabupaten_kota,
        estimasi_kk_miskin    = EXCLUDED.estimasi_kk_miskin,
        persen_kemiskinan     = EXCLUDED.persen_kemiskinan,
        target_cakupan_persen = EXCLUDED.target_cakupan_persen,
        sumber_data           = EXCLUDED.sumber_data,
        _hash_baris           = EXCLUDED._hash_baris,
        _batch_id             = EXCLUDED._batch_id,
        _diekstrak_pada       = EXCLUDED._diekstrak_pada;
END $$;

CREATE OR REPLACE PROCEDURE dw.sp_load_fact_target_wilayah_inc(p_run_id bigint)
LANGUAGE plpgsql
SET search_path = dw, stg, public
AS $$
BEGIN
    WITH wilayah_kab AS (
        SELECT DISTINCT kode_kabupaten_kota, kode_provinsi, nama_provinsi
        FROM dw.dim_wilayah
    )
    INSERT INTO dw.fact_target_wilayah (
        kode_kabupaten_kota, nama_kabupaten_kota, kode_provinsi, nama_provinsi,
        tahun_data, estimasi_kk_miskin, persen_kemiskinan, target_cakupan_persen,
        sumber_data, etl_loaded_at
    )
    SELECT s.kode_kabupaten_kota, s.nama_kabupaten_kota, wk.kode_provinsi, wk.nama_provinsi,
           s.tahun_data, s.estimasi_kk_miskin, s.persen_kemiskinan, s.target_cakupan_persen,
           s.sumber_data, now()
    FROM stg.csv_referensi_bps_wilayah s
    JOIN wilayah_kab wk ON wk.kode_kabupaten_kota = s.kode_kabupaten_kota
    WHERE s._batch_id = p_run_id
    ON CONFLICT (kode_kabupaten_kota, tahun_data) DO UPDATE SET
        nama_kabupaten_kota   = EXCLUDED.nama_kabupaten_kota,
        kode_provinsi         = EXCLUDED.kode_provinsi,
        nama_provinsi         = EXCLUDED.nama_provinsi,
        estimasi_kk_miskin    = EXCLUDED.estimasi_kk_miskin,
        persen_kemiskinan     = EXCLUDED.persen_kemiskinan,
        target_cakupan_persen = EXCLUDED.target_cakupan_persen,
        sumber_data           = EXCLUDED.sumber_data,
        etl_loaded_at         = now();
END $$;

-- ---------------------------------------------------------------------
-- 4. ATURAN DQ UNTUK SUMBER CSV (G07..G09) -> TOTAL 30 ATURAN DQ
-- ---------------------------------------------------------------------
INSERT INTO etl.dq_rule (kode_aturan, tahap, dimensi_dq, severity, tabel_target, deskripsi, sql_pelanggaran) VALUES
('G07','STG','KELENGKAPAN','KRITIS','stg.csv_referensi_bps_wilayah',
 'Kabupaten/kota di stg.wilayah belum memiliki referensi target BPS di CSV',
 $q$SELECT CASE
             WHEN (SELECT count(*) FROM stg.csv_referensi_bps_wilayah) = 0 THEN 1
             ELSE (SELECT count(DISTINCT w.kode_kabupaten_kota)
                   FROM stg.wilayah w
                   WHERE NOT EXISTS (
                       SELECT 1 FROM stg.csv_referensi_bps_wilayah c
                       WHERE c.kode_kabupaten_kota = w.kode_kabupaten_kota
                   ))
         END$q$),
('G08','STG','VALIDITAS','KRITIS','stg.csv_referensi_bps_wilayah',
 'Nilai estimasi KK miskin atau persentase kemiskinan/target CSV di luar batas wajar',
 $q$SELECT count(*) FROM stg.csv_referensi_bps_wilayah
     WHERE estimasi_kk_miskin <= 0
        OR persen_kemiskinan < 0 OR persen_kemiskinan > 100
        OR target_cakupan_persen <= 0 OR target_cakupan_persen > 100$q$),
('G09','STG','KONSISTENSI','PERINGATAN','stg.csv_referensi_bps_wilayah',
 'Tahun data referensi BPS tidak cocok dengan tahun anggaran di periode penyaluran',
 $q$SELECT count(*) FROM stg.csv_referensi_bps_wilayah c
     WHERE NOT EXISTS (
         SELECT 1 FROM stg.periode_penyaluran p WHERE p.tahun_anggaran = c.tahun_data
     )$q$)
ON CONFLICT (kode_aturan) DO UPDATE SET
    tahap           = EXCLUDED.tahap,
    dimensi_dq      = EXCLUDED.dimensi_dq,
    severity        = EXCLUDED.severity,
    tabel_target    = EXCLUDED.tabel_target,
    deskripsi       = EXCLUDED.deskripsi,
    sql_pelanggaran = EXCLUDED.sql_pelanggaran;

-- ---------------------------------------------------------------------
-- 5. PIPELINE V3.1 (MENAMBAH LANGKAH CSV BPS KE etl.run_pipeline)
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
      {"urutan":3,"fase":"EXTRACT","nama":"Ekstrak CSV referensi BPS wilayah (inkremental)",
       "target":"stg.csv_referensi_bps_wilayah",
       "cnt":"SELECT count(*) FROM stg.csv_referensi_bps_wilayah",
       "proc":"SELECT count(*) FROM stg.csv_referensi_bps_wilayah WHERE _batch_id={RUN}",
       "call":"CALL etl.sp_extract_csv_bps({RUN})"},
      {"urutan":4,"fase":"TRANSFORM","nama":"Muat dim_tanggal",
       "target":"dw.dim_tanggal",
       "cnt":"SELECT count(*) FROM dw.dim_tanggal",
       "proc":null,
       "call":"CALL dw.sp_load_dim_tanggal()"},
      {"urutan":5,"fase":"TRANSFORM","nama":"Muat dimensi referensi dari staging",
       "target":"dw.dim_wilayah, dim_program, dim_periode, dim_kanal, dim_alasan, dim_petugas",
       "cnt":"SELECT (SELECT count(*) FROM dw.dim_wilayah)+(SELECT count(*) FROM dw.dim_program)+(SELECT count(*) FROM dw.dim_periode)+(SELECT count(*) FROM dw.dim_kanal)+(SELECT count(*) FROM dw.dim_alasan)+(SELECT count(*) FROM dw.dim_petugas)",
       "proc":"SELECT (SELECT count(*) FROM stg.wilayah WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.program_bansos WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.periode_penyaluran WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.kanal_penyaluran WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.ref_alasan_status WHERE _batch_id={RUN})+(SELECT count(*) FROM stg.petugas_lapangan WHERE _batch_id={RUN})",
       "call":"CALL dw.sp_load_dim_referensi_stg()"},
      {"urutan":6,"fase":"TRANSFORM","nama":"Muat dim_keluarga SCD2 (inkremental)",
       "target":"dw.dim_keluarga",
       "cnt":"SELECT count(*) FROM dw.dim_keluarga",
       "proc":"SELECT count(*) FROM stg.fn_kk_berubah({RUN})",
       "call":"CALL dw.sp_load_dim_keluarga_inc({TGL}, {RUN})"},
      {"urutan":7,"fase":"TRANSFORM","nama":"Muat fact_penyaluran (inkremental)",
       "target":"dw.fact_penyaluran",
       "cnt":"SELECT count(*) FROM dw.fact_penyaluran",
       "proc":"SELECT count(*) FROM stg.fn_tx_berubah({RUN})",
       "call":"CALL dw.sp_load_fact_penyaluran_inc({RUN})"},
      {"urutan":8,"fase":"TRANSFORM","nama":"Muat fact_status_event (inkremental)",
       "target":"dw.fact_status_event",
       "cnt":"SELECT count(*) FROM dw.fact_status_event",
       "proc":"SELECT count(*) FROM stg.log_status_penyaluran WHERE _batch_id={RUN}",
       "call":"CALL dw.sp_load_fact_status_event_inc({RUN})"},
      {"urutan":9,"fase":"TRANSFORM","nama":"Muat fact_verifikasi (inkremental)",
       "target":"dw.fact_verifikasi",
       "cnt":"SELECT count(*) FROM dw.fact_verifikasi",
       "proc":"SELECT count(*) FROM stg.fn_verifikasi_berubah({RUN})",
       "call":"CALL dw.sp_load_fact_verifikasi_inc({RUN})"},
      {"urutan":10,"fase":"TRANSFORM","nama":"Muat fact_target_wilayah CSV BPS (inkremental)",
       "target":"dw.fact_target_wilayah",
       "cnt":"SELECT count(*) FROM dw.fact_target_wilayah",
       "proc":"SELECT count(*) FROM stg.csv_referensi_bps_wilayah WHERE _batch_id={RUN}",
       "call":"CALL dw.sp_load_fact_target_wilayah_inc({RUN})"}
    ]$j$::jsonb;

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

        -- [2] FASE EXTRACT (langkah 1..3)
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

        -- [3] DQ STG (rekonsiliasi OLTP/CSV vs staging)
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

        -- [4] FASE TRANSFORM (langkah 4..10)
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

    -- [6] Simpan audit log di luar sub-transaksi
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
