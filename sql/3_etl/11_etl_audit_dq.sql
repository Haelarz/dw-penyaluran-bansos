-- =====================================================================
--  AUDIT ETL + DATA QUALITY (schema etl)            PostgreSQL 14+
--  Prasyarat: 01..07 sudah dijalankan.
--
--  Alur etl.run_pipeline():
--    [1] Pemeriksaan DQ data SUMBER (OLTP)   -> KRITIS gagal = pipeline berhenti, DW tidak disentuh
--    [2] Langkah ETL berurutan (dimensi -> fakta), tiap langkah dicatat (waktu, jumlah baris)
--    [3] Pemeriksaan DQ data DW + rekonsiliasi -> KRITIS gagal = SEMUA perubahan di DW dibatalkan (rollback)
--    [4] Catatan run, langkah, dan hasil DQ SELALU tersimpan (juga saat gagal)
--  Severity:  KRITIS = menghentikan pipeline | PERINGATAN = dicatat, pipeline lanjut
--  Pemakaian:  CALL etl.run_pipeline();                       -- tanggal efektif SCD2 = hari ini
--              CALL etl.run_pipeline(DATE '2026-12-10');
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS etl;

-- ---------------------------------------------------------------------
-- 1. TABEL AUDIT
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS etl.etl_run_log (
    run_id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline               VARCHAR(50)  NOT NULL DEFAULT 'bansos_oltp_to_dw',
    waktu_mulai            TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp(),
    waktu_selesai          TIMESTAMPTZ,
    durasi_detik           NUMERIC(10,3),
    tanggal_efektif        DATE,
    status                 VARCHAR(20)  NOT NULL,
    jumlah_dq_lulus        INTEGER,
    jumlah_dq_peringatan   INTEGER,
    jumlah_dq_gagal_kritis INTEGER,
    pesan_error            TEXT,
    dipicu_oleh            VARCHAR(63)  NOT NULL DEFAULT current_user,
    CONSTRAINT ck_run_status CHECK (status IN ('BERJALAN', 'SUKSES', 'SUKSES_PERINGATAN', 'GAGAL'))
);

CREATE TABLE IF NOT EXISTS etl.etl_step_log (
    step_id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id         BIGINT       NOT NULL REFERENCES etl.etl_run_log (run_id) ON DELETE RESTRICT,
    urutan         SMALLINT     NOT NULL,
    nama_langkah   VARCHAR(80)  NOT NULL,
    tabel_target   VARCHAR(120) NOT NULL,
    waktu_mulai    TIMESTAMPTZ  NOT NULL,
    waktu_selesai  TIMESTAMPTZ  NOT NULL,
    durasi_detik   NUMERIC(10,3) NOT NULL,
    baris_sebelum  BIGINT,
    baris_sesudah  BIGINT,
    baris_ditambah BIGINT,
    status         VARCHAR(10)  NOT NULL,
    CONSTRAINT ck_step_status CHECK (status IN ('OK', 'GAGAL')),
    CONSTRAINT ux_step_run UNIQUE (run_id, urutan)
);

-- ---------------------------------------------------------------------
-- 2. ATURAN & HASIL DATA QUALITY
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS etl.dq_rule (
    rule_id         INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kode_aturan     VARCHAR(10)  NOT NULL UNIQUE,
    tahap           VARCHAR(10)  NOT NULL,
    dimensi_dq      VARCHAR(20)  NOT NULL,
    severity        VARCHAR(10)  NOT NULL,
    tabel_target    VARCHAR(60)  NOT NULL,
    deskripsi       VARCHAR(255) NOT NULL,
    sql_pelanggaran TEXT         NOT NULL,       -- SELECT yang mengembalikan 1 angka = jumlah pelanggaran
    is_aktif        BOOLEAN      NOT NULL DEFAULT TRUE,
    CONSTRAINT ck_dq_tahap    CHECK (tahap IN ('SUMBER', 'DW')),
    CONSTRAINT ck_dq_dimensi  CHECK (dimensi_dq IN ('KELENGKAPAN', 'KEUNIKAN', 'KONSISTENSI', 'VALIDITAS', 'REKONSILIASI')),
    CONSTRAINT ck_dq_severity CHECK (severity IN ('KRITIS', 'PERINGATAN'))
);

CREATE TABLE IF NOT EXISTS etl.dq_result (
    result_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id             BIGINT      NOT NULL REFERENCES etl.etl_run_log (run_id) ON DELETE RESTRICT,
    rule_id            INTEGER     NOT NULL REFERENCES etl.dq_rule (rule_id) ON DELETE RESTRICT,
    tahap              VARCHAR(10) NOT NULL,
    severity           VARCHAR(10) NOT NULL,
    jumlah_pelanggaran BIGINT      NOT NULL,
    status             VARCHAR(10) NOT NULL,
    waktu_cek          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT ck_dqr_status CHECK (status IN ('LULUS', 'GAGAL')),
    CONSTRAINT ux_dqr UNIQUE (run_id, rule_id)
);
CREATE INDEX IF NOT EXISTS ix_dq_result_rule ON etl.dq_result (rule_id);

-- Katalog aturan (idempotent: aman dijalankan ulang)
INSERT INTO etl.dq_rule (kode_aturan, tahap, dimensi_dq, severity, tabel_target, deskripsi, sql_pelanggaran) VALUES
-- ---- SUMBER (OLTP) ----
('S01','SUMBER','KELENGKAPAN','KRITIS','transaksi_penyaluran','Transaksi tanpa log status',
 $q$SELECT count(*) FROM bansos.transaksi_penyaluran t WHERE t.deleted_at IS NULL
     AND NOT EXISTS (SELECT 1 FROM bansos.log_status_penyaluran l WHERE l.id_transaksi = t.id_transaksi)$q$),
('S02','SUMBER','KELENGKAPAN','KRITIS','transaksi_penyaluran','Transaksi tanpa rincian komponen',
 $q$SELECT count(*) FROM bansos.transaksi_penyaluran t WHERE t.deleted_at IS NULL
     AND NOT EXISTS (SELECT 1 FROM bansos.detail_komponen_transaksi d WHERE d.id_transaksi = t.id_transaksi AND d.deleted_at IS NULL)$q$),
('S03','SUMBER','KONSISTENSI','KRITIS','transaksi_penyaluran','Nominal transaksi tidak sama dengan total rincian komponen',
 $q$SELECT count(*) FROM bansos.transaksi_penyaluran t WHERE t.deleted_at IS NULL
     AND t.nominal_bantuan <> COALESCE((SELECT sum(d.nominal_komponen) FROM bansos.detail_komponen_transaksi d
                                         WHERE d.id_transaksi = t.id_transaksi AND d.deleted_at IS NULL), 0)$q$),
('S04','SUMBER','KONSISTENSI','KRITIS','transaksi_penyaluran','Transaksi tanpa verifikasi berstatus LAYAK pada KK x periode yang sama',
 $q$SELECT count(*) FROM bansos.transaksi_penyaluran t WHERE t.deleted_at IS NULL
     AND NOT EXISTS (SELECT 1 FROM bansos.hasil_verifikasi_kelayakan v
                      WHERE v.id_kk = t.id_kk AND v.id_periode = t.id_periode
                        AND v.status_hasil = 'LAYAK' AND v.deleted_at IS NULL)$q$),
('S05','SUMBER','KEUNIKAN','KRITIS','anggota_keluarga','NIK ganda (satu NIK pada lebih dari satu baris)',
 $q$SELECT count(*) FROM (SELECT nik FROM bansos.anggota_keluarga GROUP BY nik HAVING count(*) > 1) x$q$),
('S06','SUMBER','KELENGKAPAN','PERINGATAN','kartu_keluarga','KK tanpa anggota aktif',
 $q$SELECT count(*) FROM bansos.kartu_keluarga k WHERE k.deleted_at IS NULL
     AND NOT EXISTS (SELECT 1 FROM bansos.anggota_keluarga a WHERE a.id_kk = k.id_kk AND a.deleted_at IS NULL)$q$),
('S07','SUMBER','KELENGKAPAN','PERINGATAN','kartu_keluarga','KK tanpa kepala keluarga aktif',
 $q$SELECT count(*) FROM bansos.kartu_keluarga k WHERE k.deleted_at IS NULL
     AND NOT EXISTS (SELECT 1 FROM bansos.anggota_keluarga a WHERE a.id_kk = k.id_kk AND a.is_kepala_keluarga AND a.deleted_at IS NULL)$q$),
('S08','SUMBER','VALIDITAS','PERINGATAN','anggota_keluarga','Tanggal lahir di masa depan',
 $q$SELECT count(*) FROM bansos.anggota_keluarga WHERE tanggal_lahir > current_date$q$),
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
-- ---- DW ----
('D01','DW','REKONSILIASI','KRITIS','fact_penyaluran','Selisih jumlah transaksi OLTP vs DW',
 $q$SELECT abs((SELECT count(*) FROM bansos.transaksi_penyaluran WHERE deleted_at IS NULL) - (SELECT count(*) FROM dw.fact_penyaluran))$q$),
('D02','DW','REKONSILIASI','KRITIS','fact_status_event','Selisih jumlah log status OLTP vs DW',
 $q$SELECT abs((SELECT count(*) FROM bansos.log_status_penyaluran) - (SELECT count(*) FROM dw.fact_status_event))$q$),
('D03','DW','REKONSILIASI','KRITIS','fact_verifikasi','Selisih jumlah verifikasi OLTP vs DW',
 $q$SELECT abs((SELECT count(*) FROM bansos.hasil_verifikasi_kelayakan WHERE deleted_at IS NULL) - (SELECT count(*) FROM dw.fact_verifikasi))$q$),
('D04','DW','REKONSILIASI','KRITIS','fact_penyaluran','Selisih total nominal bantuan OLTP vs DW (rupiah)',
 $q$SELECT abs(COALESCE((SELECT sum(nominal_bantuan) FROM bansos.transaksi_penyaluran WHERE deleted_at IS NULL), 0)
              - COALESCE((SELECT sum(nominal_bantuan) FROM dw.fact_penyaluran), 0))::bigint$q$),
('D05','DW','REKONSILIASI','KRITIS','fact_penyaluran','Selisih total nominal dicairkan OLTP vs DW (rupiah)',
 $q$SELECT abs(COALESCE((SELECT sum(nominal_bantuan) FROM bansos.transaksi_penyaluran WHERE status_terkini = 'DICAIRKAN' AND deleted_at IS NULL), 0)
              - COALESCE((SELECT sum(nominal_dicairkan) FROM dw.fact_penyaluran), 0))::bigint$q$),
('D06','DW','KONSISTENSI','KRITIS','dim_keluarga','KK yang tidak memiliki tepat satu versi aktif (SCD2)',
 $q$SELECT count(*) FROM (SELECT k.id_kk FROM bansos.kartu_keluarga k
      LEFT JOIN dw.dim_keluarga d ON d.id_kk = k.id_kk AND d.is_current
      GROUP BY k.id_kk HAVING count(d.keluarga_key) <> 1) x$q$),
('D07','DW','KONSISTENSI','KRITIS','dim_keluarga','Versi SCD2 yang rentang waktunya tumpang tindih',
 $q$SELECT count(*) FROM dw.dim_keluarga a JOIN dw.dim_keluarga b
      ON a.id_kk = b.id_kk AND a.keluarga_key < b.keluarga_key
     AND a.berlaku_dari <= b.berlaku_sampai AND b.berlaku_dari <= a.berlaku_sampai$q$),
('D08','DW','KELENGKAPAN','PERINGATAN','fact_penyaluran','Transaksi dicairkan tetapi tanggal cair kosong (sentinel)',
 $q$SELECT count(*) FROM dw.fact_penyaluran WHERE is_dicairkan AND tanggal_cair_key = 99991231$q$),
('D09','DW','VALIDITAS','PERINGATAN','fact_penyaluran','Lama pengajuan sampai cair bernilai negatif',
 $q$SELECT count(*) FROM dw.fact_penyaluran WHERE lag_hari_diajukan_ke_cair < 0$q$),
('D10','DW','KONSISTENSI','PERINGATAN','fact_penyaluran','Milestone tanggal tidak berurutan (validasi/cair lebih awal dari pengajuan)',
 $q$SELECT count(*) FROM dw.fact_penyaluran
     WHERE tanggal_divalidasi_key < tanggal_diajukan_key
        OR (tanggal_cair_key <> 99991231 AND tanggal_cair_key < tanggal_diajukan_key)$q$)
ON CONFLICT (kode_aturan) DO UPDATE SET
    tahap = EXCLUDED.tahap, dimensi_dq = EXCLUDED.dimensi_dq, severity = EXCLUDED.severity,
    tabel_target = EXCLUDED.tabel_target, deskripsi = EXCLUDED.deskripsi,
    sql_pelanggaran = EXCLUDED.sql_pelanggaran;

-- ---------------------------------------------------------------------
-- 3. PIPELINE TERAUDIT
-- ---------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE etl.run_pipeline(
    p_tanggal_efektif date DEFAULT current_date,
    INOUT p_status text DEFAULT NULL,
    INOUT p_run_id bigint DEFAULT NULL)
LANGUAGE plpgsql
SET search_path = etl, dw, public
AS $$
DECLARE
    v_run_id    bigint;
    v_steps     jsonb := '[]'::jsonb;
    v_dq        jsonb := '[]'::jsonb;
    v_def       jsonb;
    s           record;
    r           record;
    v_cnt       bigint;
    v_kritis    text[];
    v_failed    boolean := false;
    v_err       text;
    v_status    text;
    v_in_step   boolean := false;
    v_urutan    int;
    v_nama      text;
    v_target    text;
    v_t0        timestamptz;
    v_before    bigint;
    v_after     bigint;
    v_lulus     int;
    v_warn      int;
    v_krit_n    int;
    v_t_run     timestamptz := clock_timestamp();
BEGIN
    INSERT INTO etl_run_log (tanggal_efektif, status)
    VALUES (p_tanggal_efektif, 'BERJALAN') RETURNING run_id INTO v_run_id;

    v_def := $j$[
      {"urutan":1,"nama":"Muat dim_tanggal","target":"dw.dim_tanggal",
       "cnt":"SELECT count(*) FROM dw.dim_tanggal","call":"CALL dw.sp_load_dim_tanggal()"},
      {"urutan":2,"nama":"Muat dimensi referensi","target":"dw.dim_wilayah, dim_program, dim_periode, dim_kanal, dim_alasan, dim_petugas",
       "cnt":"SELECT (SELECT count(*) FROM dw.dim_wilayah)+(SELECT count(*) FROM dw.dim_program)+(SELECT count(*) FROM dw.dim_periode)+(SELECT count(*) FROM dw.dim_kanal)+(SELECT count(*) FROM dw.dim_alasan)+(SELECT count(*) FROM dw.dim_petugas)",
       "call":"CALL dw.sp_load_dim_referensi()"},
      {"urutan":3,"nama":"Muat dim_keluarga (SCD Tipe 2)","target":"dw.dim_keluarga",
       "cnt":"SELECT count(*) FROM dw.dim_keluarga","call":"CALL dw.sp_load_dim_keluarga({TGL})"},
      {"urutan":4,"nama":"Muat fact_penyaluran (accumulating snapshot)","target":"dw.fact_penyaluran",
       "cnt":"SELECT count(*) FROM dw.fact_penyaluran","call":"CALL dw.sp_load_fact_penyaluran()"},
      {"urutan":5,"nama":"Muat fact_status_event","target":"dw.fact_status_event",
       "cnt":"SELECT count(*) FROM dw.fact_status_event","call":"CALL dw.sp_load_fact_status_event()"},
      {"urutan":6,"nama":"Muat fact_verifikasi","target":"dw.fact_verifikasi",
       "cnt":"SELECT count(*) FROM dw.fact_verifikasi","call":"CALL dw.sp_load_fact_verifikasi()"}
    ]$j$::jsonb;

    -- Seluruh pekerjaan ETL ada di sub-transaksi: bila error, perubahan DW dibatalkan,
    -- sedangkan variabel v_steps/v_dq tetap ada untuk dicatat di bawah.
    BEGIN
        -- [1] DQ sumber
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

        -- [2] Langkah ETL
        FOR s IN SELECT value FROM jsonb_array_elements(v_def) LOOP
            v_urutan := (s.value->>'urutan')::int;
            v_nama   := s.value->>'nama';
            v_target := s.value->>'target';
            v_t0     := clock_timestamp();
            v_in_step := true;
            EXECUTE s.value->>'cnt' INTO v_before;
            EXECUTE replace(s.value->>'call', '{TGL}', quote_literal(p_tanggal_efektif::text));
            EXECUTE s.value->>'cnt' INTO v_after;
            v_in_step := false;
            v_steps := v_steps || jsonb_build_array(jsonb_build_object(
                'urutan', v_urutan, 'nama', v_nama, 'target', v_target, 't0', v_t0, 't1', clock_timestamp(),
                'sebelum', v_before, 'sesudah', v_after, 'status', 'OK'));
        END LOOP;

        -- [3] DQ DW + rekonsiliasi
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
            RAISE EXCEPTION 'DQ KRITIS gagal pada data DW (perubahan DW dibatalkan): %', array_to_string(v_kritis, ', ');
        END IF;

    EXCEPTION WHEN OTHERS THEN
        v_failed := true;
        v_err := SQLERRM;
        IF v_in_step THEN
            v_steps := v_steps || jsonb_build_array(jsonb_build_object(
                'urutan', v_urutan, 'nama', v_nama, 'target', v_target, 't0', v_t0, 't1', clock_timestamp(),
                'sebelum', v_before, 'sesudah', NULL, 'status', 'GAGAL'));
        END IF;
    END;

    -- [4] Catat langkah & hasil DQ (di luar sub-transaksi, jadi selalu tersimpan)
    INSERT INTO etl_step_log (run_id, urutan, nama_langkah, tabel_target, waktu_mulai, waktu_selesai,
                              durasi_detik, baris_sebelum, baris_sesudah, baris_ditambah, status)
    SELECT v_run_id, (e->>'urutan')::smallint, e->>'nama', e->>'target',
           (e->>'t0')::timestamptz, (e->>'t1')::timestamptz,
           round(extract(epoch FROM ((e->>'t1')::timestamptz - (e->>'t0')::timestamptz))::numeric, 3),
           (e->>'sebelum')::bigint, (e->>'sesudah')::bigint,
           (e->>'sesudah')::bigint - (e->>'sebelum')::bigint, e->>'status'
    FROM jsonb_array_elements(v_steps) e;

    INSERT INTO dq_result (run_id, rule_id, tahap, severity, jumlah_pelanggaran, status, waktu_cek)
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

    UPDATE etl_run_log SET
        waktu_selesai = clock_timestamp(),
        durasi_detik = round(extract(epoch FROM (clock_timestamp() - v_t_run))::numeric, 3),
        status = v_status, jumlah_dq_lulus = v_lulus, jumlah_dq_peringatan = v_warn,
        jumlah_dq_gagal_kritis = v_krit_n, pesan_error = v_err
    WHERE run_id = v_run_id;

    IF v_failed THEN
        RAISE WARNING 'ETL run % GAGAL: %', v_run_id, v_err;
    ELSE
        RAISE NOTICE 'ETL run % selesai: % (DQ lulus=%, peringatan=%)', v_run_id, v_status, v_lulus, v_warn;
    END IF;

    p_status := v_status;
    p_run_id := v_run_id;
END $$;

-- ---------------------------------------------------------------------
-- 4. VIEW PEMANTAUAN (untuk demo / dashboard monitoring ETL)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW etl.vw_riwayat_etl AS
SELECT run_id, waktu_mulai, waktu_selesai, durasi_detik, status, tanggal_efektif,
       jumlah_dq_lulus, jumlah_dq_peringatan, jumlah_dq_gagal_kritis, pesan_error, dipicu_oleh
FROM etl.etl_run_log ORDER BY run_id DESC;

CREATE OR REPLACE VIEW etl.vw_langkah_run_terakhir AS
SELECT l.run_id, l.urutan, l.nama_langkah, l.tabel_target, l.durasi_detik,
       l.baris_sebelum, l.baris_sesudah, l.baris_ditambah, l.status
FROM etl.etl_step_log l
WHERE l.run_id = (SELECT max(run_id) FROM etl.etl_run_log)
ORDER BY l.urutan;

CREATE OR REPLACE VIEW etl.vw_dq_run_terakhir AS
SELECT x.run_id, d.tahap, d.kode_aturan, d.dimensi_dq, d.severity, d.tabel_target, d.deskripsi,
       x.jumlah_pelanggaran, x.status
FROM etl.dq_result x JOIN etl.dq_rule d USING (rule_id)
WHERE x.run_id = (SELECT max(run_id) FROM etl.etl_run_log)
ORDER BY d.tahap DESC, d.kode_aturan;

-- Muat pertama kali lewat pipeline terjadwal:
CALL etl.run_pipeline();
