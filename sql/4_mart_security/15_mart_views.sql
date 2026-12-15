-- =====================================================================
--  DATA MART & KPI LAYER (schema mart)
--  Prasyarat: 01..14 sudah dijalankan dan pipeline etl.run_pipeline() sudah terisi.
--
--  Tujuan:
--    - Menyediakan tabel target KPI (`mart.kpi_target`) dan view analitik
--      siap pakai untuk Dashboard Metabase (4 panel + KPI per divisi).
--    - Memisahkan lapisan konsumsi BI dari OLTP (`bansos`) & control (`etl`).
--
--  CATATAN REAL VS ASUMSI:
--    Target KPI pada `mart.kpi_target` merupakan usulan/asumsi rancangan
--    (ditandai sumber_target = 'ASUMSI_USULAN') dan perlu divalidasi oleh
--    pemangku kepentingan / dosen pengampu.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS mart;

-- ---------------------------------------------------------------------
-- 1. TABEL TARGET KPI PER DIVISI
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.kpi_target (
    kode_kpi      VARCHAR(20)   PRIMARY KEY,
    divisi        VARCHAR(40)   NOT NULL,
    pemilik_data  VARCHAR(80)   NOT NULL,
    nama_kpi      VARCHAR(120)  NOT NULL,
    target_nilai  NUMERIC(10,2) NOT NULL,
    operator_uji  VARCHAR(2)    NOT NULL,
    satuan        VARCHAR(20)   NOT NULL,
    sumber_target VARCHAR(30)   NOT NULL DEFAULT 'ASUMSI_USULAN',
    keterangan    TEXT,
    CONSTRAINT ck_kpi_op CHECK (operator_uji IN ('>=', '<='))
);

INSERT INTO mart.kpi_target (kode_kpi, divisi, pemilik_data, nama_kpi, target_nilai, operator_uji, satuan, keterangan) VALUES
('KPI_PEN_01', 'Penyaluran', 'Kepala Seksi Penyaluran', 'Persentase Transaksi Cair', 95.00, '>=', '%',
 'Proporsi transaksi berstatus akhir DICAIRKAN terhadap total transaksi.'),
('KPI_PEN_02', 'Penyaluran', 'Kepala Seksi Penyaluran', 'Persentase Gagal atau Retur Final', 5.00, '<=', '%',
 'Proporsi transaksi berstatus akhir GAGAL atau RETUR.'),
('KPI_PEN_03', 'Penyaluran', 'Kepala Seksi Penyaluran', 'Rata-rata Lama Pengajuan ke Cair', 14.00, '<=', 'hari',
 'Rata-rata selisih hari dari DIAJUKAN sampai DICAIRKAN.'),
('KPI_ANG_01', 'Anggaran', 'Kepala Subbagian Anggaran', 'Persentase Serapan Anggaran (Pagu)', 95.00, '>=', '%',
 'Total nominal dicairkan dibagi total pagu anggaran seluruh periode.'),
('KPI_ANG_02', 'Anggaran', 'Kepala Subbagian Anggaran', 'Persentase Realisasi Kuota KPM', 95.00, '>=', '%',
 'Total transaksi tersalur/diajukan dibanding total kuota KPM periode.'),
('KPI_VER_01', 'Verifikasi Lapangan', 'Koordinator Pendamping / Verifikator', 'Persentase KK Layak Hasil Survei', 85.00, '>=', '%',
 'Proporsi hasil verifikasi berstatus LAYAK.'),
('KPI_VER_02', 'Verifikasi Lapangan', 'Koordinator Pendamping / Verifikator', 'Persentase KK Tidak Layak Mampu', 10.00, '<=', '%',
 'Proporsi verifikasi dengan status TIDAK_LAYAK_MAMPU (monitoring eksklusi).'),
('KPI_PUS_01', 'Pusdatin (DTKS)', 'Kepala Bidang Data (Pusdatin)', 'Ketepatan Sasaran (Penerima Desil 1-4)', 90.00, '>=', '%',
 'Proporsi transaksi cair yang diterima KK dengan skor desil 1-4.'),
('KPI_PUS_02', 'Pusdatin (DTKS)', 'Kepala Bidang Data (Pusdatin)', 'Cakupan KK Desil 1-4 Terdaftar yang Menerima', 80.00, '>=', '%',
 'Proporsi KK desil 1-4 di DW yang pernah menerima pencairan bantuan.')
ON CONFLICT (kode_kpi) DO UPDATE SET
    divisi        = EXCLUDED.divisi,
    pemilik_data  = EXCLUDED.pemilik_data,
    nama_kpi      = EXCLUDED.nama_kpi,
    target_nilai  = EXCLUDED.target_nilai,
    operator_uji  = EXCLUDED.operator_uji,
    satuan        = EXCLUDED.satuan,
    keterangan    = EXCLUDED.keterangan;

-- ---------------------------------------------------------------------
-- 2. VIEW KARTU KPI UTAMA (RINGKASAN EKSEKUTIF)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.vw_ringkasan_kpi_utama AS
SELECT
    count(*)                                                          AS total_transaksi,
    count(*) FILTER (WHERE f.is_dicairkan)                            AS total_transaksi_cair,
    count(DISTINCT dk.id_kk) FILTER (WHERE f.is_dicairkan)            AS total_kk_penerima_unik,
    COALESCE(sum(f.nominal_bantuan), 0)                               AS total_nominal_bantuan,
    COALESCE(sum(f.nominal_dicairkan), 0)                             AS total_dana_dicairkan,
    round(100.0 * count(*) FILTER (WHERE f.is_dicairkan) / NULLIF(count(*), 0), 2)
                                                                      AS persen_transaksi_cair,
    round(100.0 * count(*) FILTER (WHERE f.is_pernah_gagal) / NULLIF(count(*), 0), 2)
                                                                      AS persen_pernah_gagal,
    round(100.0 * count(*) FILTER (WHERE f.is_gagal_atau_retur_final) / NULLIF(count(*), 0), 2)
                                                                      AS persen_gagal_final,
    round(avg(f.lag_hari_diajukan_ke_cair) FILTER (WHERE f.is_dicairkan), 2)
                                                                      AS rata_rata_hari_ke_cair
FROM dw.fact_penyaluran f
JOIN dw.dim_keluarga dk ON dk.keluarga_key = f.keluarga_key;

-- ---------------------------------------------------------------------
-- 3. VIEW PANEL 1: TREN DANA TERSALUR PER BULAN x WILAYAH x PROGRAM x KANAL
--    (Menjawab Kebutuhan Bisnis Q1 + mendukung filter global Metabase)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.vw_panel_1_tren_penyaluran AS
SELECT
    dt.tanggal                      AS tanggal_cair,
    dt.tahun,
    dt.bulan,
    dt.nama_bulan,
    dt.tahun_bulan,
    w.kode_provinsi,
    w.nama_provinsi,
    w.kode_kabupaten_kota,
    w.nama_kabupaten_kota,
    w.kode_kecamatan,
    w.nama_kecamatan,
    p.kode_program,
    p.nama_program,
    k.kode_kanal,
    k.nama_kanal,
    k.jenis_kanal,
    count(*)                        AS jumlah_transaksi_cair,
    count(DISTINCT dk.id_kk)        AS jumlah_kk_unik,
    sum(f.nominal_dicairkan)        AS total_dana_tersalur
FROM dw.fact_penyaluran f
JOIN dw.dim_tanggal dt  ON dt.date_key = f.tanggal_cair_key
JOIN dw.dim_wilayah w   ON w.wilayah_key = f.wilayah_key
JOIN dw.dim_program p   ON p.program_key = f.program_key
JOIN dw.dim_kanal k     ON k.kanal_key = f.kanal_key
JOIN dw.dim_keluarga dk ON dk.keluarga_key = f.keluarga_key
WHERE f.is_dicairkan
GROUP BY
    dt.tanggal, dt.tahun, dt.bulan, dt.nama_bulan, dt.tahun_bulan,
    w.kode_provinsi, w.nama_provinsi, w.kode_kabupaten_kota, w.nama_kabupaten_kota,
    w.kode_kecamatan, w.nama_kecamatan,
    p.kode_program, p.nama_program,
    k.kode_kanal, k.nama_kanal, k.jenis_kanal;

-- ---------------------------------------------------------------------
-- 4. VIEW PANEL 2: KEGAGALAN PER KANAL & ALASAN KEGAGALAN TERBANYAK
--    (Menjawab Kebutuhan Bisnis Q2)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.vw_panel_2_kegagalan_kanal AS
WITH tx AS (
    SELECT
        k.kanal_key,
        k.kode_kanal,
        k.nama_kanal,
        k.jenis_kanal,
        count(*)                                            AS total_transaksi,
        count(*) FILTER (WHERE f.is_pernah_gagal)           AS transaksi_pernah_gagal,
        count(*) FILTER (WHERE f.is_gagal_atau_retur_final) AS transaksi_gagal_final
    FROM dw.fact_penyaluran f
    JOIN dw.dim_kanal k ON k.kanal_key = f.kanal_key
    GROUP BY k.kanal_key, k.kode_kanal, k.nama_kanal, k.jenis_kanal
), alasan AS (
    SELECT
        e.kanal_key,
        a.kode_alasan,
        a.deskripsi,
        count(*) AS jumlah_kejadian,
        row_number() OVER (PARTITION BY e.kanal_key ORDER BY count(*) DESC, a.kode_alasan) AS rn
    FROM dw.fact_status_event e
    JOIN dw.dim_alasan a ON a.alasan_key = e.alasan_key
    WHERE e.is_kegagalan
    GROUP BY e.kanal_key, a.kode_alasan, a.deskripsi
)
SELECT
    tx.kode_kanal,
    tx.nama_kanal,
    tx.jenis_kanal,
    tx.total_transaksi,
    tx.transaksi_pernah_gagal,
    round(100.0 * tx.transaksi_pernah_gagal / NULLIF(tx.total_transaksi, 0), 2) AS persen_pernah_gagal,
    tx.transaksi_gagal_final,
    round(100.0 * tx.transaksi_gagal_final / NULLIF(tx.total_transaksi, 0), 2)  AS persen_gagal_final,
    al.kode_alasan      AS alasan_terbanyak,
    al.deskripsi        AS deskripsi_alasan_terbanyak,
    al.jumlah_kejadian  AS jumlah_kejadian_terbanyak
FROM tx
LEFT JOIN alasan al ON al.kanal_key = tx.kanal_key AND al.rn = 1;

CREATE OR REPLACE VIEW mart.vw_panel_2b_alasan_kegagalan AS
SELECT
    k.kode_kanal,
    k.nama_kanal,
    k.jenis_kanal,
    p.kode_program,
    a.kode_alasan,
    a.deskripsi,
    a.kategori,
    a.bisa_dicoba_ulang,
    count(*) AS jumlah_kejadian
FROM dw.fact_status_event e
JOIN dw.dim_kanal k   ON k.kanal_key = e.kanal_key
JOIN dw.dim_program p ON p.program_key = e.program_key
JOIN dw.dim_alasan a  ON a.alasan_key = e.alasan_key
WHERE e.is_kegagalan
GROUP BY
    k.kode_kanal, k.nama_kanal, k.jenis_kanal, p.kode_program,
    a.kode_alasan, a.deskripsi, a.kategori, a.bisa_dicoba_ulang;

-- ---------------------------------------------------------------------
-- 5. VIEW PANEL 3: SLA LAMA PENGAJUAN SAMPAI PENCAIRAN
--    (Menjawab Kebutuhan Bisnis Q3)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.vw_panel_3_sla_pencairan AS
SELECT
    p.kode_program,
    p.nama_program,
    k.kode_kanal,
    k.nama_kanal,
    k.jenis_kanal,
    w.nama_provinsi,
    dt.tahun_bulan,
    count(*)                                         AS jumlah_transaksi_cair,
    round(avg(f.lag_hari_diajukan_ke_cair), 2)       AS rata_rata_hari_cair,
    round(min(f.lag_hari_diajukan_ke_cair), 2)       AS tercepat_hari,
    round(max(f.lag_hari_diajukan_ke_cair), 2)       AS terlama_hari,
    round(avg(f.lag_hari_diajukan_ke_tersalur), 2)   AS rata_rata_hari_tersalur
FROM dw.fact_penyaluran f
JOIN dw.dim_program p  ON p.program_key = f.program_key
JOIN dw.dim_kanal k    ON k.kanal_key = f.kanal_key
JOIN dw.dim_wilayah w  ON w.wilayah_key = f.wilayah_key
JOIN dw.dim_tanggal dt ON dt.date_key = f.tanggal_cair_key
WHERE f.is_dicairkan
GROUP BY
    p.kode_program, p.nama_program,
    k.kode_kanal, k.nama_kanal, k.jenis_kanal,
    w.nama_provinsi, dt.tahun_bulan;

-- ---------------------------------------------------------------------
-- 6. VIEW PANEL 4: VERIFIKASI & PENERIMA PER DESIL
--    (Menjawab Kebutuhan Bisnis Q4, menggunakan versi SCD2 saat survei)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.vw_panel_4_desil_verifikasi AS
SELECT
    dk.skor_desil_kesejahteraan,
    COALESCE(dk.skor_desil_kesejahteraan::text, 'Non-DTKS (tanpa desil)') AS label_desil,
    dk.kelompok_desil,
    count(DISTINCT dk.id_kk)                                       AS kk_diverifikasi,
    count(DISTINCT dk.id_kk) FILTER (WHERE v.is_layak)             AS kk_layak,
    count(DISTINCT dk.id_kk) FILTER (WHERE v.is_menerima_bantuan)  AS kk_menerima_bantuan,
    count(DISTINCT dk.id_kk) FILTER (WHERE v.is_tidak_layak)       AS kk_pernah_tidak_layak,
    count(DISTINCT dk.id_kk) FILTER (WHERE v.status_hasil = 'TIDAK_LAYAK_MAMPU') AS tl_mampu,
    count(DISTINCT dk.id_kk) FILTER (WHERE v.status_hasil = 'PINDAH')            AS tl_pindah,
    count(DISTINCT dk.id_kk) FILTER (WHERE v.status_hasil = 'MENINGGAL_TUNGGAL') AS tl_meninggal_tunggal
FROM dw.fact_verifikasi v
JOIN dw.dim_keluarga dk ON dk.keluarga_key = v.keluarga_key
GROUP BY dk.skor_desil_kesejahteraan, dk.kelompok_desil;

-- ---------------------------------------------------------------------
-- 7. VIEW DIVISI ANGGARAN & PUSDATIN (CSV BPS BENCHMARK)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.vw_anggaran_periode AS
SELECT
    pe.id_periode,
    pe.kode_program,
    pe.label_periode,
    pe.tahun_anggaran,
    pe.tahap,
    pe.status_periode,
    pe.total_pagu_anggaran,
    pe.kuota_kpm,
    count(f.penyaluran_key)                                    AS jumlah_transaksi_tercatat,
    count(f.penyaluran_key) FILTER (WHERE f.is_dicairkan)      AS jumlah_transaksi_cair,
    COALESCE(sum(f.nominal_bantuan), 0)                        AS total_nominal_dialokasikan,
    COALESCE(sum(f.nominal_dicairkan), 0)                      AS total_nominal_dicairkan,
    round(100.0 * COALESCE(sum(f.nominal_dicairkan), 0) / NULLIF(pe.total_pagu_anggaran, 0), 2)
                                                               AS persen_serapan_pagu,
    round(100.0 * count(f.penyaluran_key) / NULLIF(pe.kuota_kpm, 0), 2)
                                                               AS persen_realisasi_kuota
FROM dw.dim_periode pe
LEFT JOIN dw.fact_penyaluran f ON f.periode_key = pe.periode_key
GROUP BY
    pe.id_periode, pe.kode_program, pe.label_periode, pe.tahun_anggaran,
    pe.tahap, pe.status_periode, pe.total_pagu_anggaran, pe.kuota_kpm;

CREATE OR REPLACE VIEW mart.vw_pusdatin_cakupan_wilayah AS
WITH kk_wil AS (
    SELECT
        w.kode_kabupaten_kota,
        count(DISTINCT dk.id_kk) AS kk_terdaftar_dw,
        count(DISTINCT dk.id_kk) FILTER (WHERE dk.skor_desil_kesejahteraan BETWEEN 1 AND 4) AS kk_desil_1_4_dw
    FROM dw.dim_keluarga dk
    JOIN dw.dim_wilayah w ON w.kode_kelurahan_desa = dk.kode_kelurahan_desa
    WHERE dk.is_current
    GROUP BY w.kode_kabupaten_kota
), penerimaan AS (
    SELECT
        w.kode_kabupaten_kota,
        pe.tahun_anggaran,
        count(DISTINCT dk.id_kk) FILTER (WHERE f.is_dicairkan) AS kk_penerima_cair,
        count(DISTINCT dk.id_kk) FILTER (WHERE f.is_dicairkan AND dk.skor_desil_kesejahteraan BETWEEN 1 AND 4)
            AS kk_desil_1_4_cair,
        COALESCE(sum(f.nominal_dicairkan), 0) AS total_dana_tersalur
    FROM dw.fact_penyaluran f
    JOIN dw.dim_wilayah w   ON w.wilayah_key = f.wilayah_key
    JOIN dw.dim_periode pe  ON pe.periode_key = f.periode_key
    JOIN dw.dim_keluarga dk ON dk.keluarga_key = f.keluarga_key
    GROUP BY w.kode_kabupaten_kota, pe.tahun_anggaran
)
SELECT
    t.kode_kabupaten_kota,
    t.nama_kabupaten_kota,
    t.kode_provinsi,
    t.nama_provinsi,
    t.tahun_data,
    t.estimasi_kk_miskin,
    t.persen_kemiskinan,
    t.target_cakupan_persen,
    t.sumber_data,
    COALESCE(kw.kk_terdaftar_dw, 0)         AS kk_terdaftar_dw,
    COALESCE(kw.kk_desil_1_4_dw, 0)         AS kk_desil_1_4_dw,
    COALESCE(pn.kk_penerima_cair, 0)        AS kk_penerima_cair,
    COALESCE(pn.kk_desil_1_4_cair, 0)       AS kk_desil_1_4_cair,
    COALESCE(pn.total_dana_tersalur, 0)     AS total_dana_tersalur,
    round(100.0 * COALESCE(pn.kk_penerima_cair, 0) / NULLIF(t.estimasi_kk_miskin, 0), 4)
                                            AS persen_cakupan_vs_bps,
    round(100.0 * COALESCE(pn.kk_desil_1_4_cair, 0) / NULLIF(kw.kk_desil_1_4_dw, 0), 2)
                                            AS persen_cakupan_desil_1_4
FROM dw.fact_target_wilayah t
LEFT JOIN kk_wil kw     ON kw.kode_kabupaten_kota = t.kode_kabupaten_kota
LEFT JOIN penerimaan pn ON pn.kode_kabupaten_kota = t.kode_kabupaten_kota AND pn.tahun_anggaran = t.tahun_data;

-- ---------------------------------------------------------------------
-- 8. VIEW SKOR KPI PER DIVISI VS TARGET
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.vw_kpi_per_divisi AS
WITH m_pen AS (
    SELECT
        round(100.0 * count(*) FILTER (WHERE is_dicairkan) / NULLIF(count(*), 0), 2) AS kpi_pen_01,
        round(100.0 * count(*) FILTER (WHERE is_gagal_atau_retur_final) / NULLIF(count(*), 0), 2) AS kpi_pen_02,
        round(avg(lag_hari_diajukan_ke_cair) FILTER (WHERE is_dicairkan), 2) AS kpi_pen_03
    FROM dw.fact_penyaluran
), m_ang AS (
    SELECT
        round(100.0 * sum(total_nominal_dicairkan) / NULLIF(sum(total_pagu_anggaran), 0), 2) AS kpi_ang_01,
        round(100.0 * sum(jumlah_transaksi_tercatat) / NULLIF(sum(kuota_kpm), 0), 2) AS kpi_ang_02
    FROM mart.vw_anggaran_periode
), m_ver AS (
    SELECT
        round(100.0 * count(*) FILTER (WHERE is_layak) / NULLIF(count(*), 0), 2) AS kpi_ver_01,
        round(100.0 * count(*) FILTER (WHERE status_hasil = 'TIDAK_LAYAK_MAMPU') / NULLIF(count(*), 0), 2) AS kpi_ver_02
    FROM dw.fact_verifikasi
), m_pus AS (
    SELECT
        round(100.0 * (
            SELECT count(*) FROM dw.fact_penyaluran f
            JOIN dw.dim_keluarga dk ON dk.keluarga_key = f.keluarga_key
            WHERE f.is_dicairkan AND dk.skor_desil_kesejahteraan BETWEEN 1 AND 4
        ) / NULLIF((SELECT count(*) FROM dw.fact_penyaluran WHERE is_dicairkan), 0), 2) AS kpi_pus_01,
        round(100.0 * (
            SELECT count(DISTINCT dk.id_kk) FROM dw.fact_penyaluran f
            JOIN dw.dim_keluarga dk ON dk.keluarga_key = f.keluarga_key
            WHERE f.is_dicairkan AND dk.skor_desil_kesejahteraan BETWEEN 1 AND 4
        ) / NULLIF((
            SELECT count(DISTINCT id_kk) FROM dw.dim_keluarga
            WHERE is_current AND skor_desil_kesejahteraan BETWEEN 1 AND 4
        ), 0), 2) AS kpi_pus_02
), aktual AS (
    SELECT 'KPI_PEN_01' AS kode_kpi, kpi_pen_01 AS nilai_aktual FROM m_pen
    UNION ALL SELECT 'KPI_PEN_02', kpi_pen_02 FROM m_pen
    UNION ALL SELECT 'KPI_PEN_03', kpi_pen_03 FROM m_pen
    UNION ALL SELECT 'KPI_ANG_01', kpi_ang_01 FROM m_ang
    UNION ALL SELECT 'KPI_ANG_02', kpi_ang_02 FROM m_ang
    UNION ALL SELECT 'KPI_VER_01', kpi_ver_01 FROM m_ver
    UNION ALL SELECT 'KPI_VER_02', kpi_ver_02 FROM m_ver
    UNION ALL SELECT 'KPI_PUS_01', kpi_pus_01 FROM m_pus
    UNION ALL SELECT 'KPI_PUS_02', kpi_pus_02 FROM m_pus
)
SELECT
    t.kode_kpi,
    t.divisi,
    t.pemilik_data,
    t.nama_kpi,
    a.nilai_aktual,
    t.operator_uji,
    t.target_nilai,
    t.satuan,
    CASE
        WHEN a.nilai_aktual IS NULL THEN 'BELUM_ADA_DATA'
        WHEN t.operator_uji = '>=' AND a.nilai_aktual >= t.target_nilai THEN 'TERCAPAI'
        WHEN t.operator_uji = '<=' AND a.nilai_aktual <= t.target_nilai THEN 'TERCAPAI'
        ELSE 'BELUM_TERCAPAI'
    END AS status_kpi,
    t.sumber_target
FROM mart.kpi_target t
LEFT JOIN aktual a USING (kode_kpi)
ORDER BY t.kode_kpi;

-- ---------------------------------------------------------------------
-- 9. VIEW MONITORING ETL AMAN UNTUK BI (TANPA AKSES LANGSUNG KE etl.dq_rule)
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW mart.vw_etl_status_terakhir AS
SELECT
    run_id,
    pipeline,
    waktu_mulai,
    waktu_selesai,
    durasi_detik,
    status,
    tanggal_efektif,
    jumlah_dq_lulus,
    jumlah_dq_peringatan,
    jumlah_dq_gagal_kritis
FROM etl.etl_run_log
ORDER BY run_id DESC
LIMIT 20;

-- Terapkan hak akses bi_reader & etl_user setelah seluruh objek mart selesai dibuat
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader') THEN
        GRANT USAGE ON SCHEMA mart TO bi_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA mart TO bi_reader;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'etl_user') THEN
        GRANT USAGE ON SCHEMA mart TO etl_user;
        GRANT SELECT ON ALL TABLES IN SCHEMA mart TO etl_user;
    END IF;
END $$;
