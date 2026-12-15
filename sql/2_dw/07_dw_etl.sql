-- =====================================================================
--  ETL OLTP (schema bansos) -> DW (schema dw)
--  Idempotent: aman dijalankan berulang. Dimensi di-upsert, dim_keluarga memakai SCD Tipe 2,
--  fakta di-upsert berdasarkan business key (id_transaksi / id_log / id_verifikasi).
--  Pemakaian:  CALL dw.run_etl();      -- atau CALL dw.run_etl(DATE '2026-12-07'); sebagai tanggal efektif SCD2
--  Jalankan SETELAH 06_dw_schema.sql.
-- =====================================================================
SET search_path TO dw, public;

-- ---------- fungsi bantu ---------------------------------------------
CREATE OR REPLACE FUNCTION fn_date_key_ts(p_ts timestamptz) RETURNS integer
LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN p_ts IS NULL THEN 99991231
                ELSE to_char(p_ts AT TIME ZONE 'Asia/Jakarta', 'YYYYMMDD')::integer END
$$;

CREATE OR REPLACE FUNCTION fn_date_key_d(p_d date) RETURNS integer
LANGUAGE sql STABLE AS $$
    SELECT CASE WHEN p_d IS NULL THEN 99991231 ELSE to_char(p_d, 'YYYYMMDD')::integer END
$$;

-- sumber staging untuk dim_keluarga (atribut yang dilacak SCD2)
CREATE OR REPLACE VIEW stg_keluarga AS
SELECT k.id_kk,
       k.kode_kelurahan_desa,
       k.skor_desil_kesejahteraan,
       CASE WHEN k.skor_desil_kesejahteraan IS NULL THEN 'TANPA_DESIL'
            WHEN k.skor_desil_kesejahteraan <= 4 THEN 'DESIL_1_4'
            WHEN k.skor_desil_kesejahteraan <= 7 THEN 'DESIL_5_7'
            ELSE 'DESIL_8_10' END                                  AS kelompok_desil,
       k.status_dtks,
       k.status_kepemilikan_rumah,
       k.daya_listrik_va,
       k.jenis_lantai,
       (SELECT count(*)::smallint FROM bansos.anggota_keluarga a
         WHERE a.id_kk = k.id_kk AND a.deleted_at IS NULL)          AS jumlah_anggota,
       md5(concat_ws('|', k.kode_kelurahan_desa, k.skor_desil_kesejahteraan, k.status_dtks,
                     k.status_kepemilikan_rumah, k.daya_listrik_va, k.jenis_lantai,
                     (SELECT count(*) FROM bansos.anggota_keluarga a
                       WHERE a.id_kk = k.id_kk AND a.deleted_at IS NULL)))  AS hash_atribut
FROM bansos.kartu_keluarga k;

-- ---------- dimensi ---------------------------------------------------
CREATE OR REPLACE PROCEDURE sp_load_dim_tanggal() LANGUAGE plpgsql SET search_path = dw, public AS $$
BEGIN
    INSERT INTO dim_tanggal (date_key, tanggal, tahun, kuartal, bulan, nama_bulan, tahun_bulan,
                             hari_dalam_bulan, nama_hari, is_akhir_pekan)
    SELECT to_char(d, 'YYYYMMDD')::integer, d::date,
           extract(year FROM d)::smallint, extract(quarter FROM d)::smallint, extract(month FROM d)::smallint,
           (ARRAY['Januari','Februari','Maret','April','Mei','Juni','Juli','Agustus','September','Oktober','November','Desember'])[extract(month FROM d)::int],
           to_char(d, 'YYYY-MM'),
           extract(day FROM d)::smallint,
           (ARRAY['Senin','Selasa','Rabu','Kamis','Jumat','Sabtu','Minggu'])[extract(isodow FROM d)::int],
           extract(isodow FROM d) IN (6, 7)
    FROM generate_series(DATE '2025-01-01', DATE '2027-12-31', INTERVAL '1 day') AS d
    ON CONFLICT (date_key) DO NOTHING;

    -- baris sentinel: milestone yang belum terjadi
    INSERT INTO dim_tanggal VALUES (99991231, DATE '9999-12-31', 9999, 4, 12, 'Belum terjadi', '9999-12', 31, 'Belum', FALSE)
    ON CONFLICT (date_key) DO NOTHING;
END $$;

CREATE OR REPLACE PROCEDURE sp_load_dim_referensi() LANGUAGE plpgsql SET search_path = dw, public AS $$
BEGIN
    INSERT INTO dim_wilayah (kode_kelurahan_desa, nama_kelurahan_desa, jenis_kelurahan_desa, kode_kecamatan,
                             nama_kecamatan, kode_kabupaten_kota, nama_kabupaten_kota, jenis_kabupaten_kota,
                             kode_provinsi, nama_provinsi)
    SELECT kode_kelurahan_desa, nama_kelurahan_desa, jenis_kelurahan_desa, kode_kecamatan, nama_kecamatan,
           kode_kabupaten_kota, nama_kabupaten_kota, jenis_kabupaten_kota, kode_provinsi, nama_provinsi
    FROM bansos.vw_dim_wilayah
    ON CONFLICT (kode_kelurahan_desa) DO UPDATE SET
        nama_kelurahan_desa = EXCLUDED.nama_kelurahan_desa, jenis_kelurahan_desa = EXCLUDED.jenis_kelurahan_desa,
        kode_kecamatan = EXCLUDED.kode_kecamatan, nama_kecamatan = EXCLUDED.nama_kecamatan,
        kode_kabupaten_kota = EXCLUDED.kode_kabupaten_kota, nama_kabupaten_kota = EXCLUDED.nama_kabupaten_kota,
        jenis_kabupaten_kota = EXCLUDED.jenis_kabupaten_kota, kode_provinsi = EXCLUDED.kode_provinsi,
        nama_provinsi = EXCLUDED.nama_provinsi, etl_updated_at = now();

    INSERT INTO dim_program (id_program, kode_program, nama_program, kategori_bantuan, sumber_dana)
    SELECT id_program, kode_program, nama_program, kategori_bantuan, sumber_dana FROM bansos.program_bansos
    ON CONFLICT (id_program) DO UPDATE SET
        kode_program = EXCLUDED.kode_program, nama_program = EXCLUDED.nama_program,
        kategori_bantuan = EXCLUDED.kategori_bantuan, sumber_dana = EXCLUDED.sumber_dana, etl_updated_at = now();

    INSERT INTO dim_periode (id_periode, kode_program, label_periode, tahun_anggaran, tahap, tanggal_mulai,
                             tanggal_selesai, total_pagu_anggaran, kuota_kpm, status_periode)
    SELECT p.id_periode, g.kode_program, p.label_periode, p.tahun_anggaran, p.tahap, p.tanggal_mulai,
           p.tanggal_selesai, p.total_pagu_anggaran, p.kuota_kpm, p.status_periode
    FROM bansos.periode_penyaluran p JOIN bansos.program_bansos g USING (id_program)
    ON CONFLICT (id_periode) DO UPDATE SET
        kode_program = EXCLUDED.kode_program, label_periode = EXCLUDED.label_periode,
        tahun_anggaran = EXCLUDED.tahun_anggaran, tahap = EXCLUDED.tahap, tanggal_mulai = EXCLUDED.tanggal_mulai,
        tanggal_selesai = EXCLUDED.tanggal_selesai, total_pagu_anggaran = EXCLUDED.total_pagu_anggaran,
        kuota_kpm = EXCLUDED.kuota_kpm, status_periode = EXCLUDED.status_periode, etl_updated_at = now();

    INSERT INTO dim_kanal (id_kanal, kode_kanal, nama_kanal, jenis_kanal)
    SELECT id_kanal, kode_kanal, nama_kanal, jenis_kanal FROM bansos.kanal_penyaluran
    ON CONFLICT (id_kanal) DO UPDATE SET
        kode_kanal = EXCLUDED.kode_kanal, nama_kanal = EXCLUDED.nama_kanal,
        jenis_kanal = EXCLUDED.jenis_kanal, etl_updated_at = now();

    INSERT INTO dim_alasan (kode_alasan, deskripsi, kategori, bisa_dicoba_ulang)
    SELECT kode_alasan, deskripsi, kategori, bisa_dicoba_ulang FROM bansos.ref_alasan_status
    ON CONFLICT (kode_alasan) DO UPDATE SET
        deskripsi = EXCLUDED.deskripsi, kategori = EXCLUDED.kategori,
        bisa_dicoba_ulang = EXCLUDED.bisa_dicoba_ulang, etl_updated_at = now();
    INSERT INTO dim_alasan (kode_alasan, deskripsi, kategori, bisa_dicoba_ulang)
    VALUES ('TIDAK_ADA', 'Tidak ada alasan (bukan kegagalan)', 'ADMINISTRATIF', FALSE)
    ON CONFLICT (kode_alasan) DO NOTHING;

    INSERT INTO dim_petugas (id_petugas, nomor_induk_petugas, nama_lengkap, jenis_petugas)
    SELECT id_petugas, nomor_induk_petugas, nama_lengkap, jenis_petugas FROM bansos.petugas_lapangan
    ON CONFLICT (id_petugas) DO UPDATE SET
        nomor_induk_petugas = EXCLUDED.nomor_induk_petugas, nama_lengkap = EXCLUDED.nama_lengkap,
        jenis_petugas = EXCLUDED.jenis_petugas, etl_updated_at = now();
END $$;

-- SCD Tipe 2 untuk dim_keluarga
CREATE OR REPLACE PROCEDURE sp_load_dim_keluarga(p_tanggal_efektif date DEFAULT current_date)
LANGUAGE plpgsql SET search_path = dw, public AS $$
BEGIN
    -- (a) koreksi pada versi yang baru dibuat pada hari efektif yang sama: timpa di tempat
    UPDATE dim_keluarga d SET
        kode_kelurahan_desa = s.kode_kelurahan_desa, skor_desil_kesejahteraan = s.skor_desil_kesejahteraan,
        kelompok_desil = s.kelompok_desil, status_dtks = s.status_dtks,
        status_kepemilikan_rumah = s.status_kepemilikan_rumah, daya_listrik_va = s.daya_listrik_va,
        jenis_lantai = s.jenis_lantai, jumlah_anggota = s.jumlah_anggota, hash_atribut = s.hash_atribut
    FROM stg_keluarga s
    WHERE d.id_kk = s.id_kk AND d.is_current AND d.hash_atribut <> s.hash_atribut
      AND d.berlaku_dari >= p_tanggal_efektif;

    -- (b) tutup versi lama yang atributnya berubah
    UPDATE dim_keluarga d SET berlaku_sampai = p_tanggal_efektif - 1, is_current = FALSE
    FROM stg_keluarga s
    WHERE d.id_kk = s.id_kk AND d.is_current AND d.hash_atribut <> s.hash_atribut;

    -- (c) sisipkan versi baru: KK baru (berlaku sejak 1900-01-01) atau KK yang berubah (berlaku sejak tanggal efektif)
    INSERT INTO dim_keluarga (id_kk, kode_kelurahan_desa, skor_desil_kesejahteraan, kelompok_desil, status_dtks,
                              status_kepemilikan_rumah, daya_listrik_va, jenis_lantai, jumlah_anggota,
                              hash_atribut, berlaku_dari, berlaku_sampai, is_current)
    SELECT s.id_kk, s.kode_kelurahan_desa, s.skor_desil_kesejahteraan, s.kelompok_desil, s.status_dtks,
           s.status_kepemilikan_rumah, s.daya_listrik_va, s.jenis_lantai, s.jumlah_anggota, s.hash_atribut,
           CASE WHEN EXISTS (SELECT 1 FROM dim_keluarga x WHERE x.id_kk = s.id_kk)
                THEN p_tanggal_efektif ELSE DATE '1900-01-01' END,
           DATE '9999-12-31', TRUE
    FROM stg_keluarga s
    WHERE NOT EXISTS (SELECT 1 FROM dim_keluarga d WHERE d.id_kk = s.id_kk AND d.is_current);
END $$;

-- ---------- fakta -----------------------------------------------------
CREATE OR REPLACE PROCEDURE sp_load_fact_penyaluran() LANGUAGE plpgsql SET search_path = dw, public AS $$
BEGIN
    INSERT INTO fact_penyaluran (
        id_transaksi, keluarga_key, wilayah_key, program_key, periode_key, kanal_key,
        tanggal_diajukan_key, tanggal_divalidasi_key, tanggal_diproses_kanal_key,
        tanggal_tersalur_key, tanggal_cair_key, tanggal_retur_key,
        nominal_bantuan, nominal_dicairkan, jumlah_kegagalan, jumlah_perubahan_status,
        lag_hari_diajukan_ke_tersalur, lag_hari_diajukan_ke_cair,
        status_terkini, is_dicairkan, is_pernah_gagal, is_gagal_atau_retur_final)
    SELECT t.id_transaksi, dkel.keluarga_key, dw.wilayah_key, dp.program_key, dpe.periode_key, dkn.kanal_key,
           fn_date_key_ts(a.ts_diajukan), fn_date_key_ts(a.ts_divalidasi_pertama),
           fn_date_key_ts(a.ts_diproses_kanal_pertama), fn_date_key_ts(a.ts_tersalur),
           fn_date_key_ts(a.ts_dicairkan), fn_date_key_ts(a.ts_retur),
           t.nominal_bantuan,
           CASE WHEN t.status_terkini = 'DICAIRKAN' THEN t.nominal_bantuan ELSE 0 END,
           a.jumlah_kegagalan, a.jumlah_perubahan_status,
           round((extract(epoch FROM (a.ts_tersalur - a.ts_diajukan)) / 86400.0)::numeric, 2),
           round(a.lag_hari_diajukan_ke_cair::numeric, 2),
           t.status_terkini, t.status_terkini = 'DICAIRKAN', a.jumlah_kegagalan > 0,
           t.status_terkini IN ('GAGAL', 'RETUR')
    FROM bansos.transaksi_penyaluran t
    JOIN bansos.kartu_keluarga kk ON kk.id_kk = t.id_kk
    JOIN bansos.periode_penyaluran pe ON pe.id_periode = t.id_periode
    JOIN bansos.vw_fact_penyaluran_accumulating a ON a.id_transaksi = t.id_transaksi
    JOIN dim_wilayah dw   ON dw.kode_kelurahan_desa = kk.kode_kelurahan_desa
    JOIN dim_program dp   ON dp.id_program = pe.id_program
    JOIN dim_periode dpe  ON dpe.id_periode = t.id_periode
    JOIN dim_kanal dkn    ON dkn.id_kanal = t.id_kanal
    JOIN dim_keluarga dkel ON dkel.id_kk = t.id_kk
         AND (a.ts_diajukan AT TIME ZONE 'Asia/Jakarta')::date BETWEEN dkel.berlaku_dari AND dkel.berlaku_sampai
    WHERE t.deleted_at IS NULL
    ON CONFLICT (id_transaksi) DO UPDATE SET
        tanggal_divalidasi_key = EXCLUDED.tanggal_divalidasi_key,
        tanggal_diproses_kanal_key = EXCLUDED.tanggal_diproses_kanal_key,
        tanggal_tersalur_key = EXCLUDED.tanggal_tersalur_key,
        tanggal_cair_key = EXCLUDED.tanggal_cair_key,
        tanggal_retur_key = EXCLUDED.tanggal_retur_key,
        nominal_bantuan = EXCLUDED.nominal_bantuan, nominal_dicairkan = EXCLUDED.nominal_dicairkan,
        jumlah_kegagalan = EXCLUDED.jumlah_kegagalan, jumlah_perubahan_status = EXCLUDED.jumlah_perubahan_status,
        lag_hari_diajukan_ke_tersalur = EXCLUDED.lag_hari_diajukan_ke_tersalur,
        lag_hari_diajukan_ke_cair = EXCLUDED.lag_hari_diajukan_ke_cair,
        status_terkini = EXCLUDED.status_terkini, is_dicairkan = EXCLUDED.is_dicairkan,
        is_pernah_gagal = EXCLUDED.is_pernah_gagal, is_gagal_atau_retur_final = EXCLUDED.is_gagal_atau_retur_final,
        etl_loaded_at = now();
END $$;

CREATE OR REPLACE PROCEDURE sp_load_fact_status_event() LANGUAGE plpgsql SET search_path = dw, public AS $$
BEGIN
    INSERT INTO fact_status_event (id_log, id_transaksi, tanggal_key, waktu_perubahan, wilayah_key, program_key,
                                   periode_key, kanal_key, alasan_key, status_asal, status_baru,
                                   sumber_perubahan, is_kegagalan, is_retur)
    SELECT l.id_log, l.id_transaksi, fn_date_key_ts(l.waktu_perubahan), l.waktu_perubahan,
           dw.wilayah_key, dp.program_key, dpe.periode_key, dkn.kanal_key, da.alasan_key,
           l.status_asal, l.status_baru, l.sumber_perubahan,
           l.status_baru = 'GAGAL', l.status_baru = 'RETUR'
    FROM bansos.log_status_penyaluran l
    JOIN bansos.transaksi_penyaluran t ON t.id_transaksi = l.id_transaksi
    JOIN bansos.kartu_keluarga kk ON kk.id_kk = t.id_kk
    JOIN bansos.periode_penyaluran pe ON pe.id_periode = t.id_periode
    JOIN dim_wilayah dw  ON dw.kode_kelurahan_desa = kk.kode_kelurahan_desa
    JOIN dim_program dp  ON dp.id_program = pe.id_program
    JOIN dim_periode dpe ON dpe.id_periode = t.id_periode
    JOIN dim_kanal dkn   ON dkn.id_kanal = t.id_kanal
    JOIN dim_alasan da   ON da.kode_alasan = COALESCE(l.kode_alasan, 'TIDAK_ADA')
    ON CONFLICT (id_log) DO NOTHING;      -- log bersifat append-only
END $$;

CREATE OR REPLACE PROCEDURE sp_load_fact_verifikasi() LANGUAGE plpgsql SET search_path = dw, public AS $$
BEGIN
    INSERT INTO fact_verifikasi (id_verifikasi, keluarga_key, wilayah_key, program_key, periode_key, petugas_key,
                                 tanggal_survei_key, status_hasil, metode_survei, is_layak, is_tidak_layak,
                                 is_menerima_bantuan)
    SELECT v.id_verifikasi, dkel.keluarga_key, dw.wilayah_key, dp.program_key, dpe.periode_key, dpt.petugas_key,
           fn_date_key_d(v.tanggal_survei), v.status_hasil, v.metode_survei,
           v.status_hasil = 'LAYAK', v.status_hasil <> 'LAYAK',
           EXISTS (SELECT 1 FROM bansos.transaksi_penyaluran t
                    WHERE t.id_kk = v.id_kk AND t.id_periode = v.id_periode
                      AND t.status_terkini = 'DICAIRKAN' AND t.deleted_at IS NULL)
    FROM bansos.hasil_verifikasi_kelayakan v
    JOIN bansos.kartu_keluarga kk ON kk.id_kk = v.id_kk
    JOIN bansos.periode_penyaluran pe ON pe.id_periode = v.id_periode
    JOIN dim_wilayah dw  ON dw.kode_kelurahan_desa = kk.kode_kelurahan_desa
    JOIN dim_program dp  ON dp.id_program = pe.id_program
    JOIN dim_periode dpe ON dpe.id_periode = v.id_periode
    JOIN dim_petugas dpt ON dpt.id_petugas = v.id_petugas
    JOIN dim_keluarga dkel ON dkel.id_kk = v.id_kk
         AND v.tanggal_survei BETWEEN dkel.berlaku_dari AND dkel.berlaku_sampai
    WHERE v.deleted_at IS NULL
    ON CONFLICT (id_verifikasi) DO UPDATE SET
        keluarga_key = EXCLUDED.keluarga_key, status_hasil = EXCLUDED.status_hasil,
        metode_survei = EXCLUDED.metode_survei, is_layak = EXCLUDED.is_layak,
        is_tidak_layak = EXCLUDED.is_tidak_layak, is_menerima_bantuan = EXCLUDED.is_menerima_bantuan,
        etl_loaded_at = now();
END $$;

-- ---------- orkestrasi ------------------------------------------------
CREATE OR REPLACE PROCEDURE run_etl(p_tanggal_efektif date DEFAULT current_date)
LANGUAGE plpgsql SET search_path = dw, public AS $$
BEGIN
    CALL sp_load_dim_tanggal();
    CALL sp_load_dim_referensi();
    CALL sp_load_dim_keluarga(p_tanggal_efektif);
    CALL sp_load_fact_penyaluran();
    CALL sp_load_fact_status_event();
    CALL sp_load_fact_verifikasi();
END $$;

-- Muat pertama kali:
CALL dw.run_etl();
