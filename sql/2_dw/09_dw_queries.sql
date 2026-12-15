-- =====================================================================
--  QUERY ANALITIK DW  (jalankan SATU PER SATU: blok-kan satu query lalu Ctrl+Enter)
--  Definisi: "dana tersalur" = nominal transaksi berstatus DICAIRKAN (diterima KPM),
--  dikelompokkan menurut bulan tanggal cair.
-- =====================================================================
SET search_path TO dw, public;

-- ---------------------------------------------------------------------
-- Q1a. Total dana tersalur per bulan x provinsi x kabupaten/kota x program
-- ---------------------------------------------------------------------
SELECT dt.tahun_bulan, w.nama_provinsi, w.nama_kabupaten_kota, p.kode_program,
       count(*)                  AS jumlah_transaksi_cair,
       sum(f.nominal_dicairkan)  AS total_dana_tersalur
FROM fact_penyaluran f
JOIN dim_tanggal dt ON dt.date_key = f.tanggal_cair_key
JOIN dim_wilayah w  ON w.wilayah_key = f.wilayah_key
JOIN dim_program p  ON p.program_key = f.program_key
WHERE f.is_dicairkan
GROUP BY dt.tahun_bulan, w.nama_provinsi, w.nama_kabupaten_kota, p.kode_program
ORDER BY dt.tahun_bulan, w.nama_provinsi, w.nama_kabupaten_kota, p.kode_program;

-- Q1b. Ringkasan bertingkat (subtotal per provinsi dan total per bulan) dengan ROLLUP
SELECT dt.tahun_bulan,
       COALESCE(w.nama_provinsi, '(semua provinsi)')       AS provinsi,
       COALESCE(w.nama_kabupaten_kota, '(semua kab/kota)') AS kab_kota,
       p.kode_program,
       sum(f.nominal_dicairkan) AS total_dana_tersalur
FROM fact_penyaluran f
JOIN dim_tanggal dt ON dt.date_key = f.tanggal_cair_key
JOIN dim_wilayah w  ON w.wilayah_key = f.wilayah_key
JOIN dim_program p  ON p.program_key = f.program_key
WHERE f.is_dicairkan
GROUP BY dt.tahun_bulan, p.kode_program, ROLLUP (w.nama_provinsi, w.nama_kabupaten_kota)
ORDER BY dt.tahun_bulan, p.kode_program, w.nama_provinsi NULLS FIRST, w.nama_kabupaten_kota NULLS FIRST;

-- ---------------------------------------------------------------------
-- Q2. Persen transaksi gagal per kanal + alasan kegagalan terbanyak
--     pernah_gagal = ada >= 1 kejadian status GAGAL; gagal_final = status akhir GAGAL atau RETUR
-- ---------------------------------------------------------------------
WITH tx AS (
    SELECT k.kanal_key, k.nama_kanal,
           count(*)                                         AS total_transaksi,
           count(*) FILTER (WHERE f.is_pernah_gagal)        AS transaksi_pernah_gagal,
           count(*) FILTER (WHERE f.is_gagal_atau_retur_final) AS transaksi_gagal_final
    FROM fact_penyaluran f JOIN dim_kanal k ON k.kanal_key = f.kanal_key
    GROUP BY k.kanal_key, k.nama_kanal
), alasan AS (
    SELECT e.kanal_key, a.kode_alasan, a.deskripsi, count(*) AS jumlah_kejadian,
           row_number() OVER (PARTITION BY e.kanal_key ORDER BY count(*) DESC, a.kode_alasan) AS rn
    FROM fact_status_event e JOIN dim_alasan a ON a.alasan_key = e.alasan_key
    WHERE e.is_kegagalan
    GROUP BY e.kanal_key, a.kode_alasan, a.deskripsi
)
SELECT tx.nama_kanal, tx.total_transaksi, tx.transaksi_pernah_gagal,
       round(100.0 * tx.transaksi_pernah_gagal / tx.total_transaksi, 2) AS persen_pernah_gagal,
       tx.transaksi_gagal_final,
       round(100.0 * tx.transaksi_gagal_final / tx.total_transaksi, 2)  AS persen_gagal_final,
       al.kode_alasan AS alasan_terbanyak, al.jumlah_kejadian
FROM tx LEFT JOIN alasan al ON al.kanal_key = tx.kanal_key AND al.rn = 1
ORDER BY persen_pernah_gagal DESC;

-- ---------------------------------------------------------------------
-- Q3. Rata-rata lama dari pengajuan sampai dana cair (hari), hanya transaksi yang sudah cair
-- ---------------------------------------------------------------------
SELECT CASE WHEN GROUPING(p.kode_program) = 0 THEN 'Program: ' || p.kode_program
            WHEN GROUPING(k.nama_kanal) = 0   THEN 'Kanal: ' || k.nama_kanal
            ELSE 'Semua transaksi cair' END AS kelompok,
       count(*)                                        AS jumlah_transaksi,
       round(avg(f.lag_hari_diajukan_ke_cair), 2)      AS rata_rata_hari,
       round(min(f.lag_hari_diajukan_ke_cair), 2)      AS tercepat_hari,
       round(max(f.lag_hari_diajukan_ke_cair), 2)      AS terlama_hari
FROM fact_penyaluran f
JOIN dim_program p ON p.program_key = f.program_key
JOIN dim_kanal k   ON k.kanal_key = f.kanal_key
WHERE f.is_dicairkan
GROUP BY GROUPING SETS ((), (p.kode_program), (k.nama_kanal))
ORDER BY GROUPING(p.kode_program), GROUPING(k.nama_kanal), 1;

-- ---------------------------------------------------------------------
-- Q4. KK per desil: yang diverifikasi, yang menerima bantuan (cair), dan yang dinyatakan tidak layak
--     Desil diambil dari versi dim_keluarga yang berlaku saat survei (SCD2).
--     Satu KK dihitung sekali per kolom (COUNT DISTINCT), meski diverifikasi di beberapa periode.
-- ---------------------------------------------------------------------
SELECT COALESCE(dk.skor_desil_kesejahteraan::text, 'Non-DTKS (tanpa desil)') AS desil,
       count(DISTINCT dk.id_kk)                                         AS kk_diverifikasi,
       count(DISTINCT dk.id_kk) FILTER (WHERE v.is_menerima_bantuan)    AS kk_menerima_bantuan,
       count(DISTINCT dk.id_kk) FILTER (WHERE v.is_tidak_layak)         AS kk_pernah_tidak_layak,
       count(DISTINCT dk.id_kk) FILTER (WHERE v.status_hasil = 'TIDAK_LAYAK_MAMPU')   AS tl_mampu,
       count(DISTINCT dk.id_kk) FILTER (WHERE v.status_hasil = 'PINDAH')              AS tl_pindah,
       count(DISTINCT dk.id_kk) FILTER (WHERE v.status_hasil = 'MENINGGAL_TUNGGAL')   AS tl_meninggal_tunggal
FROM fact_verifikasi v
JOIN dim_keluarga dk ON dk.keluarga_key = v.keluarga_key
GROUP BY dk.skor_desil_kesejahteraan
ORDER BY dk.skor_desil_kesejahteraan NULLS LAST;
