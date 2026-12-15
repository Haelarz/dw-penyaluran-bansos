-- Rekonsiliasi OLTP vs DW. Kolom "selisih" harus 0 semua.
SET search_path TO dw, public;
SELECT 'jumlah_transaksi' AS cek,
       (SELECT count(*) FROM bansos.transaksi_penyaluran WHERE deleted_at IS NULL) AS oltp,
       (SELECT count(*) FROM fact_penyaluran) AS dw,
       (SELECT count(*) FROM bansos.transaksi_penyaluran WHERE deleted_at IS NULL) - (SELECT count(*) FROM fact_penyaluran) AS selisih
UNION ALL SELECT 'jumlah_log_status',
       (SELECT count(*) FROM bansos.log_status_penyaluran), (SELECT count(*) FROM fact_status_event),
       (SELECT count(*) FROM bansos.log_status_penyaluran) - (SELECT count(*) FROM fact_status_event)
UNION ALL SELECT 'jumlah_verifikasi',
       (SELECT count(*) FROM bansos.hasil_verifikasi_kelayakan WHERE deleted_at IS NULL), (SELECT count(*) FROM fact_verifikasi),
       (SELECT count(*) FROM bansos.hasil_verifikasi_kelayakan WHERE deleted_at IS NULL) - (SELECT count(*) FROM fact_verifikasi)
UNION ALL SELECT 'total_nominal_bantuan',
       COALESCE((SELECT sum(nominal_bantuan) FROM bansos.transaksi_penyaluran WHERE deleted_at IS NULL), 0)::bigint,
       COALESCE((SELECT sum(nominal_bantuan) FROM fact_penyaluran), 0)::bigint,
       (COALESCE((SELECT sum(nominal_bantuan) FROM bansos.transaksi_penyaluran WHERE deleted_at IS NULL), 0)
        - COALESCE((SELECT sum(nominal_bantuan) FROM fact_penyaluran), 0))::bigint
UNION ALL SELECT 'total_nominal_dicairkan',
       COALESCE((SELECT sum(nominal_bantuan) FROM bansos.transaksi_penyaluran WHERE status_terkini='DICAIRKAN' AND deleted_at IS NULL), 0)::bigint,
       COALESCE((SELECT sum(nominal_dicairkan) FROM fact_penyaluran), 0)::bigint,
       (COALESCE((SELECT sum(nominal_bantuan) FROM bansos.transaksi_penyaluran WHERE status_terkini='DICAIRKAN' AND deleted_at IS NULL), 0)
        - COALESCE((SELECT sum(nominal_dicairkan) FROM fact_penyaluran), 0))::bigint
UNION ALL SELECT 'transaksi_dicairkan',
       (SELECT count(*) FROM bansos.transaksi_penyaluran WHERE status_terkini='DICAIRKAN' AND deleted_at IS NULL),
       (SELECT count(*) FROM fact_penyaluran WHERE is_dicairkan),
       (SELECT count(*) FROM bansos.transaksi_penyaluran WHERE status_terkini='DICAIRKAN' AND deleted_at IS NULL) - (SELECT count(*) FROM fact_penyaluran WHERE is_dicairkan)
UNION ALL SELECT 'tanggal_cair_key_tidak_cocok_oltp',
       0, (SELECT count(*) FROM fact_penyaluran f JOIN bansos.transaksi_penyaluran t USING (id_transaksi)
            WHERE t.deleted_at IS NULL AND f.tanggal_cair_key <> fn_date_key_d(COALESCE(t.tanggal_cair, DATE '9999-12-31'))), 
       (SELECT count(*) FROM fact_penyaluran f JOIN bansos.transaksi_penyaluran t USING (id_transaksi)
            WHERE t.deleted_at IS NULL AND f.tanggal_cair_key <> fn_date_key_d(COALESCE(t.tanggal_cair, DATE '9999-12-31')))
UNION ALL SELECT 'kk_dengan_lebih_dari_1_versi_current', 0,
       (SELECT count(*) FROM (SELECT id_kk FROM dim_keluarga WHERE is_current GROUP BY id_kk HAVING count(*) > 1) x),
       (SELECT count(*) FROM (SELECT id_kk FROM dim_keluarga WHERE is_current GROUP BY id_kk HAVING count(*) > 1) x);
