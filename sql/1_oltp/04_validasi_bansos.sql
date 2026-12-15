-- Validasi pasca-muat: setiap query seharusnya mengembalikan 0 pelanggaran.
SET search_path TO bansos, public;
SELECT 'jumlah_transaksi' AS cek, count(*) AS nilai FROM transaksi_penyaluran
UNION ALL SELECT 'transaksi_tanpa_verifikasi_LAYAK', count(*) FROM transaksi_penyaluran t
  LEFT JOIN hasil_verifikasi_kelayakan v ON v.id_kk=t.id_kk AND v.id_periode=t.id_periode AND v.status_hasil='LAYAK' WHERE v.id_verifikasi IS NULL
UNION ALL SELECT 'kk_ganda_per_periode', count(*) FROM (SELECT 1 FROM transaksi_penyaluran GROUP BY id_kk,id_periode HAVING count(*)>1) x
UNION ALL SELECT 'penerima_bukan_anggota_kk_atau_bukan_perwakilan', count(*) FROM transaksi_penyaluran t
  LEFT JOIN anggota_keluarga a ON a.id_anggota=t.id_anggota_penerima AND a.id_kk=t.id_kk AND a.is_perwakilan_pencairan WHERE a.id_anggota IS NULL
UNION ALL SELECT 'nominal_vs_rincian_beda', count(*) FROM transaksi_penyaluran t
  WHERE t.nominal_bantuan <> (SELECT sum(nominal_komponen) FROM detail_komponen_transaksi d WHERE d.id_transaksi=t.id_transaksi)
UNION ALL SELECT 'pkh_lebih_dari_4_komponen', count(*) FROM (SELECT id_transaksi FROM detail_komponen_transaksi GROUP BY id_transaksi HAVING count(*)>4) x
UNION ALL SELECT 'status_terkini_beda_log_terakhir', count(*) FROM transaksi_penyaluran t
  WHERE t.status_terkini <> (SELECT status_baru FROM log_status_penyaluran l WHERE l.id_transaksi=t.id_transaksi ORDER BY waktu_perubahan DESC, id_log DESC LIMIT 1)
UNION ALL SELECT 'kegagalan_tanpa_alasan', count(*) FROM log_status_penyaluran WHERE status_baru IN ('GAGAL','RETUR') AND kode_alasan IS NULL
UNION ALL SELECT 'dobel_kk_blt_dengan_pkh_bpnt', count(*) FROM (
  SELECT t.id_kk FROM transaksi_penyaluran t JOIN periode_penyaluran p USING (id_periode)
  GROUP BY t.id_kk HAVING bool_or(p.id_program=3) AND bool_or(p.id_program IN (1,2))) x
UNION ALL SELECT 'kk_pindah_meninggal_masih_menerima_setelahnya', count(*) FROM hasil_verifikasi_kelayakan b
  JOIN periode_penyaluran pb USING (id_periode)
  JOIN hasil_verifikasi_kelayakan l ON l.id_kk=b.id_kk AND l.status_hasil='LAYAK'
  JOIN periode_penyaluran pl ON pl.id_periode=l.id_periode AND pl.tanggal_mulai>pb.tanggal_mulai
  WHERE b.status_hasil IN ('PINDAH','MENINGGAL_TUNGGAL')
UNION ALL SELECT 'pagu_terlampaui', count(*) FROM periode_penyaluran p
  WHERE (SELECT sum(nominal_bantuan) FROM transaksi_penyaluran t WHERE t.id_periode=p.id_periode) > p.total_pagu_anggaran
UNION ALL SELECT 'petugas_di_luar_wilayah_tugas', count(*) FROM hasil_verifikasi_kelayakan v
  JOIN kartu_keluarga k USING (id_kk)
  WHERE NOT EXISTS (SELECT 1 FROM penugasan_wilayah_petugas w WHERE w.id_petugas=v.id_petugas AND w.kode_kelurahan_desa=k.kode_kelurahan_desa);
