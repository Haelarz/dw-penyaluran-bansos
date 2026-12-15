"""
Suite uji regresi OLTP + Staging + Incremental ETL + CSV + DQ Rollback.

Menjalankan seluruh pengujian di database sementara `bansos_test` (tidak menyentuh `bansos`).

Cara menjalankan (PowerShell):
    $env:PGPASSWORD = "<password-pg-bansos>"
    pytest -v
"""
from __future__ import annotations

import importlib.util
import os
from datetime import date
from pathlib import Path

import psycopg2
import pytest
from psycopg2 import errors

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "sql"
ETL_DIR = ROOT / "etl"
# Peta nama file SQL -> path lengkap (sql/1_oltp, 2_dw, 3_etl, 4_mart_security)
SQL_FILES = {p.name: p for p in SQL_DIR.rglob("*.sql")}
CSV_PATH = ROOT / "data" / "referensi_bps_wilayah.csv"
TEST_DB = os.getenv("BANSOS_TEST_DB", "bansos_test")

# Load muat_csv_bps dari etl/10_run_etl.py
_spec = importlib.util.spec_from_file_location("run_etl", ETL_DIR / "10_run_etl.py")
_run_etl = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_run_etl)
muat_csv_bps = _run_etl.muat_csv_bps


def _conn_kwargs(dbname: str) -> dict:
    password = os.getenv("PGPASSWORD")
    if not password:
        pytest.skip("PGPASSWORD belum disetel; lewati tes integrasi database.")
    return dict(
        host=os.getenv("PGHOST", "127.0.0.1"),
        port=os.getenv("PGPORT", "5432"),
        dbname=dbname,
        user=os.getenv("PGUSER", "postgres"),
        password=password,
        connect_timeout=10,
    )


def _exec_sql_file(cur, path: Path) -> None:
    sql = path.read_text(encoding="utf-8")
    cur.execute(sql)


@pytest.fixture(scope="module")
def test_db():
    """Buat database sementara bansos_test dari nol (01..13), lalu hapus di akhir."""
    admin = psycopg2.connect(**_conn_kwargs("postgres"))
    admin.autocommit = True
    try:
        with admin.cursor() as cur:
            cur.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = %s AND pid <> pg_backend_pid()",
                (TEST_DB,),
            )
            cur.execute(f'DROP DATABASE IF EXISTS "{TEST_DB}"')
            cur.execute(f'CREATE DATABASE "{TEST_DB}"')
    finally:
        admin.close()

    conn = psycopg2.connect(**_conn_kwargs(TEST_DB))
    try:
        with conn.cursor() as cur:
            for fname in (
                "01_schema_bansos.sql",
                "03_seed_bansos.sql",
                "06_dw_schema.sql",
                "07_dw_etl.sql",
                "11_etl_audit_dq.sql",
                "12_staging_incremental.sql",
                "13_csv_source_bps.sql",
            ):
                _exec_sql_file(cur, SQL_FILES[fname])
                conn.commit()
        yield conn
    finally:
        conn.close()
        admin = psycopg2.connect(**_conn_kwargs("postgres"))
        admin.autocommit = True
        try:
            with admin.cursor() as cur:
                cur.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = %s AND pid <> pg_backend_pid()",
                    (TEST_DB,),
                )
                cur.execute(f'DROP DATABASE IF EXISTS "{TEST_DB}"')
        finally:
            admin.close()


# ---------------------------------------------------------------------------
# 1. UJI NEGATIF ATURAN OLTP (dalam rollback transaction agar data bersih)
# ---------------------------------------------------------------------------
def test_oltp_double_dipping_ditolak(test_db):
    with test_db.cursor() as cur:
        cur.execute("SAVEPOINT sp_neg")
        with pytest.raises(errors.UniqueViolation):
            cur.execute(
                """INSERT INTO bansos.transaksi_penyaluran (
                       id_kk, id_periode, id_anggota_penerima, id_kanal,
                       nomor_rekening_atau_resi, nominal_bantuan
                   )
                   SELECT id_kk, id_periode, id_anggota_penerima, id_kanal,
                          'TEST-DUP-001', nominal_bantuan
                   FROM bansos.transaksi_penyaluran
                   WHERE id_periode = (SELECT id_periode FROM bansos.periode_penyaluran WHERE status_periode = 'AKTIF' LIMIT 1)
                   LIMIT 1"""
            )
        cur.execute("ROLLBACK TO SAVEPOINT sp_neg")
    test_db.rollback()


def test_oltp_non_layak_ditolak(test_db):
    with test_db.cursor() as cur:
        cur.execute("SAVEPOINT sp_neg")
        cur.execute(
            """SELECT v.id_kk, v.id_periode, a.id_anggota
               FROM bansos.hasil_verifikasi_kelayakan v
               JOIN bansos.anggota_keluarga a ON a.id_kk = v.id_kk AND a.is_perwakilan_pencairan AND a.deleted_at IS NULL
               JOIN bansos.periode_penyaluran p ON p.id_periode = v.id_periode AND p.status_periode = 'AKTIF'
               WHERE v.status_hasil <> 'LAYAK'
               LIMIT 1"""
        )
        row = cur.fetchone()
        assert row is not None
        id_kk, id_periode, id_anggota = row
        with pytest.raises(errors.ForeignKeyViolation):
            cur.execute(
                """INSERT INTO bansos.transaksi_penyaluran (
                       id_kk, id_periode, id_anggota_penerima, id_kanal,
                       nomor_rekening_atau_resi, nominal_bantuan, status_verifikasi
                   ) VALUES (%s, %s, %s, 1, 'TEST-NL-001', 200000, 'LAYAK')""",
                (id_kk, id_periode, id_anggota),
            )
        cur.execute("ROLLBACK TO SAVEPOINT sp_neg")
    test_db.rollback()


def test_oltp_bukan_perwakilan_ditolak(test_db):
    with test_db.cursor() as cur:
        cur.execute("SAVEPOINT sp_neg")
        cur.execute(
            """SELECT k.id_kk, p.id_periode, a.id_anggota
               FROM bansos.kartu_keluarga k
               JOIN bansos.anggota_keluarga a ON a.id_kk = k.id_kk
                    AND NOT a.is_perwakilan_pencairan AND a.deleted_at IS NULL
               JOIN bansos.periode_penyaluran p ON p.status_periode = 'AKTIF'
               WHERE NOT EXISTS (
                   SELECT 1 FROM bansos.hasil_verifikasi_kelayakan v
                   WHERE v.id_kk = k.id_kk AND v.id_periode = p.id_periode
               )
               LIMIT 1"""
        )
        id_kk, id_periode, id_anggota = cur.fetchone()
        cur.execute("SELECT id_petugas FROM bansos.petugas_lapangan LIMIT 1")
        id_petugas = cur.fetchone()[0]
        cur.execute(
            """INSERT INTO bansos.hasil_verifikasi_kelayakan (
                   id_kk, id_periode, id_petugas, tanggal_survei, status_hasil
               ) VALUES (%s, %s, %s, DATE '2026-12-06', 'LAYAK')""",
            (id_kk, id_periode, id_petugas),
        )
        with pytest.raises(errors.CheckViolation):
            cur.execute(
                """INSERT INTO bansos.transaksi_penyaluran (
                       id_kk, id_periode, id_anggota_penerima, id_kanal,
                       nomor_rekening_atau_resi, nominal_bantuan
                   ) VALUES (%s, %s, %s, 1, 'TEST-WAKIL-001', 200000)""",
                (id_kk, id_periode, id_anggota),
            )
        cur.execute("ROLLBACK TO SAVEPOINT sp_neg")
    test_db.rollback()


def test_oltp_pagu_terlampaui_ditolak(test_db):
    with test_db.cursor() as cur:
        cur.execute("SAVEPOINT sp_neg")
        cur.execute(
            """SELECT k.id_kk, p.id_periode, a.id_anggota, p.total_pagu_anggaran
               FROM bansos.kartu_keluarga k
               JOIN bansos.anggota_keluarga a ON a.id_kk = k.id_kk
                    AND a.is_perwakilan_pencairan AND a.deleted_at IS NULL
               JOIN bansos.periode_penyaluran p ON p.status_periode = 'AKTIF'
               WHERE NOT EXISTS (
                   SELECT 1 FROM bansos.hasil_verifikasi_kelayakan v
                   WHERE v.id_kk = k.id_kk AND v.id_periode = p.id_periode
               )
               LIMIT 1"""
        )
        id_kk, id_periode, id_anggota, pagu = cur.fetchone()
        cur.execute("SELECT id_petugas FROM bansos.petugas_lapangan LIMIT 1")
        id_petugas = cur.fetchone()[0]
        cur.execute(
            """INSERT INTO bansos.hasil_verifikasi_kelayakan (
                   id_kk, id_periode, id_petugas, tanggal_survei, status_hasil
               ) VALUES (%s, %s, %s, DATE '2026-12-06', 'LAYAK')""",
            (id_kk, id_periode, id_petugas),
        )
        with pytest.raises(errors.CheckViolation):
            cur.execute(
                """INSERT INTO bansos.transaksi_penyaluran (
                       id_kk, id_periode, id_anggota_penerima, id_kanal,
                       nomor_rekening_atau_resi, nominal_bantuan
                   ) VALUES (%s, %s, %s, 1, 'TEST-PAGU-001', %s)""",
                (id_kk, id_periode, id_anggota, pagu),
            )
        cur.execute("ROLLBACK TO SAVEPOINT sp_neg")
    test_db.rollback()


def test_oltp_log_immutable_dan_transisi_ilegal(test_db):
    with test_db.cursor() as cur:
        cur.execute("SAVEPOINT sp_neg")
        with pytest.raises(errors.IntegrityConstraintViolation):
            cur.execute("DELETE FROM bansos.log_status_penyaluran WHERE id_log = (SELECT min(id_log) FROM bansos.log_status_penyaluran)")
        cur.execute("ROLLBACK TO SAVEPOINT sp_neg")

        cur.execute("SAVEPOINT sp_neg2")
        cur.execute(
            """SELECT id_transaksi, status_terkini
               FROM bansos.transaksi_penyaluran
               WHERE status_terkini = 'DICAIRKAN' LIMIT 1"""
        )
        id_tx, st = cur.fetchone()
        with pytest.raises(errors.CheckViolation):
            cur.execute(
                """INSERT INTO bansos.log_status_penyaluran (
                       id_transaksi, status_asal, status_baru, waktu_perubahan, sumber_perubahan
                   ) VALUES (%s, %s, 'DIVALIDASI', now(), 'SISTEM')""",
                (id_tx, st),
            )
        cur.execute("ROLLBACK TO SAVEPOINT sp_neg2")
    test_db.rollback()


# ---------------------------------------------------------------------------
# 2. UJI PIPELINE: INITIAL LOAD CSV + IDEMPOTENSI + SCD2 + SOFT DELETE + ROLLBACK
# ---------------------------------------------------------------------------
def test_01_initial_load_dengan_csv_dan_rekonsiliasi(test_db):
    with test_db.cursor() as cur:
        berubah = muat_csv_bps(cur, CSV_PATH)
        assert berubah == 10
        test_db.commit()

        cur.execute("CALL etl.run_pipeline(DATE '2026-12-11', NULL, NULL)")
        status, run_id = cur.fetchone()
        test_db.commit()

        assert status == "SUKSES"
        cur.execute(
            "SELECT jumlah_dq_lulus, jumlah_dq_peringatan, jumlah_dq_gagal_kritis "
            "FROM etl.etl_run_log WHERE run_id = %s",
            (run_id,),
        )
        lulus, warn, krit = cur.fetchone()
        assert (lulus, warn, krit) == (30, 0, 0)

        cur.execute("SELECT count(*) FROM dw.fact_target_wilayah")
        assert cur.fetchone()[0] == 10

        # Validasi 08_dw_validasi.sql: semua selisih = 0
        _exec_sql_file(cur, SQL_FILES["08_dw_validasi.sql"])
        rows = cur.fetchall()
        assert all(r[3] == 0 for r in rows)


def test_02_idempotensi_tanpa_perubahan_nol_baris(test_db):
    with test_db.cursor() as cur:
        berubah = muat_csv_bps(cur, CSV_PATH)
        assert berubah == 0
        test_db.commit()

        cur.execute("CALL etl.run_pipeline(DATE '2026-12-11', NULL, NULL)")
        status, run_id = cur.fetchone()
        test_db.commit()

        assert status == "SUKSES"
        cur.execute(
            "SELECT urutan, baris_diproses FROM etl.etl_step_log "
            "WHERE run_id = %s ORDER BY urutan",
            (run_id,),
        )
        steps = dict(cur.fetchall())
        # Langkah 2, 3 (CSV), 4 (dim_tanggal), 6, 7, 8, 9, 10 (fact_target_wilayah) wajib 0
        for u in (2, 3, 4, 6, 7, 8, 9, 10):
            assert steps[u] == 0, f"Langkah {u} seharusnya memproses 0 baris, dapat {steps[u]}"


def test_03_incremental_scd2_dan_csv_update(test_db):
    with test_db.cursor() as cur:
        cur.execute("UPDATE bansos.kartu_keluarga SET skor_desil_kesejahteraan = 9 WHERE id_kk = 1")
        cur.execute(
            """UPDATE stg.raw_csv_bps_wilayah
               SET estimasi_kk_miskin = estimasi_kk_miskin + 100,
                   _hash_baris = encode(sha256('changed'::bytea), 'hex')
               WHERE kode_kabupaten_kota = '3273' AND tahun_data = 2026"""
        )
        test_db.commit()

        cur.execute("CALL etl.run_pipeline(DATE '2026-12-12', NULL, NULL)")
        status, run_id = cur.fetchone()
        test_db.commit()
        assert status == "SUKSES_PERINGATAN"  # S11 memperingatkan desil 9

        cur.execute(
            "SELECT urutan, baris_diproses FROM etl.etl_step_log WHERE run_id = %s ORDER BY urutan",
            (run_id,),
        )
        steps = dict(cur.fetchall())
        assert steps[2] == 1
        assert steps[3] == 1
        assert steps[6] == 1
        assert steps[10] == 1

        cur.execute(
            "SELECT berlaku_dari, berlaku_sampai, is_current "
            "FROM dw.dim_keluarga WHERE id_kk = 1 ORDER BY berlaku_dari"
        )
        vers = cur.fetchall()
        assert vers == [
            (date(1900, 1, 1), date(2026, 12, 11), False),
            (date(2026, 12, 12), date(9999, 12, 31), True),
        ]


def test_04_soft_delete_dan_resurvei_terpropagasi(test_db):
    with test_db.cursor() as cur:
        cur.execute(
            """UPDATE bansos.transaksi_penyaluran SET deleted_at = now()
               WHERE id_transaksi = (
                   SELECT id_transaksi FROM bansos.transaksi_penyaluran
                   WHERE status_terkini = 'DICAIRKAN' AND deleted_at IS NULL
                   ORDER BY id_transaksi LIMIT 1
               )"""
        )
        cur.execute(
            """UPDATE bansos.hasil_verifikasi_kelayakan SET deleted_at = now()
               WHERE id_verifikasi = (
                   SELECT v.id_verifikasi FROM bansos.hasil_verifikasi_kelayakan v
                   WHERE v.deleted_at IS NULL
                     AND NOT EXISTS (
                         SELECT 1 FROM bansos.transaksi_penyaluran t
                         WHERE t.id_kk = v.id_kk AND t.id_periode = v.id_periode
                     )
                   ORDER BY v.id_verifikasi LIMIT 1
               )"""
        )
        cur.execute(
            """UPDATE bansos.hasil_verifikasi_kelayakan
               SET id_petugas = (SELECT id_petugas FROM bansos.petugas_lapangan ORDER BY id_petugas DESC LIMIT 1)
               WHERE id_verifikasi = (
                   SELECT id_verifikasi FROM bansos.hasil_verifikasi_kelayakan
                   WHERE deleted_at IS NULL ORDER BY id_verifikasi DESC LIMIT 1
               )
               RETURNING id_verifikasi, id_petugas"""
        )
        ver_id, new_petugas_id = cur.fetchone()
        test_db.commit()

        cur.execute("CALL etl.run_pipeline(DATE '2026-12-12', NULL, NULL)")
        status, run_id = cur.fetchone()
        test_db.commit()
        assert status in ("SUKSES", "SUKSES_PERINGATAN")

        cur.execute(
            "SELECT jumlah_dq_gagal_kritis FROM etl.etl_run_log WHERE run_id = %s",
            (run_id,),
        )
        assert cur.fetchone()[0] == 0

        cur.execute(
            """SELECT dp.id_petugas FROM dw.fact_verifikasi fv
               JOIN dw.dim_petugas dp ON dp.petugas_key = fv.petugas_key
               WHERE fv.id_verifikasi = %s""",
            (ver_id,),
        )
        assert cur.fetchone()[0] == new_petugas_id

        _exec_sql_file(cur, SQL_FILES["08_dw_validasi.sql"])
        rows = cur.fetchall()
        assert all(r[3] == 0 for r in rows)


def test_05_rollback_otomatis_saat_dq_kritis_gagal(test_db):
    with test_db.cursor() as cur:
        cur.execute("SELECT nilai_watermark FROM etl.vw_watermark WHERE nama_tabel = 'kartu_keluarga'")
        wm_before = cur.fetchone()[0]

        # Korupsi DW agar D03 gagal kritis + ubah 1 baris sumber
        cur.execute(
            "INSERT INTO dw.fact_verifikasi VALUES (-1, 1, 1, 1, 1, 1, 20261206, "
            "'LAYAK', 'KUNJUNGAN_RUMAH', true, false, false)"
        )
        cur.execute("UPDATE bansos.kartu_keluarga SET skor_desil_kesejahteraan = 2 WHERE id_kk = 2")
        test_db.commit()

        cur.execute("CALL etl.run_pipeline(DATE '2026-12-12', NULL, NULL)")
        status, run_id = cur.fetchone()
        test_db.commit()

        assert status == "GAGAL"
        cur.execute("SELECT nilai_watermark FROM etl.vw_watermark WHERE nama_tabel = 'kartu_keluarga'")
        assert cur.fetchone()[0] == wm_before

        cur.execute("SELECT count(*) FROM dw.dim_keluarga WHERE id_kk = 2")
        assert cur.fetchone()[0] == 1

        # Bersihkan baris korupsi & pastikan run berikutnya memulihkan perubahan KK=2
        cur.execute("DELETE FROM dw.fact_verifikasi WHERE id_verifikasi = -1")
        test_db.commit()

        cur.execute("CALL etl.run_pipeline(DATE '2026-12-12', NULL, NULL)")
        status2, _ = cur.fetchone()
        test_db.commit()
        assert status2 in ("SUKSES", "SUKSES_PERINGATAN")
