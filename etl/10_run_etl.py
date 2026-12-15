#!/usr/bin/env python3
"""
Runner ETL OLTP (schema bansos) -> DW (schema dw) melalui pipeline teraudit etl.run_pipeline()

Skrip ini memanggil prosedur SQL `etl.run_pipeline()` (file 12_staging_incremental.sql) lalu:
  1. membaca status run, hasil tiap langkah ETL, dan pemeriksaan data quality (DQ) dari schema `etl`,
  2. menampilkannya di terminal dan menulisnya ke file log,
  3. keluar dengan kode yang bisa dibaca Task Scheduler (lihat bawah),
  4. bisa dijadwalkan sendiri (mode harian atau interval) tanpa library tambahan.

Seluruh pencatatan (etl_run_log, etl_step_log, dq_result) dilakukan di dalam database, jadi run lewat
skrip ini dan lewat DataGrip (CALL etl.run_pipeline();) tercatat di tabel yang sama.

Prasyarat:  pip install -r requirements.txt
            file 01..07, 11_etl_audit_dq.sql, dan 12_staging_incremental.sql sudah dijalankan.

Contoh (Windows PowerShell / terminal VS Code):
  python etl/10_run_etl.py                                   # jalan sekali
  python etl/10_run_etl.py --tanggal-efektif 2026-12-10      # tanggal efektif SCD Tipe 2
  python etl/10_run_etl.py --jadwal harian --jam 02:00       # tiap hari pukul 02:00 (terminal tetap terbuka)
  python etl/10_run_etl.py --jadwal interval --menit 30      # tiap 30 menit
  python etl/10_run_etl.py --gagal-jika-peringatan           # peringatan DQ dianggap kegagalan (kode 3)

Koneksi dibaca dari argumen atau variabel lingkungan PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD.

Kode keluar:
  0 = SUKSES / SUKSES_PERINGATAN
  1 = error koneksi atau SQL
  2 = pipeline GAGAL (DQ kritis atau error ETL; perubahan DW dibatalkan oleh database)
  3 = SUKSES_PERINGATAN dan opsi --gagal-jika-peringatan aktif
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import psycopg2
from psycopg2 import errors

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CSV_PATH = ROOT_DIR / "data" / "referensi_bps_wilayah.csv"
DEFAULT_LOG_PATH = ROOT_DIR / "logs" / "etl_dw.log"

log = logging.getLogger("etl_dw")


def setup_logging(path: str) -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", "%Y-%m-%d %H:%M:%S")
    log.setLevel(logging.INFO)
    for h in (logging.StreamHandler(sys.stdout), logging.FileHandler(path, encoding="utf-8")):
        h.setFormatter(fmt)
        log.addHandler(h)


def tampilkan_hasil(cur, run_id: int) -> tuple[str, int, int]:
    """Baca ringkasan run, langkah, dan DQ dari schema etl. Mengembalikan (status, n_peringatan, n_kritis)."""
    cur.execute("""SELECT status, durasi_detik, jumlah_dq_lulus, jumlah_dq_peringatan,
                          jumlah_dq_gagal_kritis, pesan_error
                   FROM etl.etl_run_log WHERE run_id = %s""", (run_id,))
    status, durasi, lulus, warn, krit, pesan = cur.fetchone()
    log.info("Run #%s | status=%s | durasi=%s dtk | DQ: lulus=%s, peringatan=%s, kritis=%s",
             run_id, status, durasi, lulus, warn, krit)

    cur.execute("""SELECT urutan, nama_langkah, durasi_detik, baris_sebelum, baris_sesudah, baris_ditambah,
                          status, baris_diproses
                   FROM etl.etl_step_log WHERE run_id = %s ORDER BY urutan""", (run_id,))
    for u, nama, dur, sbl, ssd, tmb, st, proc in cur.fetchall():
        ssd_txt = str(ssd) if ssd is not None else "-"
        tmb_txt = f"{tmb:+d}" if tmb is not None else "-"
        proc_txt = f" | diproses={proc}" if proc is not None else ""
        log.info("  langkah %s %-46s %-5s %6s dtk | baris %s -> %s (%s)%s",
                 u, nama, st, dur, sbl, ssd_txt, tmb_txt, proc_txt)

    cur.execute("""SELECT r.tahap, r.kode_aturan, r.severity, r.deskripsi, x.jumlah_pelanggaran
                   FROM etl.dq_result x JOIN etl.dq_rule r USING (rule_id)
                   WHERE x.run_id = %s AND x.status = 'GAGAL' ORDER BY r.tahap DESC, r.kode_aturan""", (run_id,))
    for tahap, kode, sev, desk, jml in cur.fetchall():
        (log.error if sev == "KRITIS" else log.warning)(
            "  DQ %s [%s/%s] %s -> %s pelanggaran", kode, tahap, sev, desk, jml)
    if pesan:
        log.error("Pesan error: %s", pesan)
    return status, warn or 0, krit or 0


def muat_csv_bps(cur, csv_path: Path) -> int:
    """Muat CSV referensi BPS ke stg.raw_csv_bps_wilayah secara inkremental berbasis hash baris."""
    cur.execute("SELECT to_regclass('stg.raw_csv_bps_wilayah')")
    if cur.fetchone()[0] is None:
        log.warning("Tabel stg.raw_csv_bps_wilayah belum ada; lewati muat CSV (jalankan 13_csv_source_bps.sql).")
        return 0
    if not csv_path.exists():
        raise FileNotFoundError(f"File CSV tidak ditemukan: {csv_path}")

    berubah = 0
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            kode = row["kode_kabupaten_kota"].strip()
            nama = row["nama_kabupaten_kota"].strip()
            tahun = int(row["tahun_data"])
            est = int(row["estimasi_kk_miskin"])
            persen = row["persen_kemiskinan"].strip()
            target = row["target_cakupan_persen"].strip()
            sumber = row["sumber_data"].strip()
            kanonik = f"{kode}|{nama}|{tahun}|{est}|{persen}|{target}|{sumber}"
            h = hashlib.sha256(kanonik.encode("utf-8")).hexdigest()
            cur.execute(
                """INSERT INTO stg.raw_csv_bps_wilayah (
                       kode_kabupaten_kota, nama_kabupaten_kota, tahun_data,
                       estimasi_kk_miskin, persen_kemiskinan, target_cakupan_persen,
                       sumber_data, _hash_baris, _sumber_file, _dimuat_pada
                   )
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp())
                   ON CONFLICT (kode_kabupaten_kota, tahun_data) DO UPDATE SET
                       nama_kabupaten_kota   = EXCLUDED.nama_kabupaten_kota,
                       estimasi_kk_miskin    = EXCLUDED.estimasi_kk_miskin,
                       persen_kemiskinan     = EXCLUDED.persen_kemiskinan,
                       target_cakupan_persen = EXCLUDED.target_cakupan_persen,
                       sumber_data           = EXCLUDED.sumber_data,
                       _hash_baris           = EXCLUDED._hash_baris,
                       _sumber_file          = EXCLUDED._sumber_file,
                       _dimuat_pada          = EXCLUDED._dimuat_pada
                   WHERE stg.raw_csv_bps_wilayah._hash_baris IS DISTINCT FROM EXCLUDED._hash_baris
                   RETURNING 1""",
                (kode, nama, tahun, est, persen, target, sumber, h, csv_path.name),
            )
            if cur.fetchone():
                berubah += 1
    log.info("CSV %s -> stg.raw_csv_bps_wilayah (%s baris berubah)", csv_path.name, berubah)
    return berubah


def jalankan_sekali(
    conn_kwargs: dict,
    tanggal_efektif: date | None,
    gagal_jika_peringatan: bool,
    csv_path: Path | None = None,
) -> int:
    try:
        conn = psycopg2.connect(**conn_kwargs)
    except psycopg2.Error as e:
        log.error("Gagal terhubung ke database: %s", str(e).strip())
        return 1
    try:
        with conn.cursor() as cur:
            if csv_path is not None:
                muat_csv_bps(cur, csv_path)
                conn.commit()
            log.info("Memanggil etl.run_pipeline (tanggal efektif SCD2: %s)", tanggal_efektif or "hari ini")
            if tanggal_efektif:
                cur.execute("CALL etl.run_pipeline(%s, NULL, NULL)", (tanggal_efektif,))
            else:
                cur.execute("CALL etl.run_pipeline()")
            status, run_id = cur.fetchone()
            conn.commit()          # catatan run tersimpan, juga saat status GAGAL

            ringkas_status, warn, krit = tampilkan_hasil(cur, run_id)
            conn.commit()

        if status == "GAGAL":
            log.error("Pipeline GAGAL. Perubahan DW dibatalkan oleh database; lihat etl.vw_dq_run_terakhir.")
            return 2
        if status == "SUKSES_PERINGATAN":
            log.warning("Pipeline selesai dengan %s peringatan DQ.", warn)
            return 3 if gagal_jika_peringatan else 0
        log.info("Pipeline SUKSES.")
        return 0
    except FileNotFoundError as e:
        conn.rollback()
        log.error("%s", e)
        return 1
    except (errors.UndefinedFunction, errors.InvalidSchemaName):
        conn.rollback()
        log.error("Prosedur etl.run_pipeline tidak ditemukan. Jalankan 11_etl_audit_dq.sql dan 12_staging_incremental.sql terlebih dahulu.")
        return 1
    except psycopg2.Error as e:
        conn.rollback()
        log.error("Error SQL: %s", str(e).strip())
        return 1
    finally:
        conn.close()


def detik_ke_jadwal_berikut(jam: str) -> float:
    h, m = (int(x) for x in jam.split(":"))
    now = datetime.now()
    target = now.replace(hour=h, minute=m, second=0, microsecond=0)
    if target <= now:
        target += timedelta(days=1)
    return (target - now).total_seconds()


def main() -> int:
    ap = argparse.ArgumentParser(description="Runner pipeline ETL teraudit OLTP -> DW Bansos",
                                 formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    ap.add_argument("--host", default=os.getenv("PGHOST", "127.0.0.1"))
    ap.add_argument("--port", default=os.getenv("PGPORT", "5432"))
    ap.add_argument("--dbname", default=os.getenv("PGDATABASE", "bansos"))
    ap.add_argument("--user", default=os.getenv("PGUSER", "postgres"))
    ap.add_argument("--password", default=os.getenv("PGPASSWORD"),
                    help="password database (wajib via --password atau env PGPASSWORD)")
    ap.add_argument("--csv", type=Path, default=DEFAULT_CSV_PATH,
                    help="path CSV referensi BPS wilayah (default: data/referensi_bps_wilayah.csv)")
    ap.add_argument("--skip-csv", action="store_true", help="lewati muat CSV sebelum run_pipeline")
    ap.add_argument("--tanggal-efektif", type=date.fromisoformat, default=None,
                    help="YYYY-MM-DD, tanggal berlaku versi baru SCD Tipe 2 (default: hari ini)")
    ap.add_argument("--gagal-jika-peringatan", action="store_true",
                    help="keluar dengan kode 3 bila ada peringatan DQ")
    ap.add_argument("--jadwal", choices=["sekali", "harian", "interval"], default="sekali")
    ap.add_argument("--jam", default="02:00", help="HH:MM untuk --jadwal harian")
    ap.add_argument("--menit", type=float, default=30, help="selang menit untuk --jadwal interval")
    ap.add_argument("--log", default=str(DEFAULT_LOG_PATH), help="file log (default: logs/etl_dw.log)")
    a = ap.parse_args()

    setup_logging(a.log)
    if not a.password:
        log.error("Password database wajib diisi melalui --password atau variabel lingkungan PGPASSWORD.")
        return 1
    kw = dict(host=a.host, port=a.port, dbname=a.dbname, user=a.user, password=a.password, connect_timeout=10)
    csv_path = None if a.skip_csv else a.csv

    if a.jadwal == "sekali":
        return jalankan_sekali(kw, a.tanggal_efektif, a.gagal_jika_peringatan, csv_path)

    log.info("Mode terjadwal: %s. Tekan Ctrl+C untuk berhenti.",
             f"harian pukul {a.jam}" if a.jadwal == "harian" else f"tiap {a.menit:g} menit")
    try:
        while True:
            if a.jadwal == "harian":
                tunggu = detik_ke_jadwal_berikut(a.jam)
                log.info("Eksekusi berikutnya dalam %.0f menit (pukul %s)", tunggu / 60, a.jam)
                time.sleep(tunggu)
            kode = jalankan_sekali(kw, a.tanggal_efektif, a.gagal_jika_peringatan, csv_path)
            if kode != 0:
                log.warning("Eksekusi berakhir dengan kode %s; jadwal tetap berjalan.", kode)
            if a.jadwal == "interval":
                time.sleep(a.menit * 60)
    except KeyboardInterrupt:
        try:
            log.info("Dihentikan oleh pengguna.")
        except KeyboardInterrupt:
            pass
        return 0


if __name__ == "__main__":
    sys.exit(main())
