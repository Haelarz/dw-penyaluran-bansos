#!/usr/bin/env python3
"""
Panel Admin Web: Pipeline ETL, Data Quality & Query Runner — DW Bansos
======================================================================
Panel terpisah (khusus Admin Data / etl_user) untuk:
  1. Memantau status pembaruan data terakhir (Data Freshness) & statistik live 5 tahap ETL.
  2. Menjalankan & menjadwalkan pipeline ETL otomatis (Harian / Interval Menit atau Detik)
     secara persisten (tersimpan di logs/etl_schedule.json) dengan countdown & log live.
  3. Memeriksa detail langkah ETL, watermark inkremental, dan 30 aturan Data Quality.
  4. Menjalankan kueri SQL read-only (preset kisi-kisi Q1-Q4, KPI, SCD2, DQ, atau kueri bebas)
     serta melihat hasil tabelnya secara langsung.

Tanpa dependensi tambahan di luar `requirements.txt` (hanya stdlib + psycopg2).

Cara menjalankan (PowerShell):
  python app/16_etl_admin_panel.py
Lalu buka: http://localhost:8500
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sys
import threading
import time
from datetime import date, datetime, timedelta
from decimal import Decimal
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import psycopg2
from psycopg2.extras import RealDictCursor

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_CSV_PATH = ROOT_DIR / "data" / "referensi_bps_wilayah.csv"
ENV_PATH = ROOT_DIR / ".env"
SCHEDULE_STATE_PATH = ROOT_DIR / "logs" / "etl_schedule.json"
DEFAULT_METABASE_URL = "http://localhost:3000/dashboard/2-monitoring-penyaluran-bansos"


def muat_env_file() -> None:
    """Baca file .env di root proyek (sudah di-.gitignore) agar panel terhubung otomatis."""
    if not ENV_PATH.exists():
        return
    for baris in ENV_PATH.read_text(encoding="utf-8").splitlines():
        baris = baris.strip()
        if not baris or baris.startswith("#") or "=" not in baris:
            continue
        k, v = baris.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def simpan_env_file(cfg: dict[str, Any]) -> None:
    """Simpan konfigurasi koneksi ke .env (diabaikan git) agar sesi berikutnya otomatis terhubung."""
    lines = [
        f"PGHOST={cfg['host']}",
        f"PGPORT={cfg['port']}",
        f"PGDATABASE={cfg['dbname']}",
        f"PGUSER={cfg['user']}",
        f"PGPASSWORD={cfg['password']}",
        f"ETL_JADWAL={SCHEDULE['mode']}",
        f"ETL_JAM={SCHEDULE['jam']}",
        f"ETL_INTERVAL={SCHEDULE['interval_nilai']}",
        f"ETL_UNIT={SCHEDULE['interval_unit']}",
        "ETL_SAAT_START=0",
    ]
    ENV_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")


muat_env_file()
DB_CONFIG: dict[str, Any] = {
    "host": os.getenv("PGHOST", "127.0.0.1"),
    "port": int(os.getenv("PGPORT", "5432")),
    "dbname": os.getenv("PGDATABASE", "bansos"),
    "user": os.getenv("PGUSER", "postgres"),
    "password": os.getenv("PGPASSWORD", ""),
}

ETL_LOCK = threading.Lock()
ETL_RUNNING = False
LAST_RUN_LOGS: list[str] = []
LAST_RUN_SOURCE: str = "-"

# Penjadwal ETL persisten (mode: nonaktif | harian | interval)
SCHEDULE: dict[str, Any] = {
    "mode": os.getenv("ETL_JADWAL", "harian"),
    "jam": os.getenv("ETL_JAM", "02:00"),
    "interval_nilai": int(os.getenv("ETL_INTERVAL", "30")),
    "interval_unit": os.getenv("ETL_UNIT", "menit"),  # "menit" atau "detik"
    "next_run": None,
    "last_result": None,
}
SCHEDULE_LOCK = threading.Lock()


def hitung_next_run(mode: str, jam: str, interval_nilai: int, interval_unit: str) -> datetime | None:
    now = datetime.now()
    if mode == "harian":
        h, m = (int(x) for x in jam.split(":"))
        if not (0 <= h <= 23 and 0 <= m <= 59):
            raise ValueError("Jam harus 00:00 sampai 23:59.")
        target = now.replace(hour=h, minute=m, second=0, microsecond=0)
        if target <= now:
            target += timedelta(days=1)
        return target
    if mode == "interval":
        if interval_nilai < 1:
            raise ValueError("Interval minimal 1.")
        if interval_unit == "detik":
            if interval_nilai < 10:
                raise ValueError("Interval detik minimal 10 detik.")
            return now + timedelta(seconds=interval_nilai)
        return now + timedelta(minutes=interval_nilai)
    return None


def muat_jadwal_persisten() -> None:
    if not SCHEDULE_STATE_PATH.exists():
        return
    try:
        saved = json.loads(SCHEDULE_STATE_PATH.read_text(encoding="utf-8"))
        mode = saved.get("mode", SCHEDULE["mode"])
        jam = saved.get("jam", SCHEDULE["jam"])
        nilai = int(saved.get("interval_nilai", SCHEDULE["interval_nilai"]))
        unit = saved.get("interval_unit", SCHEDULE["interval_unit"])
        if mode in ("nonaktif", "harian", "interval"):
            SCHEDULE["mode"] = mode
            SCHEDULE["jam"] = jam
            SCHEDULE["interval_nilai"] = nilai
            SCHEDULE["interval_unit"] = unit if unit in ("menit", "detik") else "menit"
            SCHEDULE["last_result"] = saved.get("last_result")
    except Exception:
        pass


def simpan_jadwal_persisten() -> None:
    try:
        SCHEDULE_STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "mode": SCHEDULE["mode"],
            "jam": SCHEDULE["jam"],
            "interval_nilai": SCHEDULE["interval_nilai"],
            "interval_unit": SCHEDULE["interval_unit"],
            "last_result": SCHEDULE["last_result"],
        }
        SCHEDULE_STATE_PATH.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    except Exception:
        pass


def scheduler_loop() -> None:
    """Thread latar belakang: memicu ETL otomatis saat waktu jadwal tiba."""
    while True:
        time.sleep(1)
        with SCHEDULE_LOCK:
            nxt = SCHEDULE["next_run"]
            mode = SCHEDULE["mode"]
            due = mode != "nonaktif" and nxt is not None and datetime.now() >= nxt
            jam = SCHEDULE["jam"]
            nilai = SCHEDULE["interval_nilai"]
            unit = SCHEDULE["interval_unit"]
        if not due:
            continue
        res = trigger_etl(None, True, sumber="JADWAL OTOMATIS")
        with SCHEDULE_LOCK:
            SCHEDULE["last_result"] = {
                "waktu": datetime.now().isoformat(timespec="seconds"),
                "ok": res.get("ok"),
                "status": res.get("status") or res.get("error"),
                "run_id": res.get("run_id"),
                "elapsed_sec": res.get("elapsed_sec"),
            }
            SCHEDULE["next_run"] = hitung_next_run(SCHEDULE["mode"], jam, nilai, unit)
            simpan_jadwal_persisten()


def json_default(obj: Any) -> Any:
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, Decimal):
        return float(obj)
    return str(obj)


def get_conn():
    if not DB_CONFIG.get("password"):
        raise ValueError("Password database belum diatur. Masukkan di tab Koneksi Database (bisa disimpan ke .env).")
    return psycopg2.connect(
        host=DB_CONFIG["host"],
        port=DB_CONFIG["port"],
        dbname=DB_CONFIG["dbname"],
        user=DB_CONFIG["user"],
        password=DB_CONFIG["password"],
        connect_timeout=8,
    )


def muat_csv_bps(cur, csv_path: Path) -> tuple[int, str]:
    """Muat CSV referensi BPS ke stg.raw_csv_bps_wilayah secara inkremental berbasis hash."""
    cur.execute("SELECT to_regclass('stg.raw_csv_bps_wilayah')")
    if cur.fetchone()[0] is None:
        return 0, "Tabel stg.raw_csv_bps_wilayah belum ada; muat CSV dilewati."
    if not csv_path.exists():
        raise FileNotFoundError(f"File CSV tidak ditemukan: {csv_path}")

    berubah = 0
    total = 0
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            total += 1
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
    return berubah, f"CSV {csv_path.name}: {total} baris dicek, {berubah} baris baru/berubah dimuat ke staging."


def fetch_layer_stats(cur) -> dict[str, Any]:
    """Ambil statistik live (jumlah tabel/view & total baris aktual) tiap lapisan arsitektur."""
    cur.execute("""
        SELECT table_schema,
               count(*) FILTER (WHERE table_type = 'BASE TABLE') AS n_tables,
               count(*) FILTER (WHERE table_type = 'VIEW')       AS n_views
        FROM information_schema.tables
        WHERE table_schema IN ('bansos', 'stg', 'dw', 'mart', 'etl')
        GROUP BY table_schema
    """)
    meta = {r["table_schema"]: dict(r) for r in cur.fetchall()}

    cur.execute("""
        SELECT schemaname, COALESCE(sum(n_live_tup), 0)::bigint AS live_rows
        FROM pg_stat_user_tables
        WHERE schemaname IN ('bansos', 'stg', 'dw', 'mart', 'etl')
        GROUP BY schemaname
    """)
    rows_map = {r["schemaname"]: int(r["live_rows"]) for r in cur.fetchall()}

    def _safe_count(tbl: str) -> int:
        cur.execute("SELECT to_regclass(%s) AS r", (tbl,))
        if cur.fetchone()["r"] is None:
            return 0
        cur.execute(f"SELECT count(*) AS c FROM {tbl}")
        return int(cur.fetchone()["c"])

    return {
        "oltp_tables": meta.get("bansos", {}).get("n_tables", 0),
        "oltp_rows": rows_map.get("bansos", 0),
        "csv_rows": _safe_count("stg.raw_csv_bps_wilayah"),
        "stg_tables": meta.get("stg", {}).get("n_tables", 0),
        "stg_rows": rows_map.get("stg", 0),
        "dw_tables": meta.get("dw", {}).get("n_tables", 0),
        "dw_rows": rows_map.get("dw", 0),
        "dw_fact_penyaluran": _safe_count("dw.fact_penyaluran"),
        "dw_dim_keluarga": _safe_count("dw.dim_keluarga"),
        "mart_views": meta.get("mart", {}).get("n_views", 0),
        "mart_tables": meta.get("mart", {}).get("n_tables", 0),
    }


def fetch_overview() -> dict[str, Any]:
    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            SELECT run_id, pipeline, waktu_mulai, waktu_selesai, durasi_detik,
                   status, tanggal_efektif, jumlah_dq_lulus,
                   jumlah_dq_peringatan, jumlah_dq_gagal_kritis, pesan_error
            FROM etl.etl_run_log
            ORDER BY run_id DESC
            LIMIT 10
        """)
        riwayat = [dict(r) for r in cur.fetchall()]
        latest = riwayat[0] if riwayat else None

        langkah = []
        dq_rules = []
        if latest:
            cur.execute("""
                SELECT urutan, nama_langkah, durasi_detik, baris_sebelum,
                       baris_sesudah, baris_ditambah, baris_diproses, status
                FROM etl.etl_step_log
                WHERE run_id = %s
                ORDER BY urutan
            """, (latest["run_id"],))
            langkah = [dict(r) for r in cur.fetchall()]

            cur.execute("""
                SELECT r.tahap, r.kode_aturan, r.severity, r.deskripsi,
                       x.jumlah_pelanggaran, x.status
                FROM etl.dq_result x
                JOIN etl.dq_rule r USING (rule_id)
                WHERE x.run_id = %s
                ORDER BY
                    CASE r.tahap WHEN 'SUMBER' THEN 1 WHEN 'STG' THEN 2 ELSE 3 END,
                    r.kode_aturan
            """, (latest["run_id"],))
            dq_rules = [dict(r) for r in cur.fetchall()]

        cur.execute("""
            SELECT nama_tabel, tipe, kolom, nilai_watermark, diperbarui_pada
            FROM etl.vw_watermark
            ORDER BY nama_tabel
        """)
        watermarks = [dict(r) for r in cur.fetchall()]

        kpi = None
        cur.execute("SELECT to_regclass('mart.vw_ringkasan_kpi_utama') AS r")
        if cur.fetchone()["r"] is not None:
            cur.execute("SELECT * FROM mart.vw_ringkasan_kpi_utama")
            row = cur.fetchone()
            kpi = dict(row) if row else None

        layer_stats = fetch_layer_stats(cur)

        with SCHEDULE_LOCK:
            sch_snap = dict(SCHEDULE)
            if sch_snap.get("next_run") is not None:
                rem = max(0, int((sch_snap["next_run"] - datetime.now()).total_seconds()))
                sch_snap["remaining_sec"] = rem
            else:
                sch_snap["remaining_sec"] = None

        return {
            "connected": True,
            "server_time": datetime.now().isoformat(timespec="seconds"),
            "db_user": DB_CONFIG["user"],
            "db_name": DB_CONFIG["dbname"],
            "db_host": f"{DB_CONFIG['host']}:{DB_CONFIG['port']}",
            "etl_running": ETL_RUNNING,
            "last_logs": list(LAST_RUN_LOGS),
            "last_source": LAST_RUN_SOURCE,
            "latest_run": latest,
            "riwayat": riwayat,
            "langkah": langkah,
            "dq_rules": dq_rules,
            "watermarks": watermarks,
            "kpi": kpi,
            "layer_stats": layer_stats,
            "metabase_url": DEFAULT_METABASE_URL,
            "schedule": sch_snap,
            "query_presets": QUERY_PRESETS,
        }


QUERY_PRESETS: list[dict[str, str]] = [
    {
        "id": "q1",
        "title": "Q1 — Total Dana Tersalur per Bulan & Program (DW)",
        "desc": "Menjawab kebutuhan bisnis Q1: tren pencairan dana per bulan & program (887 tx = Rp 449.925.000).",
        "sql": (
            "SELECT dt.tahun_bulan AS bulan, p.kode_program AS program,\n"
            "       count(*) AS transaksi_cair,\n"
            "       sum(f.nominal_dicairkan) AS total_dana_cair\n"
            "FROM dw.fact_penyaluran f\n"
            "JOIN dw.dim_tanggal dt ON dt.date_key = f.tanggal_cair_key\n"
            "JOIN dw.dim_program p  ON p.program_key = f.program_key\n"
            "WHERE f.is_dicairkan\n"
            "GROUP BY 1, 2\n"
            "ORDER BY 1, 2;"
        ),
    },
    {
        "id": "q2",
        "title": "Q2 — Persentase Kegagalan per Kanal & Alasan Terbanyak (Mart)",
        "desc": "Menjawab kebutuhan bisnis Q2: perbandingan tingkat gagal per kanal penyalur & alasan utama.",
        "sql": (
            "SELECT nama_kanal, total_transaksi, persen_pernah_gagal,\n"
            "       persen_gagal_final, alasan_terbanyak, jumlah_kejadian_terbanyak\n"
            "FROM mart.vw_panel_2_kegagalan_kanal\n"
            "ORDER BY persen_pernah_gagal DESC;"
        ),
    },
    {
        "id": "q3",
        "title": "Q3 — Rata-rata Lama Pengajuan ke Cair / SLA (Mart)",
        "desc": "Menjawab kebutuhan bisnis Q3: kecepatan pencairan (SLA hari) per program & kanal.",
        "sql": (
            "SELECT kode_program, nama_kanal,\n"
            "       round(avg(rata_rata_hari_cair), 2) AS rata_rata_hari_cair,\n"
            "       min(tercepat_hari) AS tercepat_hari,\n"
            "       max(terlama_hari) AS terlama_hari\n"
            "FROM mart.vw_panel_3_sla_pencairan\n"
            "GROUP BY kode_program, nama_kanal\n"
            "ORDER BY kode_program, rata_rata_hari_cair DESC;"
        ),
    },
    {
        "id": "q4",
        "title": "Q4 — Verifikasi & Penerima Bantuan per Desil (Mart)",
        "desc": "Menjawab kebutuhan bisnis Q4: ketepatan sasaran KK per kelompok desil kesejahteraan.",
        "sql": (
            "SELECT label_desil, kk_diverifikasi, kk_layak,\n"
            "       kk_menerima_bantuan, kk_pernah_tidak_layak\n"
            "FROM mart.vw_panel_4_desil_verifikasi\n"
            "ORDER BY skor_desil_kesejahteraan NULLS LAST;"
        ),
    },
    {
        "id": "kpi",
        "title": "KPI Divisi — Scoreboard KPI vs Target (Mart)",
        "desc": "Capaian seluruh 9 KPI lintas 4 divisi (Penyaluran, Anggaran, Verifikasi, Pusdatin).",
        "sql": (
            "SELECT divisi, pemilik_data, nama_kpi, nilai_aktual,\n"
            "       operator_uji || ' ' || target_nilai || ' ' || satuan AS target,\n"
            "       status_kpi, sumber_target\n"
            "FROM mart.vw_kpi_per_divisi\n"
            "ORDER BY kode_kpi;"
        ),
    },
    {
        "id": "scd2",
        "title": "SCD Tipe 2 — Riwayat Versi Dimensi Keluarga (DW)",
        "desc": "Bukti desain riwayat SCD Tipe 2 pada dw.dim_keluarga (tanpa kolom PII NIK/nama).",
        "sql": (
            "SELECT keluarga_key, id_kk, skor_desil_kesejahteraan, kelompok_desil,\n"
            "       jumlah_anggota, berlaku_dari, berlaku_sampai, is_current\n"
            "FROM dw.dim_keluarga\n"
            "ORDER BY id_kk, berlaku_dari\n"
            "LIMIT 25;"
        ),
    },
    {
        "id": "bps",
        "title": "Sumber Kedua CSV BPS — Cakupan Wilayah vs Estimasi Kemiskinan (Mart)",
        "desc": "Integrasi sumber CSV BPS dengan data DW untuk mengukur cakupan penerima per kab/kota.",
        "sql": (
            "SELECT nama_provinsi, nama_kabupaten_kota, estimasi_kk_miskin,\n"
            "       kk_desil_1_4_dw, kk_penerima_cair,\n"
            "       persen_cakupan_desil_1_4, persen_cakupan_vs_bps\n"
            "FROM mart.vw_pusdatin_cakupan_wilayah\n"
            "ORDER BY nama_provinsi, nama_kabupaten_kota;"
        ),
    },
]

FORBIDDEN_SQL_RE = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE|CREATE|GRANT|REVOKE|CALL|COPY|DO)\b",
    re.IGNORECASE,
)


def jalankan_query_readonly(sql: str) -> dict[str, Any]:
    """Jalankan kueri SELECT/WITH read-only dengan batas 500 baris untuk eksplorasi & demo."""
    cleaned = (sql or "").strip()
    if not cleaned:
        raise ValueError("Kueri SQL tidak boleh kosong.")
    # Hapus komentar SQL sebelum validasi kata kunci
    no_comment = re.sub(r"--[^\n]*", "", cleaned)
    no_comment = re.sub(r"/\*.*?\*/", "", no_comment, flags=re.S).strip()
    if not re.match(r"^(SELECT|WITH|EXPLAIN)\b", no_comment, re.IGNORECASE):
        raise ValueError("Hanya kueri baca (SELECT / WITH / EXPLAIN) yang diizinkan di panel ini.")
    if FORBIDDEN_SQL_RE.search(no_comment):
        raise ValueError("Kata kunci modifikasi data (INSERT/UPDATE/DELETE/DDL/CALL) diblokir demi keamanan.")
    # Cegah multi-statement
    if ";" in no_comment.rstrip(";"):
        raise ValueError("Jalankan satu pernyataan SQL dalam satu waktu.")

    t0 = time.perf_counter()
    with get_conn() as conn:
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor() as cur:
            cur.execute("SET statement_timeout = '10s'")
            cur.execute(cleaned)
            cols = [d[0] for d in cur.description] if cur.description else []
            fetched = cur.fetchmany(501)
            truncated = len(fetched) > 500
            rows = [list(r) for r in fetched[:500]]
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
    return {
        "ok": True,
        "query": cleaned,
        "columns": cols,
        "rows": rows,
        "row_count": len(rows),
        "truncated": truncated,
        "elapsed_ms": elapsed_ms,
    }


def trigger_etl(tanggal_efektif: str | None, load_csv: bool, sumber: str = "MANUAL") -> dict[str, Any]:
    global ETL_RUNNING, LAST_RUN_LOGS, LAST_RUN_SOURCE
    if not ETL_LOCK.acquire(blocking=False):
        return {"ok": False, "error": "Pipeline ETL sedang berjalan. Tunggu hingga selesai."}

    ETL_RUNNING = True
    LAST_RUN_SOURCE = sumber
    logs: list[str] = []
    t0 = time.perf_counter()
    try:
        ts = lambda: datetime.now().strftime("%H:%M:%S")
        logs.append(f"[{ts()}] [{sumber}] Menghubungkan ke PostgreSQL ({DB_CONFIG['user']}@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']})...")
        conn = get_conn()
        try:
            with conn.cursor() as cur:
                if load_csv:
                    logs.append(f"[{ts()}] Tahap 1: Memuat sumber kedua CSV BPS ({DEFAULT_CSV_PATH.name})...")
                    _, msg = muat_csv_bps(cur, DEFAULT_CSV_PATH)
                    conn.commit()
                    logs.append(f"[{ts()}] {msg}")
                else:
                    logs.append(f"[{ts()}] Tahap 1: Muat CSV BPS dilewati sesuai pilihan.")

                tgl_obj = date.fromisoformat(tanggal_efektif) if tanggal_efektif else None
                logs.append(f"[{ts()}] Tahap 2: Memanggil etl.run_pipeline(tanggal_efektif={tgl_obj or 'hari ini'})...")
                if tgl_obj:
                    cur.execute("CALL etl.run_pipeline(%s, NULL, NULL)", (tgl_obj,))
                else:
                    cur.execute("CALL etl.run_pipeline()")
                status, run_id = cur.fetchone()
                conn.commit()

                cur.execute("""
                    SELECT durasi_detik, jumlah_dq_lulus, jumlah_dq_peringatan,
                           jumlah_dq_gagal_kritis, pesan_error
                    FROM etl.etl_run_log WHERE run_id = %s
                """, (run_id,))
                dur, lulus, warn, krit, err = cur.fetchone()
                logs.append(
                    f"[{ts()}] Run #{run_id} selesai -> status={status} | durasi={dur} dtk | "
                    f"DQ Lulus={lulus}, Peringatan={warn}, Gagal Kritis={krit}"
                )

                cur.execute("""
                    SELECT urutan, nama_langkah, status, durasi_detik, baris_diproses, baris_ditambah
                    FROM etl.etl_step_log WHERE run_id = %s ORDER BY urutan
                """, (run_id,))
                for u, nama, st, sdur, proc, tmb in cur.fetchall():
                    extra = f"diproses={proc}" if proc is not None else f"tambah={tmb}"
                    logs.append(f"    • Langkah {u:02d}: {nama} [{st}, {sdur} dtk, {extra}]")

                if err:
                    logs.append(f"[{ts()}] ERROR: {err}")

                elapsed = round(time.perf_counter() - t0, 2)
                logs.append(f"[{ts()}] Total waktu eksekusi panel: {elapsed} dtk. Data Warehouse & Metabase telah diperbarui.")
                LAST_RUN_LOGS = list(logs)
                return {
                    "ok": status != "GAGAL",
                    "run_id": run_id,
                    "status": status,
                    "elapsed_sec": elapsed,
                    "logs": logs,
                }
        finally:
            conn.close()
    except Exception as exc:
        logs.append(f"[ERROR] {exc}")
        LAST_RUN_LOGS = list(logs)
        return {"ok": False, "error": str(exc), "logs": logs}
    finally:
        ETL_RUNNING = False
        ETL_LOCK.release()


HTML_PAGE = r"""<!DOCTYPE html>
<html lang="id">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Panel Admin Pipeline ETL, DQ &amp; Query Runner — DW Bansos</title>
<style>
  :root {
    --sidebar-bg: #182230;
    --sidebar-hover: #243347;
    --bg: #f1f5f9;
    --card: #ffffff;
    --text: #1e293b;
    --muted: #64748b;
    --border: #e2e8f0;
    --teal: #14b8a6;
    --teal-dark: #0f766e;
    --blue: #2563eb;
    --green: #16a34a;
    --amber: #f59e0b;
    --red: #ef4444;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    font-family: 'Segoe UI', system-ui, -apple-system, sans-serif;
    background: var(--bg);
    color: var(--text);
    display: flex;
    min-height: 100vh;
  }
  .sidebar {
    width: 255px;
    background: var(--sidebar-bg);
    color: #e2e8f0;
    display: flex;
    flex-direction: column;
    flex-shrink: 0;
  }
  .brand {
    padding: 20px 20px 16px;
    border-bottom: 1px solid rgba(255,255,255,.08);
    display: flex;
    align-items: center;
    gap: 12px;
  }
  .brand-icon {
    width: 38px; height: 38px; border-radius: 10px;
    background: linear-gradient(135deg, #14b8a6, #2563eb);
    display: grid; place-items: center; font-weight: 800; font-size: 16px; color: #fff;
  }
  .brand h1 { font-size: 15px; font-weight: 700; line-height: 1.2; }
  .brand small { font-size: 11px; color: #94a3b8; }
  .role-box {
    margin: 14px 16px;
    padding: 12px;
    background: rgba(255,255,255,.06);
    border-radius: 10px;
    font-size: 12px;
  }
  .role-box .role-tag {
    display: inline-block; padding: 2px 8px; border-radius: 999px;
    background: rgba(20,184,166,.22); color: #5eead4; font-weight: 600; font-size: 11px;
    margin-bottom: 6px;
  }
  .live-dot {
    display: inline-block; width: 8px; height: 8px; border-radius: 50%;
    background: #22c55e; margin-right: 6px; vertical-align: middle;
  }
  .live-dot.off { background: #ef4444; }
  .nav { padding: 8px 12px; flex: 1; }
  .nav-label {
    font-size: 10px; text-transform: uppercase; letter-spacing: .08em;
    color: #64748b; padding: 10px 10px 6px; font-weight: 700;
  }
  .nav a, .nav button {
    width: 100%; text-align: left; background: none; border: none; color: #cbd5e1;
    padding: 10px 12px; border-radius: 8px; font-size: 13.5px; cursor: pointer;
    display: flex; align-items: center; gap: 10px; text-decoration: none;
    margin-bottom: 4px; transition: .15s;
  }
  .nav a:hover, .nav button:hover, .nav button.active {
    background: var(--sidebar-hover); color: #fff;
  }
  .nav button.active { border-left: 3px solid var(--teal); padding-left: 9px; }
  .sidebar-footer {
    padding: 14px 16px; border-top: 1px solid rgba(255,255,255,.08);
    font-size: 11.5px; color: #94a3b8; line-height: 1.5;
  }

  .main { flex: 1; display: flex; flex-direction: column; min-width: 0; }
  .topbar {
    background: #fff; border-bottom: 1px solid var(--border);
    padding: 14px 26px; display: flex; align-items: center; justify-content: space-between;
    gap: 16px; flex-wrap: wrap;
  }
  .topbar-title h2 { font-size: 19px; font-weight: 700; }
  .topbar-title p { font-size: 12.5px; color: var(--muted); margin-top: 2px; }
  .topbar-actions { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
  .btn {
    border: none; border-radius: 8px; padding: 9px 15px; font-size: 13px; font-weight: 600;
    cursor: pointer; display: inline-flex; align-items: center; gap: 7px;
    text-decoration: none; transition: .15s;
  }
  .btn-primary { background: var(--blue); color: #fff; }
  .btn-primary:hover { background: #1d4ed8; }
  .btn-primary:disabled { opacity: .6; cursor: not-allowed; }
  .btn-teal { background: var(--teal); color: #fff; }
  .btn-teal:hover { background: var(--teal-dark); }
  .btn-amber { background: var(--amber); color: #fff; }
  .btn-amber:hover { background: #d97706; }
  .btn-outline { background: #fff; color: var(--text); border: 1px solid var(--border); }
  .btn-outline:hover { background: #f8fafc; }

  .content { padding: 22px 26px 40px; max-width: 1420px; width: 100%; }
  .section { display: none; }
  .section.active { display: block; }

  .kpi-grid {
    display: grid; grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 16px; margin-bottom: 20px;
  }
  @media (max-width: 1050px) { .kpi-grid { grid-template-columns: repeat(2, 1fr); } }
  @media (max-width: 600px) { .kpi-grid { grid-template-columns: 1fr; } }
  .kpi-card {
    border-radius: 12px; color: #fff; overflow: hidden;
    display: flex; box-shadow: 0 2px 10px rgba(15,23,42,.08);
  }
  .kpi-card.teal { background: #26a69a; }
  .kpi-card.teal .kpi-icon { background: #1e877d; }
  .kpi-card.green { background: #16a34a; }
  .kpi-card.green .kpi-icon { background: #15803d; }
  .kpi-card.amber { background: #f59e0b; }
  .kpi-card.amber .kpi-icon { background: #d97706; }
  .kpi-card.red { background: #e11d48; }
  .kpi-card.red .kpi-icon { background: #be123c; }
  .kpi-card.blue { background: #2563eb; }
  .kpi-card.blue .kpi-icon { background: #1d4ed8; }
  .kpi-icon {
    width: 66px; display: grid; place-items: center; font-size: 13px; font-weight: 800; letter-spacing: .06em; flex-shrink: 0;
  }
  .kpi-body { padding: 14px 16px; flex: 1; min-width: 0; }
  .kpi-label { font-size: 11px; text-transform: uppercase; letter-spacing: .05em; opacity: .9; font-weight: 700; }
  .kpi-value { font-size: 21px; font-weight: 800; margin: 4px 0; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .kpi-sub { font-size: 11.5px; opacity: .92; }
  .kpi-bar { height: 4px; background: rgba(255,255,255,.3); border-radius: 4px; margin-top: 8px; overflow: hidden; }
  .kpi-bar > div { height: 100%; background: #fff; border-radius: 4px; transition: width .3s; }

  .card {
    background: var(--card); border: 1px solid var(--border); border-radius: 12px;
    padding: 18px 20px; margin-bottom: 18px; box-shadow: 0 1px 4px rgba(15,23,42,.04);
  }
  .card-header {
    display: flex; align-items: center; justify-content: space-between;
    gap: 12px; margin-bottom: 14px; flex-wrap: wrap;
  }
  .card-header h3 { font-size: 15.5px; font-weight: 700; }
  .card-header p { font-size: 12.5px; color: var(--muted); }

  .pipeline-flow {
    display: grid; grid-template-columns: repeat(5, minmax(0, 1fr));
    gap: 12px; align-items: stretch;
  }
  @media (max-width: 980px) { .pipeline-flow { grid-template-columns: 1fr; } }
  .stage {
    border: 1px solid var(--border); border-radius: 10px; padding: 14px;
    background: #f8fafc;
  }
  .stage-num {
    display: inline-block; font-size: 10.5px; font-weight: 700;
    padding: 2px 8px; border-radius: 999px; background: #dbeafe; color: #1d4ed8;
    margin-bottom: 8px;
  }
  .stage h4 { font-size: 13.5px; margin-bottom: 4px; }
  .stage p { font-size: 12px; color: var(--muted); line-height: 1.4; }
  .stage-stat { margin-top: 10px; font-size: 12px; font-weight: 700; color: #0f766e; }

  .trigger-bar {
    display: flex; gap: 14px; align-items: flex-end; flex-wrap: wrap;
    padding: 14px; background: #f8fafc; border-radius: 10px; border: 1px dashed #cbd5e1;
  }
  .field { display: flex; flex-direction: column; gap: 5px; }
  .field label { font-size: 12px; font-weight: 600; color: var(--muted); }
  .field input, .field select {
    padding: 8px 10px; border: 1px solid #cbd5e1; border-radius: 7px; font-size: 13px; background: #fff;
  }
  .checkbox-field {
    display: flex; align-items: center; gap: 7px; font-size: 13px; padding: 8px 4px;
  }
  .countdown-pill {
    display: inline-flex; align-items: center; gap: 8px;
    padding: 6px 12px; border-radius: 999px; background: #eff6ff; color: #1d4ed8;
    font-size: 12.5px; font-weight: 700; border: 1px solid #bfdbfe;
  }
  .log-box {
    margin-top: 14px; background: #0f172a; color: #e2e8f0; border-radius: 10px;
    padding: 14px; font-family: 'Cascadia Code', Consolas, monospace; font-size: 12px;
    line-height: 1.55; max-height: 290px; overflow-y: auto; white-space: pre-wrap;
    display: none;
  }
  .log-box.show { display: block; }

  .sql-editor {
    width: 100%; min-height: 140px; padding: 12px 14px; border-radius: 10px;
    background: #0f172a; color: #e2e8f0; border: 1px solid #334155;
    font-family: 'Cascadia Code', Consolas, monospace; font-size: 13px; line-height: 1.5;
    resize: vertical;
  }
  .preset-bar {
    display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px;
  }
  .preset-btn {
    border: 1px solid #cbd5e1; background: #f8fafc; color: #1e293b;
    padding: 6px 11px; border-radius: 8px; font-size: 12px; font-weight: 600;
    cursor: pointer; transition: .15s;
  }
  .preset-btn:hover, .preset-btn.active {
    background: #2563eb; color: #fff; border-color: #2563eb;
  }

  .table-wrap { overflow-x: auto; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { padding: 9px 12px; text-align: left; border-bottom: 1px solid var(--border); }
  th { background: #f8fafc; font-size: 11.5px; text-transform: uppercase; letter-spacing: .04em; color: var(--muted); }
  tr:hover td { background: #f8fafc; }

  .badge {
    display: inline-block; padding: 3px 9px; border-radius: 999px;
    font-size: 11px; font-weight: 700;
  }
  .badge-ok { background: #dcfce7; color: #166534; }
  .badge-warn { background: #fef3c7; color: #92400e; }
  .badge-err { background: #fee2e2; color: #991b1b; }
  .badge-info { background: #e0f2fe; color: #075985; }

  .alert {
    padding: 12px 15px; border-radius: 10px; font-size: 13px; margin-bottom: 16px;
    border: 1px solid #bbf7d0; background: #f0fdf4; color: #166534; display: none;
  }
  .alert.show { display: block; }
  .alert.err { border-color: #fecaca; background: #fef2f2; color: #991b1b; }

  .connect-grid {
    display: grid; grid-template-columns: repeat(5, minmax(0, 1fr)); gap: 10px;
    align-items: end;
  }
  @media (max-width: 900px) { .connect-grid { grid-template-columns: 1fr 1fr; } }
</style>
</head>
<body>
  <aside class="sidebar">
    <div class="brand">
      <div class="brand-icon">DW</div>
      <div>
        <h1>DW Bansos</h1>
        <small>Panel Admin ETL &amp; Query</small>
      </div>
    </div>
    <div class="role-box">
      <div class="role-tag"><span id="conn-dot" class="live-dot off"></span><span id="conn-label">MENGHUBUNGKAN</span></div>
      <div>Akun DB: <strong id="sb-user">-</strong></div>
      <div style="color:#94a3b8;margin-top:2px" id="sb-host">-</div>
      <div style="color:#94a3b8;margin-top:4px;font-size:11px" id="sb-sync">Auto-sync: 5 dtk</div>
    </div>
    <nav class="nav">
      <div class="nav-label">Operasional Data</div>
      <button class="active" data-tab="overview" onclick="switchTab('overview', this)">Pipeline &amp; Jadwal ETL</button>
      <button data-tab="query" onclick="switchTab('query', this); ensureInitialQuery()">Kueri SQL &amp; Skema DW</button>
      <button data-tab="dq" onclick="switchTab('dq', this)">30 Aturan Data Quality</button>
      <button data-tab="steps" onclick="switchTab('steps', this)">Langkah ETL &amp; Watermark</button>
      <button data-tab="connect" onclick="switchTab('connect', this)">Koneksi Database</button>
      <div class="nav-label">Dashboard Analitik (Read-Only)</div>
      <a id="metabase-link" href="http://localhost:3000/dashboard/2-monitoring-penyaluran-bansos" target="_blank" rel="noopener">Buka Metabase</a>
    </nav>
    <div class="sidebar-footer">
      Pemisahan peran aktif:<br/>
      • Metabase: <code>bi_reader</code> (read-only)<br/>
      • Panel ini: <code>etl_user</code> / admin
    </div>
  </aside>

  <main class="main">
    <header class="topbar">
      <div class="topbar-title">
        <h2>Pipeline ETL Otomatis, Data Quality &amp; Query DW</h2>
        <p>Pemantauan real-time, penjadwalan ETL otomatis, dan eksekusi kueri bisnis Data Warehouse Bansos</p>
      </div>
      <div class="topbar-actions">
        <span class="countdown-pill" id="top-countdown">Jadwal: memuat...</span>
        <button class="btn btn-outline" onclick="loadOverview(false)">Segarkan</button>
        <a id="metabase-top" class="btn btn-teal" href="http://localhost:3000/dashboard/2-monitoring-penyaluran-bansos" target="_blank" rel="noopener">Buka Metabase</a>
      </div>
    </header>

    <div class="content">
      <div id="global-alert" class="alert"></div>

      <!-- TAB 1: OVERVIEW, LIVE PIPELINE & SCHEDULER -->
      <section id="tab-overview" class="section active">
        <div class="kpi-grid">
          <div class="kpi-card teal" id="card-status">
            <div class="kpi-icon">ETL</div>
            <div class="kpi-body">
              <div class="kpi-label">Status Pipeline Terakhir</div>
              <div class="kpi-value" id="kpi-status">-</div>
              <div class="kpi-sub" id="kpi-run-info">Run # -</div>
              <div class="kpi-bar"><div id="bar-status" style="width:100%"></div></div>
            </div>
          </div>
          <div class="kpi-card green">
            <div class="kpi-icon">DQ</div>
            <div class="kpi-body">
              <div class="kpi-label">Aturan Data Quality Lulus</div>
              <div class="kpi-value" id="kpi-dq">-</div>
              <div class="kpi-sub" id="kpi-dq-sub">Peringatan: - | Kritis: -</div>
              <div class="kpi-bar"><div id="bar-dq" style="width:0%"></div></div>
            </div>
          </div>
          <div class="kpi-card amber">
            <div class="kpi-icon">SYNC</div>
            <div class="kpi-body">
              <div class="kpi-label">Data Freshness (Terakhir)</div>
              <div class="kpi-value" id="kpi-fresh" style="font-size:15.5px;padding-top:4px">-</div>
              <div class="kpi-sub" id="kpi-dur">Durasi: - detik</div>
              <div class="kpi-bar"><div style="width:100%"></div></div>
            </div>
          </div>
          <div class="kpi-card blue">
            <div class="kpi-icon">IDR</div>
            <div class="kpi-body">
              <div class="kpi-label">Total Dana Cair (Mart)</div>
              <div class="kpi-value" id="kpi-dana" style="font-size:18px;padding-top:2px">-</div>
              <div class="kpi-sub" id="kpi-kk">KK Penerima Unik: -</div>
              <div class="kpi-bar"><div style="width:100%"></div></div>
            </div>
          </div>
        </div>

        <!-- Visual Alur Proses ETL (LIVE STATS dari DB) -->
        <div class="card">
          <div class="card-header">
            <div>
              <h3>Alur Proses ETL Data Warehouse Bansos (Live dari Database)</h3>
              <p>Jumlah tabel &amp; baris aktual di setiap lapisan dari sumber OLTP/CSV hingga Data Mart</p>
            </div>
            <span class="badge badge-ok" id="live-sync-badge">LIVE DB</span>
          </div>
          <div class="pipeline-flow">
            <div class="stage">
              <span class="stage-num">1. SUMBER</span>
              <h4>OLTP &amp; CSV BPS</h4>
              <p>Schema <code>bansos</code> + file <code>referensi_bps_wilayah.csv</code>.</p>
              <div class="stage-stat" id="st-oltp">Memuat...</div>
            </div>
            <div class="stage">
              <span class="stage-num">2. STAGING</span>
              <h4>Schema <code>stg</code></h4>
              <p>Area staging bebas PII (NIK &amp; nama dihilangkan) + hash SHA-256 CSV.</p>
              <div class="stage-stat" id="st-stg">Memuat...</div>
            </div>
            <div class="stage">
              <span class="stage-num">3. DATA QUALITY</span>
              <h4>Gerbang DQ</h4>
              <p>Validasi Sumber, Staging, &amp; DW. Gagal kritis otomatis <em>rollback</em>.</p>
              <div class="stage-stat" id="stage-dq-stat">Memuat...</div>
            </div>
            <div class="stage">
              <span class="stage-num">4. WAREHOUSE</span>
              <h4>Star Schema <code>dw</code></h4>
              <p>Dimensi (termasuk SCD2 keluarga) &amp; tabel fakta penyaluran/verifikasi.</p>
              <div class="stage-stat" id="st-dw">Memuat...</div>
            </div>
            <div class="stage">
              <span class="stage-num">5. DATA MART</span>
              <h4>Mart &amp; Metabase</h4>
              <p>View siap saji di schema <code>mart</code> (role <code>bi_reader</code> read-only).</p>
              <div class="stage-stat" id="st-mart">Memuat...</div>
            </div>
          </div>
        </div>

        <!-- Penjadwalan ETL Otomatis -->
        <div class="card">
          <div class="card-header">
            <div>
              <h3>Penjadwalan ETL Otomatis (Persisten &amp; Live Countdown)</h3>
              <p>Tersimpan otomatis di <code>logs/etl_schedule.json</code>. Saat hitungan mundur mencapai 00:00, ETL langsung berjalan otomatis.</p>
            </div>
            <span id="sch-badge" class="badge badge-warn">MEMUAT</span>
          </div>
          <div class="trigger-bar">
            <div class="field">
              <label for="sch-mode">Mode Jadwal</label>
              <select id="sch-mode">
                <option value="harian">Harian (Produksi)</option>
                <option value="interval">Interval (Demo / Berkala)</option>
                <option value="nonaktif">Nonaktif (Manual saja)</option>
              </select>
            </div>
            <div class="field">
              <label for="sch-jam">Jam Harian (HH:MM)</label>
              <input type="text" id="sch-jam" value="02:00" style="width:95px" />
            </div>
            <div class="field">
              <label for="sch-nilai">Setiap</label>
              <input type="number" id="sch-nilai" value="30" min="1" style="width:85px" />
            </div>
            <div class="field">
              <label for="sch-unit">Satuan</label>
              <select id="sch-unit">
                <option value="menit">Menit</option>
                <option value="detik">Detik (min 10)</option>
              </select>
            </div>
            <button class="btn btn-teal" onclick="saveSchedule()">Simpan Jadwal</button>
            <button class="btn btn-amber" onclick="demoSchedule15s()" title="Set jadwal otomatis tiap 15 detik agar langsung terlihat saat presentasi">Mode Demo (Tiap 15 Detik)</button>
          </div>
          <p style="margin-top:12px;font-size:13px" id="sch-info">Memuat jadwal...</p>
        </div>

        <!-- Trigger Manual + Live Log (Manual & Otomatis) -->
        <div class="card">
          <div class="card-header">
            <div>
              <h3>Eksekusi Manual &amp; Log Live Pipeline ETL</h3>
              <p>Menampilkan log eksekusi terakhir baik dari tombol manual maupun dari <strong>jadwal otomatis</strong>.</p>
            </div>
            <span id="etl-running-badge" class="badge badge-info">SIAP</span>
          </div>
          <div class="trigger-bar">
            <div class="field">
              <label for="tgl-efektif">Tanggal Efektif SCD Tipe 2 (opsional)</label>
              <input type="date" id="tgl-efektif" />
            </div>
            <label class="checkbox-field">
              <input type="checkbox" id="load-csv" checked />
              Muat CSV BPS (<code>referensi_bps_wilayah.csv</code>)
            </label>
            <button id="btn-run-etl" class="btn btn-primary" onclick="runEtl()">Jalankan ETL Sekarang</button>
          </div>
          <pre id="etl-log" class="log-box"></pre>
        </div>

        <!-- Riwayat Run -->
        <div class="card">
          <div class="card-header">
            <div>
              <h3>Riwayat Eksekusi ETL (10 Terakhir)</h3>
              <p>Tercatat otomatis di tabel audit <code>etl.etl_run_log</code> (termasuk run dari jadwal otomatis)</p>
            </div>
          </div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Run ID</th>
                  <th>Waktu Mulai</th>
                  <th>Durasi</th>
                  <th>Tanggal Efektif</th>
                  <th>Status</th>
                  <th>DQ Lulus</th>
                  <th>Peringatan</th>
                  <th>Kritis</th>
                </tr>
              </thead>
              <tbody id="tbl-riwayat"><tr><td colspan="8">Memuat...</td></tr></tbody>
            </table>
          </div>
        </div>
      </section>

      <!-- TAB 2: KUERI SQL INTERAKTIF & SKEMA DW -->
      <section id="tab-query" class="section">
        <div class="card">
          <div class="card-header">
            <div>
              <h3>Kueri Kebutuhan Bisnis &amp; Eksplorasi DW (Read-Only)</h3>
              <p>Pilih preset sesuai kisi-kisi (Q1–Q4, KPI Divisi, SCD2, CSV BPS) atau tulis kueri <code>SELECT</code> sendiri lalu jalankan langsung.</p>
            </div>
            <div style="display:flex;gap:8px;flex-wrap:wrap">
              <button class="btn btn-primary" id="btn-run-query" onclick="runCustomQuery()">Jalankan Kueri</button>
              <button class="btn btn-outline" id="btn-export-csv" onclick="exportQueryCsv()" disabled>Unduh CSV</button>
            </div>
          </div>
          <div id="preset-bar" class="preset-bar"></div>
          <p id="preset-desc" style="font-size:12.5px;color:#475569;margin-bottom:8px"></p>
          <textarea id="q-editor" class="sql-editor" spellcheck="false"></textarea>
          <div id="q-meta" style="margin-top:10px;font-size:12.5px;color:#475569"></div>
          <div class="table-wrap" style="margin-top:12px">
            <table>
              <thead id="q-head"></thead>
              <tbody id="q-body"><tr><td>Pilih preset atau klik Jalankan Kueri.</td></tr></tbody>
            </table>
          </div>
        </div>

        <div class="card">
          <div class="card-header">
            <div>
              <h3>Skema Warehouse (Kimball Star Schema): Grain, Kunci &amp; Riwayat</h3>
              <p>Referensi cepat untuk pertanyaan Reviewer Teknis</p>
            </div>
          </div>
          <div class="table-wrap"><table>
            <thead><tr><th>Tabel</th><th>Jenis</th><th>Grain (1 baris = ...)</th><th>Kunci</th><th>Riwayat</th></tr></thead>
            <tbody>
              <tr><td><code>dw.fact_penyaluran</code></td><td>Fakta</td><td>1 transaksi penyaluran bantuan</td><td>PK <code>penyaluran_key</code>; <code>id_transaksi</code> (UUID, degenerate, unik)</td><td>Snapshot status akhir</td></tr>
              <tr><td><code>dw.fact_status_event</code></td><td>Fakta</td><td>1 perubahan status transaksi (log)</td><td>PK <code>id_log</code> (degenerate)</td><td>Seluruh riwayat status</td></tr>
              <tr><td><code>dw.fact_verifikasi</code></td><td>Fakta</td><td>1 hasil verifikasi kelayakan KK</td><td>PK <code>id_verifikasi</code> (degenerate)</td><td>Memakai versi desil saat survei</td></tr>
              <tr><td><code>dw.fact_target_wilayah</code></td><td>Fakta (CSV)</td><td>1 kab/kota per tahun data</td><td>PK <code>target_wilayah_key</code>; unik (<code>kode_kabupaten_kota</code>, <code>tahun_data</code>)</td><td>Per tahun</td></tr>
              <tr><td><code>dw.dim_keluarga</code></td><td>Dimensi</td><td>1 versi atribut keluarga</td><td>PK surrogate <code>keluarga_key</code>; business key <code>id_kk</code>; unik (<code>id_kk</code>, <code>berlaku_dari</code>)</td><td><b>SCD Tipe 2</b>: <code>berlaku_dari</code>, <code>berlaku_sampai</code>, <code>is_current</code></td></tr>
              <tr><td><code>dim_tanggal</code>, <code>dim_wilayah</code>, <code>dim_program</code>, <code>dim_periode</code>, <code>dim_kanal</code>, <code>dim_alasan</code>, <code>dim_petugas</code></td><td>Dimensi</td><td>1 tanggal / desa / program / periode / kanal / alasan / petugas</td><td>PK surrogate + business key unik</td><td>Tipe 1 (ditimpa)</td></tr>
            </tbody>
          </table></div>
        </div>
      </section>

      <!-- TAB 3: 30 ATURAN DQ -->
      <section id="tab-dq" class="section">
        <div class="card">
          <div class="card-header">
            <div>
              <h3>Hasil Pemeriksaan 30 Aturan Data Quality (Run Terakhir)</h3>
              <p>Memastikan data dari sumber, staging, hingga Data Warehouse konsisten sebelum disajikan ke pimpinan</p>
            </div>
            <span id="dq-summary-badge" class="badge badge-ok">-</span>
          </div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Tahap</th>
                  <th>Kode</th>
                  <th>Tingkat</th>
                  <th>Deskripsi Pemeriksaan</th>
                  <th>Pelanggaran</th>
                  <th>Status</th>
                </tr>
              </thead>
              <tbody id="tbl-dq"><tr><td colspan="6">Memuat...</td></tr></tbody>
            </table>
          </div>
        </div>
      </section>

      <!-- TAB 4: DETAIL LANGKAH & WATERMARK -->
      <section id="tab-steps" class="section">
        <div class="card">
          <div class="card-header">
            <div>
              <h3>Detail Langkah Eksekusi ETL Terakhir</h3>
              <p>Urutan langkah ekstrak, transformasi, dan muat beserta jumlah baris diproses</p>
            </div>
          </div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>No</th>
                  <th>Nama Langkah</th>
                  <th>Durasi (dtk)</th>
                  <th>Baris Sebelum</th>
                  <th>Baris Sesudah</th>
                  <th>Ditambah</th>
                  <th>Diproses</th>
                  <th>Status</th>
                </tr>
              </thead>
              <tbody id="tbl-steps"><tr><td colspan="8">Memuat...</td></tr></tbody>
            </table>
          </div>
        </div>

        <div class="card">
          <div class="card-header">
            <div>
              <h3>Status Watermark Ekstraksi Inkremental</h3>
              <p>Batas waktu data terakhir yang sudah ditarik dari OLTP sehingga ETL berikutnya hanya menarik delta</p>
            </div>
          </div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Nama Tabel Sumber</th>
                  <th>Nilai Watermark Terakhir</th>
                  <th>Diperbarui Pada</th>
                </tr>
              </thead>
              <tbody id="tbl-wm"><tr><td colspan="3">Memuat...</td></tr></tbody>
            </table>
          </div>
        </div>
      </section>

      <!-- TAB 5: KONEKSI DB -->
      <section id="tab-connect" class="section">
        <div class="card">
          <div class="card-header">
            <div>
              <h3>Pengaturan Koneksi Database Admin ETL</h3>
              <p>Gunakan akun <code>etl_user</code> atau <code>postgres</code>. Centang "Simpan ke .env" agar panel otomatis terhubung setiap dibuka.</p>
            </div>
          </div>
          <div class="connect-grid">
            <div class="field"><label>Host</label><input id="cfg-host" type="text" value="127.0.0.1" /></div>
            <div class="field"><label>Port</label><input id="cfg-port" type="number" value="5432" /></div>
            <div class="field"><label>Database</label><input id="cfg-db" type="text" value="bansos" /></div>
            <div class="field"><label>Username</label><input id="cfg-user" type="text" value="postgres" /></div>
            <div class="field"><label>Password</label><input id="cfg-pass" type="password" placeholder="Password DB" /></div>
          </div>
          <div style="margin-top:12px;display:flex;align-items:center;gap:16px;flex-wrap:wrap">
            <label class="checkbox-field">
              <input type="checkbox" id="cfg-save-env" checked />
              Simpan ke <code>.env</code> (otomatis terhubung di sesi berikutnya; diabaikan git)
            </label>
            <button class="btn btn-primary" onclick="saveConfig()">Simpan &amp; Hubungkan</button>
          </div>
        </div>
      </section>
    </div>
  </main>

<script>
let CURRENT_SCHEDULE = null;
let REMAINING_SEC = null;
let QUERY_PRESETS = [];
let LAST_QUERY_DATA = null;
let QUERY_INIT_DONE = false;

function fmtIDR(v) {
  if (v == null) return '-';
  return 'Rp ' + Number(v).toLocaleString('id-ID', { maximumFractionDigits: 0 });
}
function fmtNum(v) {
  if (v == null) return '-';
  return Number(v).toLocaleString('id-ID');
}
function fmtDate(iso) {
  if (!iso) return '-';
  const d = new Date(iso);
  if (isNaN(d)) return iso;
  return d.toLocaleString('id-ID', { day: '2-digit', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit' });
}
function fmtCountdown(sec) {
  if (sec == null) return '-';
  const s = Math.max(0, Math.floor(sec));
  const h = String(Math.floor(s / 3600)).padStart(2, '0');
  const m = String(Math.floor((s % 3600) / 60)).padStart(2, '0');
  const r = String(s % 60).padStart(2, '0');
  return `${h}:${m}:${r}`;
}
function statusBadge(st) {
  if (!st) return '-';
  const u = String(st).toUpperCase();
  if (u === 'SUKSES' || u === 'LULUS' || u === 'OK' || u === 'TERCAPAI') return `<span class="badge badge-ok">${u}</span>`;
  if (u.includes('PERINGATAN') || u === 'WARN') return `<span class="badge badge-warn">${u}</span>`;
  return `<span class="badge badge-err">${u}</span>`;
}
function showAlert(msg, isErr = false) {
  const el = document.getElementById('global-alert');
  if (!msg) { el.className = 'alert'; el.textContent = ''; return; }
  el.className = 'alert show' + (isErr ? ' err' : '');
  el.textContent = msg;
}
function switchTab(id, btn) {
  document.querySelectorAll('.section').forEach(s => s.classList.remove('active'));
  document.getElementById('tab-' + id).classList.add('active');
  document.querySelectorAll('.nav button').forEach(b => b.classList.remove('active'));
  if (btn) btn.classList.add('active');
}

function updateCountdownUI() {
  const topEl = document.getElementById('top-countdown');
  if (!CURRENT_SCHEDULE || CURRENT_SCHEDULE.mode === 'nonaktif') {
    topEl.textContent = 'Jadwal: Nonaktif (Manual)';
    return;
  }
  if (REMAINING_SEC != null && REMAINING_SEC > 0) {
    REMAINING_SEC -= 1;
  }
  topEl.textContent = `ETL Otomatis (${CURRENT_SCHEDULE.mode}): ${fmtCountdown(REMAINING_SEC)}`;
  const cdSpan = document.getElementById('sch-cd-inline');
  if (cdSpan) cdSpan.textContent = fmtCountdown(REMAINING_SEC);
  if (REMAINING_SEC === 0) {
    // Segarkan cepat saat timer mencapai 0 agar hasil run otomatis langsung terlihat
    setTimeout(() => loadOverview(true), 1500);
  }
}

function renderPresets(presets) {
  if (!presets || !presets.length) return;
  QUERY_PRESETS = presets;
  const bar = document.getElementById('preset-bar');
  if (bar.children.length > 0) return;
  presets.forEach((p, idx) => {
    const b = document.createElement('button');
    b.className = 'preset-btn' + (idx === 0 ? ' active' : '');
    b.textContent = p.title;
    b.onclick = () => selectPreset(p.id, b);
    bar.appendChild(b);
  });
  document.getElementById('q-editor').value = presets[0].sql;
  document.getElementById('preset-desc').textContent = presets[0].desc;
}

function selectPreset(id, btn) {
  const p = QUERY_PRESETS.find(x => x.id === id);
  if (!p) return;
  document.querySelectorAll('.preset-btn').forEach(b => b.classList.remove('active'));
  if (btn) btn.classList.add('active');
  document.getElementById('q-editor').value = p.sql;
  document.getElementById('preset-desc').textContent = p.desc;
  runCustomQuery();
}

function ensureInitialQuery() {
  if (!QUERY_INIT_DONE && QUERY_PRESETS.length > 0) {
    QUERY_INIT_DONE = true;
    runCustomQuery();
  }
}

async function runCustomQuery() {
  const btn = document.getElementById('btn-run-query');
  const sql = document.getElementById('q-editor').value;
  btn.disabled = true;
  btn.textContent = 'Menjalankan...';
  try {
    const res = await fetch('/api/query', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ sql }),
    });
    const d = await res.json();
    if (!res.ok || !d.ok) {
      showAlert(d.error || 'Kueri gagal dijalankan.', true);
      return;
    }
    showAlert('');
    LAST_QUERY_DATA = d;
    document.getElementById('btn-export-csv').disabled = d.rows.length === 0;
    document.getElementById('q-meta').innerHTML =
      `<strong>${d.row_count}</strong> baris ditampilkan${d.truncated ? ' (dibatasi 500 baris)' : ''} dalam <strong>${d.elapsed_ms} ms</strong> (mode read-only).`;
    document.getElementById('q-head').innerHTML =
      '<tr>' + d.columns.map(c => `<th>${c}</th>`).join('') + '</tr>';
    document.getElementById('q-body').innerHTML = d.rows.map(r =>
      '<tr>' + r.map(v => {
        if (v === null || v === undefined) return '<td style="color:#94a3b8">NULL</td>';
        if (typeof v === 'number') return `<td>${v.toLocaleString('id-ID')}</td>`;
        if (v === 'TERCAPAI' || v === 'BELUM_TERCAPAI' || v === 'SUKSES' || v === 'LULUS' || v === 'GAGAL') return `<td>${statusBadge(v)}</td>`;
        return `<td>${String(v)}</td>`;
      }).join('') + '</tr>'
    ).join('') || '<tr><td colspan="10">Kueri berhasil, 0 baris dikembalikan.</td></tr>';
  } catch (e) {
    showAlert('Gagal menghubungi server kueri: ' + e.message, true);
  } finally {
    btn.disabled = false;
    btn.textContent = 'Jalankan Kueri';
  }
}

function exportQueryCsv() {
  if (!LAST_QUERY_DATA) return;
  const esc = v => '"' + String(v ?? '').replace(/"/g, '""') + '"';
  const lines = [
    LAST_QUERY_DATA.columns.map(esc).join(','),
    ...LAST_QUERY_DATA.rows.map(r => r.map(esc).join(',')),
  ];
  const blob = new Blob([lines.join('\n')], { type: 'text/csv;charset=utf-8;' });
  const a = document.createElement('a');
  a.href = URL.createObjectURL(blob);
  a.download = 'hasil_query_dw_bansos.csv';
  a.click();
}

function renderSchedule(s) {
  if (!s) return;
  CURRENT_SCHEDULE = s;
  REMAINING_SEC = s.remaining_sec;
  const badge = document.getElementById('sch-badge');
  const aktif = s.mode !== 'nonaktif';
  badge.textContent = aktif
    ? (s.mode === 'harian' ? `AKTIF — HARIAN ${s.jam}` : `AKTIF — TIAP ${s.interval_nilai} ${s.interval_unit.toUpperCase()}`)
    : 'NONAKTIF';
  badge.className = 'badge ' + (aktif ? 'badge-ok' : 'badge-warn');

  let info = aktif
    ? `Eksekusi otomatis berikutnya: <strong>${fmtDate(s.next_run)}</strong> (hitung mundur: <strong id="sch-cd-inline">${fmtCountdown(REMAINING_SEC)}</strong>)`
    : 'Jadwal otomatis nonaktif; ETL hanya berjalan jika tombol manual ditekan.';
  if (s.last_result) {
    info += `<br/>Terakhir jalan otomatis: <strong>${fmtDate(s.last_result.waktu)}</strong> — ${statusBadge(s.last_result.status)}${s.last_result.run_id ? ` (Run #${s.last_result.run_id}, ${s.last_result.elapsed_sec ?? '-'} dtk)` : ''}`;
  }
  document.getElementById('sch-info').innerHTML = info;

  const focused = document.activeElement ? document.activeElement.id : '';
  if (!['sch-mode', 'sch-jam', 'sch-nilai', 'sch-unit'].includes(focused)) {
    document.getElementById('sch-mode').value = s.mode;
    document.getElementById('sch-jam').value = s.jam;
    document.getElementById('sch-nilai').value = s.interval_nilai;
    document.getElementById('sch-unit').value = s.interval_unit;
  }
  updateCountdownUI();
}

async function loadOverview(silent = true) {
  if (!silent) showAlert('');
  try {
    const res = await fetch('/api/overview');
    const data = await res.json();
    if (!res.ok || !data.connected) {
      document.getElementById('conn-dot').className = 'live-dot off';
      document.getElementById('conn-label').textContent = 'BELUM TERHUBUNG';
      showAlert(data.error || 'Belum terhubung ke database. Atur password di tab Koneksi Database.', true);
      document.getElementById('sb-user').textContent = data.db_user || '-';
      document.getElementById('sb-host').textContent = 'Belum terhubung';
      if ((data.error || '').toLowerCase().includes('password')) {
        switchTab('connect', document.querySelector('[data-tab="connect"]'));
      }
      return;
    }
    document.getElementById('conn-dot').className = 'live-dot';
    document.getElementById('conn-label').textContent = 'TERHUBUNG LIVE';
    document.getElementById('sb-user').textContent = data.db_user;
    document.getElementById('sb-host').textContent = data.db_host + ' / ' + data.db_name;
    document.getElementById('sb-sync').textContent = 'Sinkron: ' + fmtDate(data.server_time);
    document.getElementById('metabase-link').href = data.metabase_url;
    document.getElementById('metabase-top').href = data.metabase_url;

    const runBadge = document.getElementById('etl-running-badge');
    if (data.etl_running) {
      runBadge.className = 'badge badge-warn';
      runBadge.textContent = 'SEDANG BERJALAN (' + data.last_source + ')';
    } else {
      runBadge.className = 'badge badge-ok';
      runBadge.textContent = 'SIAP (Terakhir: ' + data.last_source + ')';
    }

    if (data.last_logs && data.last_logs.length) {
      const logBox = document.getElementById('etl-log');
      logBox.className = 'log-box show';
      logBox.textContent = data.last_logs.join('\n');
    }

    const latest = data.latest_run;
    if (latest) {
      document.getElementById('kpi-status').textContent = latest.status;
      const cardSt = document.getElementById('card-status');
      cardSt.className = 'kpi-card ' + (latest.status === 'SUKSES' ? 'teal' : latest.status === 'GAGAL' ? 'red' : 'amber');
      document.getElementById('kpi-run-info').textContent = `Run #${latest.run_id} • ${latest.pipeline || 'v3'}`;

      const totalDq = (latest.jumlah_dq_lulus || 0) + (latest.jumlah_dq_peringatan || 0) + (latest.jumlah_dq_gagal_kritis || 0);
      document.getElementById('kpi-dq').textContent = `${latest.jumlah_dq_lulus || 0} / ${totalDq || 30}`;
      document.getElementById('kpi-dq-sub').textContent = `Peringatan: ${latest.jumlah_dq_peringatan || 0} | Kritis: ${latest.jumlah_dq_gagal_kritis || 0}`;
      document.getElementById('bar-dq').style.width = (totalDq ? Math.round(100 * (latest.jumlah_dq_lulus || 0) / totalDq) : 0) + '%';
      document.getElementById('stage-dq-stat').textContent = `${latest.jumlah_dq_lulus || 0}/${totalDq || 30} aturan lulus (Run #${latest.run_id})`;

      document.getElementById('kpi-fresh').textContent = fmtDate(latest.waktu_mulai);
      document.getElementById('kpi-dur').textContent = `Durasi: ${latest.durasi_detik ?? '-'} detik`;
      document.getElementById('dq-summary-badge').textContent = `${latest.jumlah_dq_lulus || 0} Lulus • ${latest.jumlah_dq_peringatan || 0} Peringatan • ${latest.jumlah_dq_gagal_kritis || 0} Kritis`;
    }

    if (data.layer_stats) {
      const ls = data.layer_stats;
      document.getElementById('st-oltp').textContent = `${ls.oltp_tables} tabel OLTP (~${fmtNum(ls.oltp_rows)} baris) + ${fmtNum(ls.csv_rows)} baris CSV`;
      document.getElementById('st-stg').textContent = `${ls.stg_tables} tabel staging (~${fmtNum(ls.stg_rows)} baris)`;
      document.getElementById('st-dw').textContent = `${ls.dw_tables} tabel DW (${fmtNum(ls.dw_fact_penyaluran)} tx, ${fmtNum(ls.dw_dim_keluarga)} versi KK)`;
      document.getElementById('st-mart').textContent = `${ls.mart_views} view & ${ls.mart_tables} tabel KPI siap saji`;
    }

    if (data.kpi) {
      document.getElementById('kpi-dana').textContent = fmtIDR(data.kpi.total_dana_dicairkan);
      document.getElementById('kpi-kk').textContent = `KK Penerima Unik: ${fmtNum(data.kpi.total_kk_penerima_unik)} KK`;
    }

    renderSchedule(data.schedule);
    renderPresets(data.query_presets);

    document.getElementById('tbl-riwayat').innerHTML = data.riwayat.map(r => `
      <tr>
        <td><strong>#${r.run_id}</strong></td>
        <td>${fmtDate(r.waktu_mulai)}</td>
        <td>${r.durasi_detik ?? '-'} dtk</td>
        <td>${r.tanggal_efektif || '-'}</td>
        <td>${statusBadge(r.status)}</td>
        <td>${r.jumlah_dq_lulus ?? 0}</td>
        <td>${r.jumlah_dq_peringatan ?? 0}</td>
        <td>${r.jumlah_dq_gagal_kritis ?? 0}</td>
      </tr>
    `).join('') || '<tr><td colspan="8">Belum ada riwayat ETL.</td></tr>';

    document.getElementById('tbl-dq').innerHTML = data.dq_rules.map(d => `
      <tr>
        <td><span class="badge badge-info">${d.tahap}</span></td>
        <td><strong>${d.kode_aturan}</strong></td>
        <td>${d.severity}</td>
        <td>${d.deskripsi}</td>
        <td>${d.jumlah_pelanggaran}</td>
        <td>${statusBadge(d.status)}</td>
      </tr>
    `).join('') || '<tr><td colspan="6">Belum ada hasil DQ.</td></tr>';

    document.getElementById('tbl-steps').innerHTML = data.langkah.map(s => `
      <tr>
        <td>${s.urutan}</td>
        <td><code>${s.nama_langkah}</code></td>
        <td>${s.durasi_detik ?? '-'}</td>
        <td>${s.baris_sebelum ?? '-'}</td>
        <td>${s.baris_sesudah ?? '-'}</td>
        <td>${s.baris_ditambah ?? '-'}</td>
        <td>${s.baris_diproses ?? '-'}</td>
        <td>${statusBadge(s.status)}</td>
      </tr>
    `).join('') || '<tr><td colspan="8">Belum ada data langkah.</td></tr>';

    document.getElementById('tbl-wm').innerHTML = data.watermarks.map(w => `
      <tr>
        <td><code>${w.nama_tabel}</code> <span class="badge badge-info">${w.tipe}: ${w.kolom}</span></td>
        <td>${w.tipe === 'TS' ? fmtDate(w.nilai_watermark) : (w.nilai_watermark ?? '-')}</td>
        <td>${fmtDate(w.diperbarui_pada)}</td>
      </tr>
    `).join('') || '<tr><td colspan="3">Belum ada watermark.</td></tr>';
  } catch (e) {
    showAlert('Gagal memuat data dari server panel: ' + e.message, true);
  }
}

async function runEtl() {
  const btn = document.getElementById('btn-run-etl');
  const logBox = document.getElementById('etl-log');
  btn.disabled = true;
  btn.textContent = 'Menjalankan ETL...';
  logBox.className = 'log-box show';
  logBox.textContent = 'Memulai pipeline ETL inkremental...\n';
  showAlert('');
  try {
    const res = await fetch('/api/run-etl', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        tanggal_efektif: document.getElementById('tgl-efektif').value || null,
        load_csv: document.getElementById('load-csv').checked,
      }),
    });
    const data = await res.json();
    logBox.textContent = (data.logs || [data.error || 'Selesai']).join('\n');
    if (data.ok) {
      showAlert(`ETL Run #${data.run_id} selesai dengan status ${data.status} (${data.elapsed_sec} detik).`);
    } else {
      showAlert('ETL gagal: ' + (data.error || data.status), true);
    }
    await loadOverview(true);
  } catch (e) {
    logBox.textContent += '\n[ERROR] ' + e.message;
    showAlert('Gagal menjalankan ETL: ' + e.message, true);
  } finally {
    btn.disabled = false;
    btn.textContent = 'Jalankan ETL Sekarang';
  }
}

async function saveSchedule(override = null) {
  const payload = override || {
    mode: document.getElementById('sch-mode').value,
    jam: document.getElementById('sch-jam').value.trim(),
    interval_nilai: Number(document.getElementById('sch-nilai').value),
    interval_unit: document.getElementById('sch-unit').value,
  };
  const res = await fetch('/api/schedule', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const data = await res.json();
  if (!data.ok) {
    showAlert(data.error || 'Gagal menyimpan jadwal.', true);
  } else {
    showAlert('Jadwal ETL otomatis disimpan & aktif!');
  }
  await loadOverview(true);
}

function demoSchedule15s() {
  saveSchedule({ mode: 'interval', jam: '02:00', interval_nilai: 15, interval_unit: 'detik' });
}

async function saveConfig() {
  const payload = {
    host: document.getElementById('cfg-host').value.trim(),
    port: Number(document.getElementById('cfg-port').value),
    dbname: document.getElementById('cfg-db').value.trim(),
    user: document.getElementById('cfg-user').value.trim(),
    password: document.getElementById('cfg-pass').value,
    save_env: document.getElementById('cfg-save-env').checked,
  };
  const res = await fetch('/api/config', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const data = await res.json();
  if (data.ok) {
    showAlert(data.saved_env ? 'Terhubung & konfigurasi disimpan ke .env!' : 'Berhasil terhubung ke database!');
    switchTab('overview', document.querySelector('[data-tab="overview"]'));
    await loadOverview(true);
  } else {
    showAlert(data.error || 'Koneksi gagal.', true);
  }
}

loadOverview(false);
setInterval(updateCountdownUI, 1000);
setInterval(() => { if (!document.hidden) loadOverview(true); }, 5000);
</script>
</body>
</html>
"""


class ETLAdminHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return  # Keep terminal output clean

    def _send_json(self, payload: dict[str, Any], status: int = HTTPStatus.OK) -> None:
        body = json.dumps(payload, default=json_default, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        return json.loads(self.rfile.read(length).decode("utf-8"))

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            body = HTML_PAGE.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if path == "/api/overview":
            try:
                self._send_json(fetch_overview())
            except Exception as exc:
                self._send_json(
                    {
                        "connected": False,
                        "db_user": DB_CONFIG["user"],
                        "error": str(exc).strip(),
                    },
                    status=HTTPStatus.BAD_REQUEST,
                )
            return

        self.send_error(HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        if path == "/api/config":
            data = self._read_json()
            DB_CONFIG["host"] = data.get("host") or DB_CONFIG["host"]
            DB_CONFIG["port"] = int(data.get("port") or DB_CONFIG["port"])
            DB_CONFIG["dbname"] = data.get("dbname") or DB_CONFIG["dbname"]
            DB_CONFIG["user"] = data.get("user") or DB_CONFIG["user"]
            if data.get("password"):
                DB_CONFIG["password"] = data["password"]
            try:
                conn = get_conn()
                conn.close()
                saved_env = False
                if data.get("save_env"):
                    simpan_env_file(DB_CONFIG)
                    saved_env = True
                self._send_json({"ok": True, "saved_env": saved_env})
            except Exception as exc:
                self._send_json({"ok": False, "error": str(exc).strip()}, status=HTTPStatus.BAD_REQUEST)
            return

        if path == "/api/schedule":
            data = self._read_json()
            mode = data.get("mode", "nonaktif")
            if mode not in ("nonaktif", "harian", "interval"):
                self._send_json({"ok": False, "error": "Mode jadwal tidak valid."}, status=HTTPStatus.BAD_REQUEST)
                return
            try:
                jam = data.get("jam") or "02:00"
                nilai = int(data.get("interval_nilai") or data.get("menit") or 30)
                unit = data.get("interval_unit") or "menit"
                if unit not in ("menit", "detik"):
                    raise ValueError("Satuan interval harus menit atau detik.")
                nxt = hitung_next_run(mode, jam, nilai, unit)
            except ValueError as exc:
                self._send_json({"ok": False, "error": str(exc)}, status=HTTPStatus.BAD_REQUEST)
                return
            with SCHEDULE_LOCK:
                SCHEDULE.update(mode=mode, jam=jam, interval_nilai=nilai, interval_unit=unit, next_run=nxt)
                simpan_jadwal_persisten()
                snap = dict(SCHEDULE)
            self._send_json({"ok": True, "schedule": snap})
            return

        if path == "/api/query":
            data = self._read_json()
            try:
                res = jalankan_query_readonly(data.get("sql", ""))
                self._send_json(res)
            except Exception as exc:
                self._send_json({"ok": False, "error": str(exc).strip()}, status=HTTPStatus.BAD_REQUEST)
            return

        if path == "/api/run-etl":
            data = self._read_json()
            res = trigger_etl(
                tanggal_efektif=data.get("tanggal_efektif"),
                load_csv=bool(data.get("load_csv", True)),
                sumber="MANUAL",
            )
            self._send_json(res, status=HTTPStatus.OK if res.get("ok") else HTTPStatus.INTERNAL_SERVER_ERROR)
            return

        self.send_error(HTTPStatus.NOT_FOUND)


def main() -> int:
    muat_jadwal_persisten()

    ap = argparse.ArgumentParser(description="Panel Admin Web Pipeline ETL, DQ & Query Runner DW Bansos")
    ap.add_argument("--bind", default="127.0.0.1", help="Alamat bind server lokal (default: 127.0.0.1)")
    ap.add_argument("--port", type=int, default=8500, help="Port web panel (default: 8500)")
    ap.add_argument("--db-host", default=DB_CONFIG["host"])
    ap.add_argument("--db-port", type=int, default=DB_CONFIG["port"])
    ap.add_argument("--db-name", default=DB_CONFIG["dbname"])
    ap.add_argument("--db-user", default=DB_CONFIG["user"])
    ap.add_argument("--db-password", default=DB_CONFIG["password"])
    ap.add_argument("--jadwal", choices=["nonaktif", "harian", "interval"], default=SCHEDULE["mode"])
    ap.add_argument("--jam", default=SCHEDULE["jam"])
    ap.add_argument("--interval", type=int, default=SCHEDULE["interval_nilai"])
    ap.add_argument("--unit", choices=["menit", "detik"], default=SCHEDULE["interval_unit"])
    ap.add_argument("--etl-saat-start", action="store_true",
                    default=os.getenv("ETL_SAAT_START", "0") == "1",
                    help="jalankan ETL sekali saat panel start")
    args = ap.parse_args()

    # Set DB_CONFIG terlebih dahulu sebelum thread ETL / scheduler dimulai
    DB_CONFIG["host"] = args.db_host
    DB_CONFIG["port"] = args.db_port
    DB_CONFIG["dbname"] = args.db_name
    DB_CONFIG["user"] = args.db_user
    if args.db_password:
        DB_CONFIG["password"] = args.db_password

    with SCHEDULE_LOCK:
        SCHEDULE.update(
            mode=args.jadwal,
            jam=args.jam,
            interval_nilai=args.interval,
            interval_unit=args.unit,
            next_run=hitung_next_run(args.jadwal, args.jam, args.interval, args.unit),
        )

    if args.etl_saat_start and DB_CONFIG["password"]:
        threading.Thread(target=lambda: trigger_etl(None, True, sumber="STARTUP"), daemon=True).start()

    threading.Thread(target=scheduler_loop, daemon=True).start()
    server = ThreadingHTTPServer((args.bind, args.port), ETLAdminHandler)
    print(f"Panel Admin ETL, DQ & Query Runner berjalan di: http://localhost:{args.port}")
    print(f"Target DB: {DB_CONFIG['user']}@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
    print(f"Jadwal aktif: {SCHEDULE['mode']} (next_run={SCHEDULE['next_run']})")
    print("Tekan Ctrl+C untuk berhenti.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nServer dihentikan.")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
