#!/usr/bin/env python3
"""
Generator data sintetis OLTP Bantuan Sosial  ->  file .sql siap dimuat setelah 01_schema_bansos.sql

Pemakaian:
    pip install faker
    python etl/02_generate_bansos_data.py --output sql/1_oltp/03_seed_bansos.sql
    psql -d <db> -v ON_ERROR_STOP=1 -f 01_schema_bansos.sql
    psql -d <db> -v ON_ERROR_STOP=1 -f 03_seed_bansos.sql

Konsistensi bisnis yang dijamin generator (dan ditegakkan ulang oleh constraint/trigger di DDL):
  * Transaksi HANYA untuk KK dengan hasil verifikasi LAYAK pada periode yang sama.
  * 1 KK maksimal 1 transaksi per periode.
  * Penerima = anggota KK yang sama dan berflag is_perwakilan_pencairan.
  * Nominal = SUM rincian komponen; PKH mengikuti profil anggota (ibu hamil, balita, SD/SMP/SMA,
    lansia >= 70 th, disabilitas berat; maksimal 4 komponen per KK), BPNT/BLT_DD flat per KK.
  * Eksklusivitas: KK penerima BLT_DD tidak menerima PKH/BPNT (dan sebaliknya).
  * KK yang hasilnya PINDAH / MENINGGAL_TUNGGAL dikeluarkan dari periode berikutnya.
  * Log status: rantai valid (state machine), waktu monoton, kegagalan wajib kode alasan,
    ada jalur coba-ulang, retur (kedaluwarsa), dan transaksi yang masih berjalan pada periode aktif.

CATATAN DATA REFERENSI:
  Kode provinsi & kab/kota memakai kode Kemendagri nyata. Kecamatan dan kelurahan/desa di sini
  SINTETIS (format kode benar, nama contoh). Untuk produksi, muat data resmi Kemendagri
  (Permendagri 72/2019 dan pembaruannya) ke tabel master wilayah. Nominal komponen adalah
  asumsi per tahap dan perlu disesuaikan dengan regulasi terbaru.
"""
from __future__ import annotations

import argparse
import math
import random
import uuid
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from faker import Faker

WIB = timezone(timedelta(hours=7))

# ----------------------------------------------------------------------------
# Utilitas SQL
# ----------------------------------------------------------------------------

def lit(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, Decimal)):
        return str(v)
    if isinstance(v, datetime):
        return "'" + v.replace(microsecond=0).isoformat(sep=" ") + "'"
    if isinstance(v, date):
        return f"'{v.isoformat()}'"
    if isinstance(v, uuid.UUID):
        return f"'{v}'"
    return "'" + str(v).replace("'", "''") + "'"


class SqlWriter:
    ORDER = [
        "provinsi", "kabupaten_kota", "kecamatan", "kelurahan_desa",
        "program_bansos", "komponen_bantuan", "periode_penyaluran", "kanal_penyaluran",
        "ref_alasan_status", "petugas_lapangan", "penugasan_wilayah_petugas",
        "kartu_keluarga", "anggota_keluarga", "hasil_verifikasi_kelayakan",
        "transaksi_penyaluran", "detail_komponen_transaksi", "log_status_penyaluran",
    ]
    IDENTITY = {  # tabel -> kolom identity (untuk setval)
        "komponen_bantuan": "id_komponen", "program_bansos": "id_program",
        "periode_penyaluran": "id_periode", "kanal_penyaluran": "id_kanal",
        "petugas_lapangan": "id_petugas", "penugasan_wilayah_petugas": "id_penugasan",
        "kartu_keluarga": "id_kk", "anggota_keluarga": "id_anggota",
        "hasil_verifikasi_kelayakan": "id_verifikasi",
        "detail_komponen_transaksi": "id_detail", "log_status_penyaluran": "id_log",
    }

    def __init__(self):
        self.rows: dict[str, list[dict]] = defaultdict(list)

    def add(self, table: str, row: dict):
        self.rows[table].append(row)

    def render(self, header: str, footer_sql: str) -> str:
        out = [header, "BEGIN;", "SET LOCAL search_path TO bansos, public;", ""]
        for t in self.ORDER:
            rows = self.rows.get(t)
            if not rows:
                continue
            cols = list(rows[0].keys())
            out.append(f"-- {t}: {len(rows)} baris")
            for i in range(0, len(rows), 200):
                chunk = rows[i:i + 200]
                vals = ",\n".join("  (" + ", ".join(lit(r[c]) for c in cols) + ")" for r in chunk)
                out.append(f"INSERT INTO {t} ({', '.join(cols)}) VALUES\n{vals};")
            out.append("")
        out.append("-- sinkronkan sequence identity")
        for t, col in self.IDENTITY.items():
            out.append(
                f"SELECT setval(pg_get_serial_sequence('{t}', '{col}'), "
                f"COALESCE((SELECT max({col}) FROM {t}), 1));"
            )
        out.append("")
        out.append(footer_sql)
        out.append("COMMIT;")
        return "\n".join(out) + "\n"


# ----------------------------------------------------------------------------
# Data referensi
# ----------------------------------------------------------------------------

WILAYAH_SEED = [
    ("32", "Jawa Barat", [("3273", "Kota Bandung", "KOTA"), ("3204", "Kabupaten Bandung", "KABUPATEN")]),
    ("33", "Jawa Tengah", [("3374", "Kota Semarang", "KOTA"), ("3302", "Kabupaten Banyumas", "KABUPATEN")]),
    ("35", "Jawa Timur", [("3578", "Kota Surabaya", "KOTA"), ("3507", "Kabupaten Malang", "KABUPATEN")]),
    ("63", "Kalimantan Selatan", [("6371", "Kota Banjarmasin", "KOTA"), ("6303", "Kabupaten Banjar", "KABUPATEN")]),
    ("53", "Nusa Tenggara Timur", [("5371", "Kota Kupang", "KOTA"), ("5301", "Kabupaten Kupang", "KABUPATEN")]),
]
KEC_POOL = ["Sukasari", "Cibeunying", "Ciwidey", "Pesanggrahan", "Telukan", "Tanjung", "Sumber", "Candi",
            "Banjaran", "Kertapati", "Sidoharjo", "Karanganyar", "Mekarsari", "Banua Lawas", "Kuripan",
            "Martapura", "Sungai Raya", "Oebobo", "Maulafa", "Kelapa Lima", "Gunung Anyar", "Rungkut",
            "Tegalsari", "Wonokromo", "Cilengkrang", "Lembang", "Baturaden", "Sumbang", "Kedungbanteng",
            "Gajahmungkur", "Tembalang", "Genuk", "Pedurungan", "Lowokwaru", "Klojen", "Sukun", "Pakisaji",
            "Dau", "Karangploso", "Cimahi Tengah"]
DESA_POOL = ["Sukamaju", "Sumber Rejo", "Karang Anyar", "Mekar Sari", "Harapan Jaya", "Tanjung Harapan",
             "Sidomulyo", "Bangun Sari", "Cipta Karya", "Telaga Biru", "Pasir Putih", "Karya Mulya",
             "Banua Anyar", "Kuin Selatan", "Sukaraja", "Margahayu", "Wanasari", "Tirtamulya", "Rejosari",
             "Sumberagung", "Karangsari", "Gunungsari", "Mulyorejo", "Kebonsari", "Tambak Rejo", "Sidorejo",
             "Cibodas", "Sukamulya", "Pandanwangi", "Lempuyang", "Binaan Baru", "Handil Bakti", "Landasan Ulin",
             "Oesapa", "Naikoten", "Fatukoa", "Penfui", "Noelbaki", "Tarus", "Sumlili", "Kolhua", "Alak",
             "Bakunase", "Liliba", "Nunbaun", "Tanah Merah", "Bumi Asri", "Sinar Baru", "Mandala", "Karya Bakti"]

PROGRAMS = [
    # id, kode, nama, kategori, instansi, sumber_dana, desil_maks, deskripsi
    (1, "PKH", "Program Keluarga Harapan", "TUNAI", "Kementerian Sosial RI", "APBN", 4,
     "Bantuan tunai bersyarat berbasis komponen kesehatan, pendidikan, dan kesejahteraan sosial."),
    (2, "BPNT", "Bantuan Pangan Non Tunai (Program Sembako)", "NON_TUNAI", "Kementerian Sosial RI", "APBN", 4,
     "Bantuan pangan non tunai yang ditebus di e-warong/agen."),
    (3, "BLT_DD", "Bantuan Langsung Tunai Dana Desa", "TUNAI", "Kementerian Desa PDTT / Pemerintah Desa",
     "DANA_DESA", 5, "BLT dari Dana Desa; KPM tidak boleh menerima PKH/BPNT pada waktu yang sama."),
]
# id, id_program, kode, nama, basis, nominal per periode (asumsi per tahap, 2026)
KOMPONEN = [
    (1, 1, "PKH_IBU_HAMIL", "PKH - Ibu Hamil", "PER_ANGGOTA", 750_000),
    (2, 1, "PKH_BALITA", "PKH - Anak Usia Dini 0-6 Tahun", "PER_ANGGOTA", 750_000),
    (3, 1, "PKH_SD", "PKH - Siswa SD/MI", "PER_ANGGOTA", 225_000),
    (4, 1, "PKH_SMP", "PKH - Siswa SMP/MTs", "PER_ANGGOTA", 375_000),
    (5, 1, "PKH_SMA", "PKH - Siswa SMA/MA", "PER_ANGGOTA", 500_000),
    (6, 1, "PKH_LANSIA", "PKH - Lansia >= 70 Tahun", "PER_ANGGOTA", 600_000),
    (7, 1, "PKH_DISABILITAS_BERAT", "PKH - Disabilitas Berat", "PER_ANGGOTA", 600_000),
    (8, 2, "BPNT_SEMBAKO", "BPNT - Bantuan Sembako Bulanan", "PER_KK", 200_000),
    (9, 3, "BLT_DD_TUNAI", "BLT Dana Desa - Tunai Bulanan", "PER_KK", 300_000),
]
KOMP_NOMINAL = {k[0]: Decimal(k[5]) for k in KOMPONEN}
KANAL = [
    (1, "BANK_BRI", "Bank BRI", "BANK"), (2, "BANK_BNI", "Bank BNI", "BANK"),
    (3, "BANK_MANDIRI", "Bank Mandiri", "BANK"), (4, "PT_POS", "PT Pos Indonesia", "POS"),
    (5, "AGEN_EWARONG", "Agen E-Warong", "AGEN"),
]
KANAL_JENIS = {k[0]: k[3] for k in KANAL}
KANAL_WEIGHTS = {  # id_program -> {id_kanal: bobot}
    1: {1: 35, 2: 25, 3: 25, 4: 15},
    2: {5: 35, 1: 25, 2: 20, 3: 20},
    3: {4: 55, 1: 30, 2: 15},
}
ALASAN = [
    ("NIK_TIDAK_PADAN_DUKCAPIL", "NIK tidak padan dengan data Dukcapil", "VALIDASI", True),
    ("REKENING_TIDAK_VALID", "Nomor rekening tidak valid", "VALIDASI", True),
    ("REKENING_DORMAN_ATAU_TERBLOKIR", "Rekening dorman atau terblokir", "VALIDASI", True),
    ("NAMA_TIDAK_SESUAI_BUKU_TABUNGAN", "Nama penerima tidak sesuai buku tabungan", "VALIDASI", True),
    ("TRANSFER_DITOLAK_BANK", "Transfer dana ditolak oleh bank penyalur", "TRANSFER", True),
    ("GANGGUAN_SISTEM_KANAL", "Gangguan sistem pada kanal penyaluran", "TRANSFER", True),
    ("SALDO_DANA_KANAL_KURANG", "Dana pada kanal belum mencukupi", "TRANSFER", True),
    ("KPM_TIDAK_HADIR_PENGAMBILAN", "KPM tidak hadir pada jadwal pengambilan", "PENCAIRAN", False),
    ("BATAS_WAKTU_PENCAIRAN_HABIS", "Batas waktu pencairan periode berakhir", "PENCAIRAN", False),
    ("PENERIMA_MENINGGAL_ATAU_PINDAH", "Penerima meninggal atau pindah domisili", "ADMINISTRATIF", False),
    ("GAGAL_TIDAK_DAPAT_DIPERBAIKI", "Kegagalan tidak dapat diperbaiki, dana dikembalikan", "ADMINISTRATIF", False),
]
ALASAN_VALIDASI = [a[0] for a in ALASAN if a[2] == "VALIDASI"]
ALASAN_TRANSFER = [a[0] for a in ALASAN if a[2] == "TRANSFER"]
ALASAN_RETUR = ["BATAS_WAKTU_PENCAIRAN_HABIS", "KPM_TIDAK_HADIR_PENGAMBILAN", "PENERIMA_MENINGGAL_ATAU_PINDAH"]

CATATAN_TIDAK_MAMPU = [
    "Survei lapangan: memiliki kendaraan roda empat dan rumah permanen berlantai keramik, tidak sesuai kriteria desil target.",
    "Penghasilan tetap rumah tangga di atas ambang batas hasil wawancara; memiliki usaha dengan karyawan.",
    "Kondisi hunian dan kepemilikan aset (lahan produktif dan kendaraan) menunjukkan kesejahteraan di atas desil target.",
    "Anggota keluarga bekerja tetap sebagai ASN/karyawan dengan gaji di atas UMK.",
]
CATATAN_PINDAH = [
    "KK telah pindah domisili ke luar wilayah, rumah ditemukan kosong dan dikonfirmasi tetangga/RT.",
    "Seluruh anggota KK berpindah domisili ke kabupaten/kota lain; belum ada pemutakhiran data kependudukan.",
]
CATATAN_MENINGGAL = [
    "Kepala keluarga tunggal meninggal dunia; KK tidak memiliki anggota aktif (akta kematian dari kelurahan).",
]

JOBS_LOW = [("Buruh Harian Lepas", 500_000, 1_500_000), ("Petani/Pekebun", 400_000, 1_600_000),
            ("Nelayan", 500_000, 1_800_000), ("Pedagang Kecil", 600_000, 1_800_000),
            ("Buruh Tani", 300_000, 1_200_000), ("Tukang Ojek", 700_000, 1_800_000),
            ("Pemulung", 300_000, 900_000), ("Mengurus Rumah Tangga", 0, 0), ("Tidak Bekerja", 0, 0)]
JOBS_MID = [("Karyawan Swasta", 2_500_000, 5_000_000), ("Wiraswasta", 2_000_000, 6_000_000),
            ("Guru Honorer", 1_500_000, 3_000_000), ("Pedagang", 2_000_000, 5_000_000),
            ("Pengemudi", 2_500_000, 4_500_000)]
JOBS_HIGH = [("PNS", 5_000_000, 12_000_000), ("Karyawan Swasta", 5_500_000, 12_000_000),
             ("Wiraswasta", 6_000_000, 18_000_000), ("Pegawai BUMN", 7_000_000, 15_000_000)]


# ----------------------------------------------------------------------------
# Generator
# ----------------------------------------------------------------------------

class Generator:
    def __init__(self, seed: int, n_tx: int, n_kk: int, today: date, now: datetime):
        self.rng = random.Random(seed)
        Faker.seed(seed)
        self.fake = Faker("id_ID")
        self.n_tx, self.n_kk = n_tx, n_kk
        self.today, self.now = today, now
        self.w = SqlWriter()
        self.used_nik: set[str] = set()
        self.used_nokk: set[str] = set()
        self.desa: list[dict] = []
        self.petugas_by_desa: dict[str, dict[str, list[int]]] = defaultdict(lambda: defaultdict(list))
        self.kks: list[dict] = []
        self.members: dict[int, list[dict]] = {}
        self.acct: dict[tuple[int, int], str] = {}
        self.seq = defaultdict(int)

    # -- util ---------------------------------------------------------------
    def nid(self, name: str) -> int:
        self.seq[name] += 1
        return self.seq[name]

    def digits(self, n: int, first_nonzero: bool = True) -> str:
        s = "".join(str(self.rng.randint(0, 9)) for _ in range(n))
        if first_nonzero and s[0] == "0":
            s = str(self.rng.randint(1, 9)) + s[1:]
        return s

    @staticmethod
    def age_at(dob: date, ref: date) -> int:
        return ref.year - dob.year - ((ref.month, ref.day) < (dob.month, dob.day))

    def dob_for_age(self, age: int) -> date:
        d = date(self.today.year - age, self.rng.randint(1, 12), self.rng.randint(1, 28))
        if d > self.today:
            d = d.replace(year=d.year - 1)
        return d

    # -- wilayah ------------------------------------------------------------
    def gen_wilayah(self):
        for kode_prov, nama_prov, kabs in WILAYAH_SEED:
            self.w.add("provinsi", dict(kode_provinsi=kode_prov, nama_provinsi=nama_prov))
            for kode_kab, nama_kab, jenis in kabs:
                self.w.add("kabupaten_kota", dict(kode_kabupaten_kota=kode_kab, kode_provinsi=kode_prov,
                                                  nama_kabupaten_kota=nama_kab, jenis=jenis))
                for i, nama_kec in enumerate(self.rng.sample(KEC_POOL, 4), start=1):
                    kode_kec = f"{kode_kab}{i:02d}"
                    self.w.add("kecamatan", dict(kode_kecamatan=kode_kec, kode_kabupaten_kota=kode_kab,
                                                 nama_kecamatan=nama_kec))
                    jenis_desa = "KELURAHAN" if jenis == "KOTA" else "DESA"
                    base = 1000 if jenis == "KOTA" else 2000
                    for j, nama_desa in enumerate(self.rng.sample(DESA_POOL, 5), start=1):
                        kode_desa = f"{kode_kec}{base + j:04d}"
                        row = dict(kode_kelurahan_desa=kode_desa, kode_kecamatan=kode_kec,
                                   nama_kelurahan_desa=nama_desa, jenis=jenis_desa,
                                   kode_pos=self.digits(5))
                        self.w.add("kelurahan_desa", row)
                        self.desa.append(dict(kode=kode_desa, kec=nama_kec, kab=nama_kab, prov=nama_prov,
                                              nama=nama_desa, jenis=jenis_desa, pos=row["kode_pos"]))

    # -- master program, kanal, alasan -------------------------------------
    def gen_master(self):
        for p in PROGRAMS:
            self.w.add("program_bansos", dict(id_program=p[0], kode_program=p[1], nama_program=p[2],
                                              kategori_bantuan=p[3], instansi_penyelenggara=p[4],
                                              sumber_dana=p[5], desil_maksimal_target=p[6], deskripsi=p[7],
                                              is_aktif=True))
        for k in KOMPONEN:
            self.w.add("komponen_bantuan", dict(id_komponen=k[0], id_program=k[1], kode_komponen=k[2],
                                                nama_komponen=k[3], basis_komponen=k[4], tahun_anggaran=2026,
                                                nominal_per_periode=Decimal(k[5]).quantize(Decimal("0.01"))))
        for k in KANAL:
            self.w.add("kanal_penyaluran", dict(id_kanal=k[0], kode_kanal=k[1], nama_kanal=k[2],
                                                jenis_kanal=k[3], is_aktif=True))
        for a in ALASAN:
            self.w.add("ref_alasan_status", dict(kode_alasan=a[0], deskripsi=a[1], kategori=a[2],
                                                 bisa_dicoba_ulang=a[3]))

    # -- petugas ------------------------------------------------------------
    def gen_petugas(self):
        by_kec: dict[str, list[dict]] = defaultdict(list)
        for d in self.desa:
            by_kec[d["kode"][:6]].append(d)
        for kode_kec, desas in by_kec.items():
            for jenis, prefix in (("PENDAMPING_PKH", "PKH"), ("VERIFIKATOR_DESA", "VRF")):
                pid = self.nid("petugas")
                gender = self.rng.choice(["L", "P"])
                nama = (self.fake.first_name_male() if gender == "L" else self.fake.first_name_female()) \
                    + " " + self.fake.last_name()
                self.w.add("petugas_lapangan", dict(
                    id_petugas=pid, nomor_induk_petugas=f"{prefix}{kode_kec}{pid:03d}", nama_lengkap=nama,
                    jenis_petugas=jenis, nomor_hp="08" + self.digits(10, False),
                    email=f"petugas{pid}@dinsos.example.go.id", is_aktif=True))
                for d in desas:
                    self.w.add("penugasan_wilayah_petugas", dict(
                        id_penugasan=self.nid("penugasan"), id_petugas=pid, kode_kelurahan_desa=d["kode"],
                        tanggal_mulai=date(2025, 1, 2), tanggal_selesai=None))
                    self.petugas_by_desa[d["kode"]][jenis].append(pid)

    # -- keluarga -----------------------------------------------------------
    def pick_job(self, eco: str, age: int, gender: str, role: str):
        r = self.rng
        if age < 15:
            return "Belum/Tidak Bekerja", Decimal(0)
        if age < 17:
            return "Belum/Tidak Bekerja", Decimal(0)
        pool = {"low": JOBS_LOW, "mid": JOBS_MID, "high": JOBS_HIGH}[eco]
        if role in ("ISTRI",) and r.random() < 0.6:
            return "Mengurus Rumah Tangga", Decimal(0)
        if role == "ANAK" and age < 25 and r.random() < 0.6:
            return "Pelajar/Mahasiswa", Decimal(0)
        if age >= 65 and r.random() < 0.4:
            return "Tidak Bekerja", Decimal(0)
        job, lo, hi = r.choice(pool)
        inc = round(r.randint(lo, hi), -3) if hi else 0
        if role in ("ANAK", "ORANG_TUA", "ISTRI", "SUAMI"):
            inc = round(inc * r.uniform(0.3, 0.8), -3)
        return job, Decimal(inc).quantize(Decimal("0.01"))

    def gen_household(self, kk_id: int, desa: dict, eco: str, desil, status: str):
        r, fake = self.rng, self.fake
        surname = fake.last_name()
        head_age = int(max(19, min(85, r.triangular(21, 85, 42))))
        head_g = "L" if r.random() < 0.78 else "P"
        people = [(head_age, head_g, "KEPALA_KELUARGA")]
        has_spouse = head_age < 75 and r.random() < (0.75 if head_g == "L" else 0.45)
        if has_spouse:
            sa = max(18, min(90, head_age + r.randint(-6, 4)))
            people.append((sa, "P" if head_g == "L" else "L", "ISTRI" if head_g == "L" else "SUAMI"))
        max_child_age = min(head_age - 19, 30)
        if max_child_age >= 0 and (has_spouse or r.random() < 0.4):
            n_child = r.choices([0, 1, 2, 3, 4], weights=[15, 25, 30, 20, 10])[0]
            for _ in range(n_child):
                people.append((r.randint(0, max_child_age), r.choice(["L", "P"]), "ANAK"))
        if head_age < 60 and r.random() < 0.10:
            people.append((min(95, head_age + r.randint(20, 30)), r.choice(["L", "P"]), "ORANG_TUA"))
        people = people[:8]

        members = []
        for age, g, role in people:
            dob = self.dob_for_age(age)
            nik = self.make_nik(desa["kode"][:6], dob, g)
            first = fake.first_name_male() if g == "L" else fake.first_name_female()
            job, income = self.pick_job(eco, age, g, role)
            # pendidikan
            jenjang = "TIDAK_SEKOLAH"
            drop = 0.12 if eco == "low" else 0.04
            if 7 <= age <= 12 and r.random() > drop:
                jenjang = "SD"
            elif 13 <= age <= 15 and r.random() > drop * 1.5:
                jenjang = "SMP"
            elif 16 <= age <= 18 and r.random() > drop * 2.5:
                jenjang = "SMA"
            elif 19 <= age <= 23 and r.random() < (0.08 if eco == "low" else 0.30):
                jenjang = "PERGURUAN_TINGGI"
            if age < 17 and jenjang != "TIDAK_SEKOLAH":
                job = "Pelajar/Mahasiswa"
            if jenjang == "PERGURUAN_TINGGI":
                job, income = "Pelajar/Mahasiswa", Decimal("0.00")
            disab = r.random() < (0.08 if age >= 70 else 0.035)
            berat = disab and r.random() < 0.2
            hamil = (g == "P" and 18 <= age <= 40 and role in ("KEPALA_KELUARGA", "ISTRI") and r.random() < 0.06)
            members.append(dict(
                id_anggota=self.nid("anggota"), nik=nik, id_kk=kk_id, nama_lengkap=f"{first} {surname}",
                tanggal_lahir=dob, jenis_kelamin=g, hubungan_dalam_keluarga=role, pekerjaan=job,
                penghasilan_bulanan=income, jenjang_pendidikan_saat_ini=jenjang,
                is_disabilitas=disab, is_disabilitas_berat=berat, is_lansia=age >= 60, is_ibu_hamil=hamil,
                is_kepala_keluarga=(role == "KEPALA_KELUARGA"), is_perwakilan_pencairan=False,
                _age=age))
        wakil = next((m for m in members if m["hubungan_dalam_keluarga"] == "ISTRI"), members[0])
        wakil["is_perwakilan_pencairan"] = True
        return members

    def make_nik(self, kode_kec: str, dob: date, g: str) -> str:
        while True:
            day = dob.day + (40 if g == "P" else 0)
            nik = f"{kode_kec}{day:02d}{dob.month:02d}{dob.year % 100:02d}{self.rng.randint(1, 9999):04d}"
            if nik not in self.used_nik:
                self.used_nik.add(nik)
                return nik

    def make_no_kk(self, kode_kec: str) -> str:
        while True:
            d = date(2010, 1, 1) + timedelta(days=self.rng.randint(0, 6000))
            no = f"{kode_kec}{d.day:02d}{d.month:02d}{d.year % 100:02d}{self.rng.randint(1, 9999):04d}"
            if no not in self.used_nokk:
                self.used_nokk.add(no)
                return no

    def gen_keluarga(self):
        r = self.rng
        for _ in range(self.n_kk):
            kk_id = self.nid("kk")
            desa = r.choice(self.desa)
            if r.random() < 0.10:
                status, desil = "NON_DTKS", None
                eco = r.choices(["low", "mid", "high"], weights=[25, 60, 15])[0]
            else:
                status = r.choice(["TERDAFTAR", "PADAN_DUKCAPIL"])
                desil = r.choices(range(1, 11), weights=[20, 18, 16, 14, 10, 8, 6, 4, 2, 2])[0]
                eco = "low" if desil <= 4 else ("mid" if desil <= 7 else "high")
            members = self.gen_household(kk_id, desa, eco, desil, status)
            lo = eco == "low"
            listrik = r.choices([0, 450, 900, 1300, 2200, 3500],
                                weights=[5, 60, 30, 5, 0, 0] if lo else ([0, 10, 50, 30, 10, 0] if eco == "mid" else [0, 0, 10, 40, 35, 15]))[0]
            rumah = r.choices(["MILIK_SENDIRI", "KONTRAK_SEWA", "BEBAS_SEWA", "MENUMPANG", "DINAS", "LAINNYA"],
                              weights=[62, 14, 10, 12, 1, 1] if lo else [75, 18, 4, 2, 1, 0])[0]
            rt, rw = str(r.randint(1, 15)).zfill(3), str(r.randint(1, 12)).zfill(3)
            alamat = (f"{self.fake.street_name()} No. {r.randint(1, 120)}, RT {rt}/RW {rw}, "
                      f"{'Kel.' if desa['jenis'] == 'KELURAHAN' else 'Desa'} {desa['nama']}, "
                      f"Kec. {desa['kec']}, {desa['kab']}, {desa['prov']}")
            kk = dict(
                id_kk=kk_id, no_kk=self.make_no_kk(desa["kode"][:6]), alamat_lengkap=alamat, rt=rt, rw=rw,
                kode_kelurahan_desa=desa["kode"], kode_pos=desa["pos"], skor_desil_kesejahteraan=desil,
                status_dtks=status,
                tanggal_pemutakhiran=date(2025, 1, 1) + timedelta(days=r.randint(0, 545)),
                daya_listrik_va=listrik, status_kepemilikan_rumah=rumah,
                jenis_lantai=r.choices(["TANAH", "KAYU_BAMBU", "SEMEN", "KERAMIK_UBIN"],
                                       weights=[18, 20, 52, 10] if lo else [0, 3, 40, 57])[0],
                jenis_dinding=r.choices(["BAMBU_ANYAMAN", "KAYU", "TEMBOK_SEMEN", "TEMBOK_BATA"],
                                        weights=[12, 30, 30, 28] if lo else [0, 5, 35, 60])[0],
                sumber_air_minum=r.choices(["SUMUR", "MATA_AIR", "AIR_HUJAN", "SUNGAI", "PDAM_LEDENG", "AIR_ISI_ULANG"],
                                           weights=[35, 12, 5, 5, 30, 13] if lo else [10, 2, 0, 0, 60, 28])[0],
                fasilitas_bab=r.choices(["SENDIRI", "BERSAMA", "UMUM", "TIDAK_ADA"],
                                        weights=[55, 20, 15, 10] if lo else [92, 6, 2, 0])[0],
                luas_lantai_m2=Decimal(r.randint(18, 60) if lo else r.randint(40, 150)).quantize(Decimal("0.01")),
                jumlah_kendaraan_bermotor=r.choices([0, 1, 2], weights=[45, 45, 10] if lo else [10, 50, 40])[0],
            )
            kk["_n"] = len(members)
            self.w.add("kartu_keluarga", {k: v for k, v in kk.items() if not k.startswith("_")})
            for m in members:
                self.w.add("anggota_keluarga", {k: v for k, v in m.items() if not k.startswith("_")})
            self.kks.append(kk)
            self.members[kk_id] = members

    # -- komponen bantuan ---------------------------------------------------
    def komponen_for(self, program_id: int, kk_id: int) -> list[tuple[int, int | None, Decimal]]:
        """Daftar (id_komponen, id_anggota|None, nominal) sesuai profil anggota."""
        if program_id == 2:
            return [(8, None, KOMP_NOMINAL[8])]
        if program_id == 3:
            return [(9, None, KOMP_NOMINAL[9])]
        comps = []
        for m in self.members[kk_id]:
            age, c = m["_age"], []
            if m["is_ibu_hamil"]: c.append(1)
            if age <= 6: c.append(2)
            if m["jenjang_pendidikan_saat_ini"] == "SD": c.append(3)
            if m["jenjang_pendidikan_saat_ini"] == "SMP": c.append(4)
            if m["jenjang_pendidikan_saat_ini"] == "SMA": c.append(5)
            if age >= 70: c.append(6)
            if m["is_disabilitas_berat"]: c.append(7)
            if c:
                best = max(c, key=lambda x: KOMP_NOMINAL[x])  # satu komponen per anggota
                comps.append((best, m["id_anggota"], KOMP_NOMINAL[best]))
        comps.sort(key=lambda x: -x[2])
        return comps[:4]  # PKH: maksimal 4 jiwa per KK

    # -- periode ------------------------------------------------------------
    def periods(self):
        weights = [170, 170, 165, 165, 165, 165]
        scale = self.n_tx / 1000
        targets = [round(w * scale) for w in weights]
        targets[-1] += self.n_tx - sum(targets)
        spec = [
            (1, 1, 2026, 3, "PKH Tahap 3 2026", date(2026, 7, 15), date(2026, 9, 15)),
            (2, 2, 2026, 10, "BPNT Oktober 2026", date(2026, 10, 1), date(2026, 10, 31)),
            (3, 3, 2026, 10, "BLT Dana Desa Oktober 2026", date(2026, 10, 1), date(2026, 10, 31)),
            (4, 1, 2026, 4, "PKH Tahap 4 2026", date(2026, 10, 15), date(2026, 12, 31)),
            (5, 2, 2026, 11, "BPNT November 2026", date(2026, 11, 1), date(2026, 11, 30)),
            (6, 3, 2026, 11, "BLT Dana Desa November 2026", date(2026, 11, 1), date(2026, 11, 30)),
        ]
        return [dict(id=s[0], prog=s[1], tahun=s[2], tahap=s[3], label=s[4], mulai=s[5], selesai=s[6],
                     target=t) for s, t in zip(spec, targets)]

    # -- lifecycle status ---------------------------------------------------
    def simulate(self, per: dict, kanal_id: int):
        r = self.rng
        jenis = KANAL_JENIS[kanal_id]
        src = {"BANK": "BANK", "POS": "POS", "AGEN": "AGEN"}[jenis]
        start = datetime.combine(per["mulai"], time(8, 0), WIB) + timedelta(seconds=r.randint(0, 3 * 86400 + 8 * 3600))
        end_dt = datetime.combine(per["selesai"], time(23, 59, 59), WIB)
        ev = [("DIAJUKAN", start, None, "SISTEM", "Pengajuan penyaluran periode berjalan")]
        t = [start]

        def add(status, lo_h, hi_h, reason=None, source="SISTEM", note=None):
            t[0] = t[0] + timedelta(seconds=r.randint(int(lo_h * 3600), int(hi_h * 3600)))
            ev.append((status, t[0], reason, source, note))

        outcome = r.choices(
            ["OK", "VAL_RETRY", "VAL_FINAL", "TRF_RETRY", "TRF_FINAL", "EXPIRED", "FAIL_RETUR"],
            weights=[78, 6, 3, 4, 2, 5, 2])[0]

        if outcome in ("VAL_RETRY", "VAL_FINAL"):
            add("GAGAL", 2, 24, r.choice(ALASAN_VALIDASI), "SISTEM", "Validasi data penerima gagal")
            if outcome == "VAL_FINAL":
                return ev
            add("DIVALIDASI", 24, 168, None, "OPERATOR_DINSOS", "Data diperbaiki oleh operator Dinsos dan divalidasi ulang")
        else:
            add("DIVALIDASI", 6, 72, None, "SISTEM", "Validasi NIK dan rekening berhasil")
        add("DIPROSES_KANAL", 12, 96, None, "SISTEM", "Dana diteruskan ke kanal penyaluran")

        if outcome in ("TRF_RETRY", "TRF_FINAL", "FAIL_RETUR"):
            add("GAGAL", 4, 48, r.choice(ALASAN_TRANSFER), src, "Penyaluran dana gagal di kanal")
            if outcome == "TRF_FINAL":
                return ev
            if outcome == "FAIL_RETUR":
                add("RETUR", 24, 240, "GAGAL_TIDAK_DAPAT_DIPERBAIKI", "OPERATOR_DINSOS", "Dana dikembalikan ke kas")
                return ev
            add("DIVALIDASI", 24, 120, None, "OPERATOR_DINSOS", "Perbaikan data dan pengajuan ulang")
            add("DIPROSES_KANAL", 12, 72, None, "SISTEM", "Dana diteruskan kembali ke kanal")

        add("TERSALUR", 24, 120, None, src, "Dana tersedia untuk dicairkan oleh KPM")
        lag = {"BANK": (24, 24 * 30), "POS": (48, 24 * 45), "AGEN": (24, 24 * 20)}[jenis]
        avail_h = (end_dt - t[0]).total_seconds() / 3600
        if outcome != "EXPIRED" and avail_h >= lag[0]:
            # jeda pencairan mengikuti sisa jendela periode; bila jendela habis -> kedaluwarsa (RETUR)
            add("DICAIRKAN", lag[0], min(lag[1], avail_h), None, src, "Dana diterima KPM")
            return ev
        expire_at = end_dt + timedelta(seconds=r.randint(86400, 7 * 86400))
        expire_at = max(expire_at, ev[-1][1] + timedelta(hours=1))
        ev.append(("RETUR", expire_at, r.choice(ALASAN_RETUR[:2]), src, "Dana dikembalikan karena tidak dicairkan"))
        return ev

    # -- rekening -----------------------------------------------------------
    def account_for(self, kk_id: int, kanal_id: int, tanggal: date) -> str:
        key = (kk_id, kanal_id)
        if kanal_id == 4:  # resi pos unik per transaksi
            return f"POS{tanggal:%Y%m%d}{self.digits(10)}"
        if key not in self.acct:
            n = {1: 15, 2: 10, 3: 13, 5: 16}[kanal_id]
            self.acct[key] = self.digits(n)
        return self.acct[key]

    # -- verifikasi + transaksi --------------------------------------------
    def gen_penyaluran(self):
        r = self.rng
        blocked_all: set[int] = set()
        blocked_prog: dict[int, set[int]] = defaultdict(set)
        prog_recipients: dict[int, set[int]] = defaultdict(set)  # id_program -> kk
        prev_layak: dict[int, set[int]] = {}
        sticky_kanal: dict[tuple[int, int], int] = {}
        stats = defaultdict(int)
        periods = self.periods()
        self.period_rows = []

        for per in periods:
            prog = per["prog"]

            def allowed(kk):
                if kk["id_kk"] in blocked_all or kk["id_kk"] in blocked_prog[prog]:
                    return False
                d, s = kk["skor_desil_kesejahteraan"], kk["status_dtks"]
                if prog == 1:
                    ok = s != "NON_DTKS" and d <= 4 and bool(self.komponen_for(1, kk["id_kk"]))
                    return ok and kk["id_kk"] not in prog_recipients[3]
                if prog == 2:
                    return s != "NON_DTKS" and d <= 4 and kk["id_kk"] not in prog_recipients[3]
                ok = (s == "NON_DTKS") or (d is not None and d <= 5)
                return ok and kk["id_kk"] not in prog_recipients[1] and kk["id_kk"] not in prog_recipients[2]

            pool = [k for k in self.kks if allowed(k)]
            carry = [k for k in pool if k["id_kk"] in prev_layak.get(prog, set())]
            rest = [k for k in pool if k["id_kk"] not in prev_layak.get(prog, set())]
            r.shuffle(carry); r.shuffle(rest)
            ordered = [k for k in carry if r.random() < 0.88] + rest + [k for k in carry if k not in rest]
            seen, queue = set(), []
            for k in ordered:
                if k["id_kk"] not in seen:
                    seen.add(k["id_kk"]); queue.append(k)
            if len(queue) < per["target"]:
                raise SystemExit(f"Pool kandidat {per['label']} ({len(queue)}) < target {per['target']}; naikkan --n-kk")

            layak_now: set[int] = set()
            tx_rows = []
            for kk in queue:
                if len(tx_rows) >= per["target"]:
                    break
                kk_id, members = kk["id_kk"], self.members[kk["id_kk"]]
                was_layak = kk_id in prev_layak.get(prog, set())
                x = r.random()
                p_mampu, p_pindah = (0.03, 0.01) if was_layak else (0.09, 0.02)
                if len(members) == 1 and x < 0.05:
                    status = "MENINGGAL_TUNGGAL"
                elif x < p_pindah:
                    status = "PINDAH"
                elif x < p_pindah + p_mampu:
                    status = "TIDAK_LAYAK_MAMPU"
                else:
                    status = "LAYAK"
                catatan = {"LAYAK": None, "TIDAK_LAYAK_MAMPU": r.choice(CATATAN_TIDAK_MAMPU),
                           "PINDAH": r.choice(CATATAN_PINDAH), "MENINGGAL_TUNGGAL": r.choice(CATATAN_MENINGGAL)}[status]
                jenis_petugas = "PENDAMPING_PKH" if prog == 1 else "VERIFIKATOR_DESA"
                petugas = r.choice(self.petugas_by_desa[kk["kode_kelurahan_desa"]][jenis_petugas])
                metode = (r.choices(["MUSYAWARAH_DESA", "KUNJUNGAN_RUMAH"], weights=[60, 40])[0] if prog == 3
                          else r.choices(["KUNJUNGAN_RUMAH", "VERIFIKASI_DOKUMEN"], weights=[70, 30])[0])
                self.w.add("hasil_verifikasi_kelayakan", dict(
                    id_verifikasi=self.nid("verif"), id_kk=kk_id, id_periode=per["id"], id_petugas=petugas,
                    tanggal_survei=per["mulai"] - timedelta(days=r.randint(7, 45)), metode_survei=metode,
                    status_hasil=status, catatan_alasan_penolakan=catatan))
                stats[f"verif_{status}"] += 1
                if status in ("PINDAH", "MENINGGAL_TUNGGAL"):
                    blocked_all.add(kk_id)
                if status == "TIDAK_LAYAK_MAMPU":
                    blocked_prog[prog].add(kk_id)
                if status != "LAYAK":
                    continue

                # ---- transaksi ----
                comps = self.komponen_for(prog, kk_id)
                assert comps, "KK tanpa komponen tidak boleh sampai ke tahap transaksi"
                nominal = sum((c[2] for c in comps), Decimal(0)).quantize(Decimal("0.01"))
                kanal_id = sticky_kanal.get((kk_id, prog))
                if kanal_id is None or r.random() < 0.10:
                    w = KANAL_WEIGHTS[prog]
                    kanal_id = r.choices(list(w), weights=list(w.values()))[0]
                sticky_kanal[(kk_id, prog)] = kanal_id
                events = [e for e in self.simulate(per, kanal_id) if e[1] <= self.now]
                final = events[-1][0]
                tgl_cair = next((e[1].date() for e in events if e[0] == "DICAIRKAN"), None)
                penerima = next(m for m in members if m["is_perwakilan_pencairan"])
                tid = uuid.UUID(int=r.getrandbits(128), version=4)
                tx_rows.append(dict(
                    id_transaksi=tid, id_kk=kk_id, id_periode=per["id"],
                    id_anggota_penerima=penerima["id_anggota"], id_kanal=kanal_id,
                    nomor_rekening_atau_resi=self.account_for(kk_id, kanal_id, per["mulai"]),
                    nominal_bantuan=nominal, status_terkini=final, tanggal_cair=tgl_cair,
                    status_verifikasi="LAYAK", created_at=events[0][1], updated_at=events[-1][1]))
                for (id_komp, id_ang, nom) in comps:
                    self.w.add("detail_komponen_transaksi", dict(
                        id_detail=self.nid("detail"), id_transaksi=tid, id_kk=kk_id, id_komponen=id_komp,
                        id_anggota=id_ang, nominal_komponen=nom.quantize(Decimal("0.01"))))
                prev = None
                for (st, dt, reason, source, note) in events:
                    self.w.add("log_status_penyaluran", dict(
                        id_log=self.nid("log"), id_transaksi=tid, status_asal=prev, status_baru=st,
                        kode_alasan=reason, waktu_perubahan=dt, sumber_perubahan=source, catatan=note,
                        created_at=dt))
                    prev = st
                layak_now.add(kk_id)
                prog_recipients[prog].add(kk_id)
                stats[f"status_{final}"] += 1
            if len(tx_rows) != per["target"]:
                raise SystemExit(f"Target {per['label']} tidak tercapai: {len(tx_rows)}/{per['target']}")
            prev_layak[prog] = layak_now
            for row in tx_rows:
                self.w.add("transaksi_penyaluran", row)
            total = sum((t["nominal_bantuan"] for t in tx_rows), Decimal(0))
            pagu = (math.ceil(total * Decimal("1.10") / 1_000_000)) * 1_000_000
            kuota = per["target"] + math.ceil(per["target"] * 0.10)
            closed = per["selesai"] < self.today
            self.period_rows.append(dict(per, pagu=pagu, kuota=kuota, closed=closed))
            self.w.add("periode_penyaluran", dict(
                id_periode=per["id"], id_program=prog, tahun_anggaran=per["tahun"], tahap=per["tahap"],
                label_periode=per["label"], tanggal_mulai=per["mulai"], tanggal_selesai=per["selesai"],
                total_pagu_anggaran=Decimal(pagu).quantize(Decimal("0.01")), kuota_kpm=kuota,
                status_periode="AKTIF"))  # AKTIF dulu agar trigger mengizinkan insert; ditutup di akhir file
        self.stats = stats

    def footer(self) -> str:
        lines = ["-- tutup periode yang sudah berakhir (setelah seluruh transaksi dimuat)"]
        for p in self.period_rows:
            if p["closed"]:
                lines.append(f"UPDATE periode_penyaluran SET status_periode = 'SELESAI' WHERE id_periode = {p['id']};")
        return "\n".join(lines)

    def run(self) -> str:
        self.gen_wilayah(); self.gen_master(); self.gen_petugas(); self.gen_keluarga(); self.gen_penyaluran()
        # tabel periode harus ditulis sebelum transaksi: urutan ORDER di SqlWriter sudah menjamin
        header = (f"-- Data sintetis OLTP Bansos | {self.n_tx} transaksi | tanggal acuan {self.today} | "
                  f"dibuat oleh 02_generate_bansos_data.py\n-- Jalankan SETELAH 01_schema_bansos.sql")
        return self.w.render(header, self.footer())


def main():
    ap = argparse.ArgumentParser(description="Generator data sintetis OLTP Bansos")
    ap.add_argument("--output", default=str(Path(__file__).resolve().parent.parent / "sql" / "1_oltp" / "03_seed_bansos.sql"))
    ap.add_argument("--seed", type=int, default=20261206)
    ap.add_argument("--n-transaksi", type=int, default=1000)
    ap.add_argument("--n-kk", type=int, default=None, help="default: 1.15 x jumlah transaksi")
    ap.add_argument("--today", default="2026-12-06", help="tanggal acuan (YYYY-MM-DD)")
    a = ap.parse_args()
    today = date.fromisoformat(a.today)
    now = datetime.combine(today, time(12, 0), WIB)
    g = Generator(a.seed, a.n_transaksi, a.n_kk or int(a.n_transaksi * 1.15), today, now)
    sql = g.run()
    with open(a.output, "w", encoding="utf-8") as f:
        f.write(sql)
    print(f"OK -> {a.output}")
    print(f"  KK: {len(g.kks)} | anggota: {sum(len(v) for v in g.members.values())} | "
          f"transaksi: {len(g.w.rows['transaksi_penyaluran'])} | log: {len(g.w.rows['log_status_penyaluran'])}")
    for k in sorted(g.stats):
        print(f"  {k}: {g.stats[k]}")


if __name__ == "__main__":
    main()
