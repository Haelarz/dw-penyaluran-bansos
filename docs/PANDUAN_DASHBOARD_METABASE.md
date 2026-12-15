# Panduan Setup & Dashboard Metabase (`bi_reader`)

Metabase berjalan di container Docker `metabase-bansos` pada port `3000` dan terhubung satu jaringan Docker (`bansos-net`) dengan `pg-bansos`.

## 1. Persiapan Password Role `bi_reader` (Sekali Saja)

Sebelum menghubungkan Metabase, pastikan role `bi_reader` sudah memiliki password (jangan gunakan `postgres` di BI tool agar data PII di schema `bansos` tetap terproteksi):

```powershell
docker exec -it pg-bansos psql -U postgres -d bansos -c "ALTER ROLE bi_reader WITH PASSWORD 'GANTI_PASSWORD_BI_AMAN';"
```

## 2. Setup Awal di Browser

1. Buka browser ke: **http://localhost:3000**
2. Buat akun admin Metabase lokal (nama, email bebas, password).
3. Pada langkah **Add your data**, pilih **PostgreSQL** dan isi:
   - **Display name:** `DW Bansos (bi_reader)`
   - **Host:** `pg-bansos`
   - **Port:** `5432`
   - **Database name:** `bansos`
   - **Username:** `bi_reader`
   - **Password:** `<password yang baru disetel untuk bi_reader>`
4. Klik **Save** (Metabase akan melakukan sync schema `dw` dan `mart`; schema `bansos`, `stg`, dan `etl` otomatis tersembunyi karena diblokir hak akses).

## 3. Susunan Dashboard "Dashboard Penyaluran Bantuan Sosial"

Buat 1 Dashboard baru bernama **`Monitoring Penyaluran Bansos`** dengan **4 Filter Global** di bagian atas:
- `Bulan Cair` (`tahun_bulan` pada `mart.vw_panel_1_tren_penyaluran` / `mart.vw_panel_3_sla_pencairan`)
- `Program` (`kode_program`)
- `Provinsi` (`nama_provinsi`)
- `Kanal` (`nama_kanal`)

### Baris 1 — Kartu KPI Eksekutif (4 Number Cards)
Sumber: **`mart.vw_ringkasan_kpi_utama`**
1. **Total Dana Dicairkan:** `SELECT total_dana_dicairkan FROM mart.vw_ringkasan_kpi_utama;` (Format: Currency `IDR`)
2. **KK Penerima Unik (Cair):** `SELECT total_kk_penerima_unik FROM mart.vw_ringkasan_kpi_utama;`
3. **Persentase Gagal Final:** `SELECT persen_gagal_final FROM mart.vw_ringkasan_kpi_utama;` (Suffix `%`)
4. **Rata-rata Hari Pengajuan → Cair:** `SELECT rata_rata_hari_ke_cair FROM mart.vw_ringkasan_kpi_utama;` (Suffix `hari`)

### Baris 2 — 4 Panel Utama (Menjawab 4 Pertanyaan Bisnis)
1. **Panel 1 — Tren Dana Tersalur per Bulan & Provinsi (Bar / Line Chart):**
   ```sql
   SELECT tahun_bulan, nama_provinsi, sum(total_dana_tersalur) AS total_dana_tersalur
   FROM mart.vw_panel_1_tren_penyaluran
   GROUP BY tahun_bulan, nama_provinsi
   ORDER BY tahun_bulan, nama_provinsi;
   ```
   *(Opsional tambah tabel drill-down kab/kota & program dari view yang sama.)*

2. **Panel 2 — Persentase Gagal per Kanal & Alasan Terbanyak (Combo/Bar + Table):**
   ```sql
   SELECT nama_kanal, total_transaksi, persen_pernah_gagal, persen_gagal_final,
          alasan_terbanyak, jumlah_kejadian_terbanyak
   FROM mart.vw_panel_2_kegagalan_kanal
   ORDER BY persen_pernah_gagal DESC;
   ```

3. **Panel 3 — Rata-rata Lama Pengajuan ke Cair (Bar Chart per Program & Kanal):**
   ```sql
   SELECT kode_program, nama_kanal,
          round(avg(rata_rata_hari_cair), 2) AS rata_rata_hari_cair
   FROM mart.vw_panel_3_sla_pencairan
   GROUP BY kode_program, nama_kanal
   ORDER BY kode_program, rata_rata_hari_cair DESC;
   ```

4. **Panel 4 — KK per Desil: Diverifikasi vs Menerima vs Tidak Layak (Grouped Bar Chart):**
   ```sql
   SELECT label_desil, kk_diverifikasi, kk_menerima_bantuan, kk_pernah_tidak_layak
   FROM mart.vw_panel_4_desil_verifikasi
   ORDER BY skor_desil_kesejahteraan NULLS LAST;
   ```

### Baris 3 — Scoreboard KPI per Divisi, Realisasi Anggaran, & Cakupan Pusdatin (CSV BPS)
1. **Scoreboard KPI vs Target (Table dengan Conditional Formatting `status_kpi`):**
   ```sql
   SELECT divisi, pemilik_data, nama_kpi, nilai_aktual,
          operator_uji || ' ' || target_nilai || ' ' || satuan AS target,
          status_kpi, sumber_target
   FROM mart.vw_kpi_per_divisi
   ORDER BY kode_kpi;
   ```
2. **Serapan Anggaran & Kuota per Periode (Divisi Anggaran):**
   ```sql
   SELECT label_periode, status_periode, total_pagu_anggaran,
          total_nominal_dicairkan, persen_serapan_pagu, persen_realisasi_kuota
   FROM mart.vw_anggaran_periode
   ORDER BY id_periode;
   ```
3. **Cakupan Penerima vs Estimasi KK Miskin BPS (Divisi Pusdatin — Sumber CSV):**
   ```sql
   SELECT nama_provinsi, nama_kabupaten_kota, estimasi_kk_miskin,
          kk_desil_1_4_dw, kk_penerima_cair, persen_cakupan_desil_1_4,
          persen_cakupan_vs_bps
   FROM mart.vw_pusdatin_cakupan_wilayah
   ORDER BY nama_provinsi, nama_kabupaten_kota;
   ```
4. **Status Kesehatan Pipeline ETL (Monitoring Operasional):**
   ```sql
   SELECT run_id, waktu_mulai, durasi_detik, status,
          jumlah_dq_lulus, jumlah_dq_peringatan, jumlah_dq_gagal_kritis
   FROM mart.vw_etl_status_terakhir
   LIMIT 5;
   ```

---

## 4. Penjelasan Setiap Fitur & Kartu Dashboard Metabase

Dashboard **Monitoring Penyaluran Bansos** (`http://localhost:3000/dashboard/2-monitoring-penyaluran-bansos`) dibagi menjadi **3 Tab** sesuai audiens (Eksekutif, Operasional/Wilayah, dan Pimpinan Divisi/Teknis) dengan **4 Filter Global** di bagian atas.

### A. 4 Filter Global (Interaktivitas Dashboard)
Terletak di baris paling atas untuk melakukan *slice & dice* secara interaktif:
1. **Bulan Cair (`tahun_bulan`):** Menyaring grafik tren dana (`Q44`) dan SLA pencairan (`Q47`) berdasarkan bulan pencairan tertentu (misal `2026-08` atau `2026-11`).
2. **Program (`kode_program`):** Menyaring tren dana (`Q44`), SLA (`Q47`), dan serapan anggaran (`Q50`) untuk program spesifik (`PKH`, `BPNT`, atau `BLT_DD`).
3. **Provinsi (`nama_provinsi`):** Menyaring tren dana (`Q44`), SLA (`Q47`), dan cakupan wilayah vs BPS (`Q51`) per provinsi.
4. **Kanal (`nama_kanal`):** Menyaring tren dana (`Q44`), persentase gagal (`Q46`), detail alasan gagal (`Q45`), dan SLA (`Q47`) untuk kanal tertentu (Bank Mandiri, BRI, BNI, Agen E-Warong, PT Pos Indonesia).

> **Catatan saat ditanya penguji:** Kartu KPI nasional di Baris 1 Tab 1, Grafik Desil (`Q48`), Scoreboard KPI Divisi (`Q49`), dan Status ETL (Tab 3) **sengaja tidak ikut terfilter** agar pimpinan selalu melihat angka *baseline* nasional dan kesehatan pipeline sebagai pembanding tetap.

---

### B. Tab 1 — Ringkasan Eksekutif *(Audiens: Pimpinan / Orang Awam)*
Tujuan: Dalam 5 detik pertama, pimpinan langsung tahu kondisi makro penyaluran tanpa istilah teknis database.

#### Baris 1 — 4 Kartu KPI Utama (`mart.vw_ringkasan_kpi_utama`)
- **KPI 1 — Total Dana Dicairkan (`Q40` | Aktual: `IDR 449.925.000`):**
  - **Untuk apa:** Menunjukkan total realisasi rupiah yang **benar-benar sudah diterima KPM** (hanya status `DICAIRKAN`, dari 887 transaksi). Transaksi yang masih `TERSALUR` (belum diambil) atau `RETUR` bernilai `Rp 0` pada metrik ini agar pimpinan tidak tertipu angka dana yang belum cair.
- **KPI 2 — KK Penerima Unik (Cair) (`Q41` | Aktual: `501 KK`):**
  - **Untuk apa:** Menunjukkan berapa banyak **kepala keluarga berbeda** yang minimal 1 kali menerima dana cair. Angka ini (`501 KK`) lebih kecil dari jumlah transaksi cair (`887 transaksi`) karena 1 KK dapat menerima lebih dari satu tahap/program. Berguna untuk mengukur jangkauan penerima unik.
- **KPI 3 — Persentase Gagal Final (`Q42` | Aktual: `9,9%` | Target Usulan: `≤ 5%`):**
  - **Untuk apa:** Mengukur proporsi transaksi yang berakhir `GAGAL` atau `RETUR` final terhadap total 1.000 transaksi. Karena aktual `9,9%` melampaui batas toleransi `5%`, kartu ini langsung menjadi sinyal peringatan bagi Kepala Seksi Penyaluran untuk membedah kanal bermasalah di Tab 2.
- **KPI 4 — Rata-rata Hari Pengajuan ke Cair (`Q43` | Aktual: `20,33 hari` | Target Usulan: `≤ 14 hari`):**
  - **Untuk apa:** Mengukur kecepatan layanan (SLA) sejak bantuan `DIAJUKAN` hingga `DICAIRKAN`. Karena `20,33 hari` lebih lambat dari target `14 hari`, kartu ini memicu evaluasi proses pencairan per program dan kanal di Tab 2.

#### Baris 2 — 2 Progress Bar Ketercapaian Target
- **Progress 1 — Progress Pencairan Transaksi (`Q53` | Aktual: `88,7%` vs Goal `95%`):**
  - **Untuk apa:** Visualisasi instan seberapa dekat rasio keberhasilan pencairan (`KPI_PEN_01`) terhadap target 95%.
- **Progress 2 — Progress Ketepatan Sasaran Desil 1–4 (`Q54` | Aktual: `87,26%` vs Goal `90%`):**
  - **Untuk apa:** Menunjukkan porsi penerima cair yang berasal dari kelompok prioritas miskin/rentan Desil 1–4 (`KPI_PUS_01`). Memudahkan Pusdatin melihat apakah penyaluran sudah tepat sasaran.

#### Baris 3 — 2 Grafik Utama Eksekutif
- **Grafik 1 — Tren Dana Tersalur per Bulan & Provinsi (`Q44` | Area Chart | Menjawab Q1):**
  - **Untuk apa:** Memantau lonjakan/penurunan dana tiap bulan (Juli–Desember 2026) sekaligus membandingkan distribusi antar provinsi. Pimpinan bisa melihat puncak serapan (Agustus & November 2026) dan sisa pencairan Desember (`PKH Tahap 4` masih aktif).
- **Grafik 2 — Ketepatan Sasaran: Keluarga per Kelompok Desil (`Q48` | Grouped Bar Chart | Menjawab Q4):**
  - **Untuk apa:** Membandingkan 3 metrik per kelompok desil (Desil 1 s.d. 5+ & Non-DTKS): **KK Diverifikasi**, **KK Menerima Bantuan**, dan **KK Tidak Layak**.
  - **Nilai Teknis Penting:** Menggunakan **SCD Tipe 2** pada `dw.dim_keluarga` sesuai versi **saat survei dilakukan** (*point-in-time*), sehingga audit historis tidak rusak jika skor desil KK berubah di masa depan.

---

### C. Tab 2 — Analisis Penyaluran & Wilayah *(Audiens: Manajer Operasional & Wilayah)*
Tujuan: Membedah akar masalah (*root cause*) dari angka merah di Tab 1.

- **Grafik 1 — Persentase Gagal per Kanal (`Q46` | Bar Chart | Menjawab Q2):**
  - **Untuk apa:** Membandingkan dua metrik tiap kanal: **Pernah Gagal (%)** (sempat gagal lalu berhasil di-retry) vs **Gagal Final (%)** (benar-benar gagal/retur). Membantu Kepala Seksi Penyaluran menilai kanal mana yang paling bermasalah (misal Bank Mandiri 11,52% & Agen E-Warong 11,65% dibanding Bank BNI 8,47%).
- **Grafik 2 — Rata-rata Waktu Pencairan per Program & Kanal (`Q47` | Bar Chart | Menjawab Q3):**
  - **Untuk apa:** Membedah kombinasi program & kanal mana yang paling lambat melampaui SLA 14 hari (misal PKH rata-rata 24,53 hari vs BPNT 17,88 hari).
- **Tabel 1 — Detail Kegagalan & Alasan Terbanyak per Kanal (`Q45` | Table):**
  - **Untuk apa:** Pelengkap `Q46` untuk menentukan **tindakan korektif spesifik** per kanal. Contoh: di Bank Mandiri penyebab terbanyak `NAMA_TIDAK_SESUAI_BUKU_TABUNGAN` (solusi: pembersihan data rekening), sedangkan di PT Pos & BRI penyebab terbanyak `GANGGUAN_SISTEM_KANAL` (solusi: eskalasi teknis SLA).
- **Tabel 2 — Serapan Anggaran & Kuota per Periode (`Q50` | Table | Divisi Anggaran):**
  - **Untuk apa:** Memantau Pagu Anggaran, Dana Dicairkan, Serapan Pagu (%), Realisasi Kuota (%), dan Status Periode (`AKTIF`/`DITUTUP`) untuk keputusan realokasi anggaran atau percepatan tahap yang masih aktif.
- **Tabel 3 — Cakupan Penerima vs Estimasi KK Miskin BPS (`Q51` | Table | Divisi Pusdatin):**
  - **Untuk apa:** Membandingkan jumlah KK penerima cair dan Desil 1–4 terdaftar terhadap **sumber data kedua (CSV `data/referensi_bps_wilayah.csv`)** per kabupaten/kota. Membantu Pusdatin memprioritaskan wilayah dengan gap cakupan terbesar.

---

### D. Tab 3 — KPI Divisi & Status ETL *(Audiens: Pimpinan Divisi & Reviewer Teknis)*
Tujuan: Evaluasi target 4 divisi sekaligus membuktikan kesegaran data (*data freshness*) dan kualitas data.

- **3 Kartu Kesehatan Data (`Q55`, `Q56`, `Q57` dari `mart.vw_etl_status_terakhir`):**
  - **`Q55` (Pembaruan Data Terakhir):** Memberi kepastian kapan terakhir kali Data Warehouse disinkronkan.
  - **`Q56` (Status Pipeline ETL Terakhir):** Menampilkan status eksekusi terbaru (`SUKSES` / `SUKSES_PERINGATAN` / `GAGAL`).
  - **`Q57` (Aturan Kualitas Data Lulus):** Menampilkan `30 / 30` sebagai bukti seluruh gerbang DQ (SUMBER, STG, DW) lulus tanpa pelanggaran kritis.
- **Scoreboard KPI per Divisi vs Target (`Q49` | Table dari `mart.vw_kpi_per_divisi`):**
  - **Untuk apa:** Menampilkan **9 KPI lintas 4 divisi** beserta pemilik data, nilai aktual, target, status warna (**Hijau = TERCAPAI**, **Merah = BELUM_TERCAPAI**), dan kolom **`ASUMSI_USULAN`** (transparansi target):
    1. *Penyaluran:* `KPI_PEN_01` (% Cair 88,70% vs ≥95%), `KPI_PEN_02` (% Gagal Final 9,90% vs ≤5%), `KPI_PEN_03` (SLA 20,33 hari vs ≤14 hari).
    2. *Anggaran:* `KPI_ANG_01` (% Serapan Pagu 80,78% vs ≥95%), `KPI_ANG_02` (% Realisasi Kuota 90,74% vs ≥95%).
    3. *Verifikasi Lapangan:* `KPI_VER_01` (% KK Layak 92,08% vs ≥85% — **Tercapai**), `KPI_VER_02` (% Tidak Layak Mampu 5,80% vs ≤10% — **Tercapai**).
    4. *Pusdatin DTKS:* `KPI_PUS_01` (Ketepatan Sasaran Desil 1–4 87,26% vs ≥90%), `KPI_PUS_02` (Cakupan Desil 1–4 60,39% vs ≥80%).
- **Riwayat Kesehatan Pipeline ETL (`Q52` | Table):**
  - **Untuk apa:** Menampilkan 5 eksekusi ETL terakhir (ID Run, waktu mulai, durasi detik, status, dan rincian DQ) secara aman lewat view `mart` tanpa membuka akses ke `schema etl`.

---

## 5. Ringkasan Fitur Panel Admin ETL (`http://localhost:8500`)

Panel Admin Web (`app/16_etl_admin_panel.py`) sengaja dipisah dari Metabase demi prinsip **Separation of Duties & Least Privilege** (Metabase memakai `bi_reader` read-only bebas PII; Panel Admin memakai `etl_user`/admin):

1. **Tab 1 — Pipeline & Jadwal ETL:**
   - **4 Kartu Metrik Live:** Status ETL terakhir, kelulusan DQ (`30/30`), *Data Freshness* & durasi, serta cek cepat Total Dana Cair & KK Unik.
   - **Diagram Alur 5 Tahap (Live):** Jumlah tabel & baris aktual dari `Sumber (OLTP + CSV)` → `Staging (bebas PII)` → `Gerbang 30 DQ` → `Warehouse (dw)` → `Data Mart (mart)`.
   - **Penjadwalan Otomatis & Mode Demo:** Mendukung mode `Harian (02:00)`, `Interval`, dan tombol **"Mode Demo (Tiap 15 Detik)"** dengan *live countdown* + penyimpanan persisten di `logs/etl_schedule.json`.
   - **Tombol Jalankan ETL Manual & Log Live:** Memicu `muat_csv_bps` + `CALL etl.run_pipeline()` dengan proteksi `ETL_LOCK` + `pg_try_advisory_lock`.
2. **Tab 2 — Kueri SQL & Skema DW:**
   - **SQL Query Runner (Read-Only 3 Lapis):** Dilengkapi **7 Preset 1-Klik** (`Q1`, `Q2`, `Q3`, `Q4`, `KPI Divisi`, `SCD Tipe 2`, `CSV BPS`) + ekspor CSV, dibatasi sesi `readonly=True` dan timeout 10 detik.
   - **Tabel Referensi Skema DW:** Menampilkan Grain, Kunci (PK/BK/DD), dan tipe Riwayat (SCD1/SCD2) dari 4 fakta & 8 dimensi.
3. **Tab 3 — 30 Aturan Data Quality:** Daftar lengkap 30 aturan (`SUMBER` 11, `STG` 9, `DW` 10), severity (`KRITIS` rollback otomatis vs `PERINGATAN`), dan status kelulusan run terakhir.
4. **Tab 4 — Langkah ETL & Watermark:** Rincian 10 langkah eksekusi (`baris_diproses = 0` pada re-run membuktikan idempotensi) dan 5 watermark inkremental (`updated_at` & `id_log`).
5. **Tab 5 — Koneksi Database:** Pengaturan host/port/user/password dengan simpan otomatis ke `.env` (diabaikan `.gitignore`).

---

## 6. Alur Demo Presentasi Langkah demi Langkah (±6 Menit)

### Persiapan Sebelum Tampil
Jalankan satu perintah di PowerShell:
```powershell
.\scripts\start_dashboard.ps1
```
Pastikan dua tab browser sudah terbuka: **Metabase (`localhost:3000`)** dan **Panel Admin ETL (`localhost:8500`)**.

---

### Tahap 1: Demo Metabase — Untuk Reviewer Bisnis (±3 Menit)

1. **Buka Tab 1 (`Ringkasan Eksekutif`) — 60 detik**
   - *Arahkan kursor ke Baris 1 (4 Kartu KPI):*
     > "Di halaman utama untuk pimpinan, dalam 5 detik langsung terlihat 4 angka makro: **Total Dana Cair Rp 449,925 juta** dari 887 transaksi untuk **501 KK unik**. Namun ada dua sinyal masalah: **Gagal Final masih 9,9%** (melebihi target 5%) dan **waktu cair rata-rata 20,33 hari** (melebihi target SLA 14 hari)."
   - *Arahkan ke Baris 2 (Progress Bar) & Baris 3 (2 Grafik):*
     > "Progress bar menunjukkan pencairan 88,7% dari target 95% dan ketepatan sasaran Desil 1–4 sebesar 87,26% dari target 90%. Di bawahnya, grafik tren menjawab Q1 (lonjakan di Agustus & November), dan grafik Desil menjawab Q4 dengan akurasi historis **SCD Tipe 2 saat survei**."

2. **Pindah ke Tab 2 (`Analisis Penyaluran & Wilayah`) — 60 detik**
   - *Klik Filter Global `Program` → pilih `PKH` (lalu reset lagi):*
     > "Untuk membedah penyebab angka merah tadi, manajer operasional bisa memakai 4 filter global. Di sini terlihat perbandingan **Pernah Gagal vs Gagal Final per kanal** (Q2), **SLA per program dan kanal** (Q3), serta **alasan gagal dominan** — misalnya Bank Mandiri dominan nama tidak cocok buku tabungan, sedangkan PT Pos dan BRI dominan gangguan sistem kanal."
   - *Scroll ke bawah (Tabel Anggaran & Tabel Cakupan BPS):*
     > "Di bawahnya ada tabel serapan pagu untuk Divisi Anggaran, dan paling bawah adalah bukti integrasi **sumber data kedua dari CSV BPS** (`referensi_bps_wilayah.csv`) untuk membandingkan cakupan penerima kita terhadap estimasi KK miskin BPS per kabupaten/kota."

3. **Pindah ke Tab 3 (`KPI Divisi & Status ETL`) — 60 detik**
   - *Tunjukkan Scoreboard 9 KPI & 3 Kartu Kesehatan Data:*
     > "Di Tab 3, pimpinan melihat **Scoreboard 9 KPI lintas 4 divisi** lengkap dengan pemilik datanya. Verifikasi Lapangan sudah hijau (tercapai), sedangkan Penyaluran, Anggaran, dan Pusdatin masih merah karena target layanan `ASUMSI_USULAN` belum terpenuhi dan PKH Tahap 4 masih aktif. Di atasnya juga tampil **Data Freshness** dan **`30 / 30` aturan Data Quality lulus**. Perlu dicatat, Metabase ini terhubung memakai role **`bi_reader` read-only** sehingga seluruh data PII (`nik`, `no_kk`, alamat) di schema `bansos` diblokir total."

---

### Tahap 2: Demo Panel Admin ETL — Untuk Reviewer Teknis (±3 Menit)

4. **Buka Panel Admin ETL (`localhost:8500`) — Tab 1 (`Pipeline & Jadwal ETL`) — 60 detik**
   - *Tunjukkan Diagram 5 Tahap Live:*
     > "Eksekusi ETL kami pisahkan di Panel Admin port 8500 memakai role `etl_user`. Diagram 5 tahap ini bukan teks statis, melainkan angka tabel dan baris **live dari PostgreSQL**: dari 17 tabel OLTP + CSV BPS → 13 tabel Staging bebas PII → Gerbang 30 DQ → 12 tabel Star Schema DW → 10 view Data Mart."
   - *Klik tombol **"Mode Demo (Tiap 15 Detik)"**:*
     > "Di produksi jadwalnya Harian pukul 02:00 dan tersimpan persisten di `logs/etl_schedule.json`. Untuk demo, saya aktifkan Mode Demo 15 detik — saat countdown menyentuh `00:00`, pipeline otomatis memuat CSV BPS dan memanggil `etl.run_pipeline()`, log `[JADWAL OTOMATIS]` muncul, dan `Run ID` bertambah."
   - *(Setelah 1 kali run otomatis berhasil, kembalikan mode ke **Harian 02:00** dan klik **Simpan Jadwal**.)*

5. **Buka Tab 3 (`30 Aturan DQ`) & Tab 4 (`Langkah ETL & Watermark`) — 50 detik**
   - *Tunjukkan daftar 30 aturan DQ:*
     > "Seluruh 30 aturan DQ (11 SUMBER, 9 STG, 10 DW) lulus. Jika ada aturan `KRITIS` yang gagal, sub-transaksi atomik otomatis melakukan `ROLLBACK` agar DW tidak tercemar."
   - *Pindah ke Tab 4:*
     > "Urutan 10 langkah ETL berjalan ketat dari Dimensi dulu baru Fakta. Pada run terbaru tanpa data baru, `baris_diproses = 0`, membuktikan ekstraksi berbasis **5 watermark (`updated_at` & `id_log`)** berjalan inkremental dan idempoten tanpa duplikasi."

6. **Buka Tab 2 (`Kueri SQL & Skema DW`) — 70 detik**
   - *Klik Preset **`Q1`** → klik Jalankan:*
     > "Ini pembuktian query langsung ke `dw.fact_penyaluran`: tepat **887 transaksi cair = Rp 449.925.000**, 100% cocok dengan Metabase dan rekonsiliasi OLTP."
   - *Klik Preset **`SCD Tipe 2`** → klik Jalankan:*
     > "Di `dw.dim_keluarga`, terlihat jelas kolom riwayat `berlaku_dari`, `berlaku_sampai`, `is_current`, serta **tidak ada satupun kolom PII**."
   - *Scroll sedikit ke bawah (Tabel Referensi Skema DW):*
     > "Di bagian bawah terangkum Grain, Kunci (Surrogate/Business/Degenerate Key), dan penanganan riwayat untuk seluruh 4 tabel fakta dan 8 dimensi Kimball kami. Demo selesai."
