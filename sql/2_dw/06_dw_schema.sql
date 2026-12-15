-- =====================================================================
--  DATA WAREHOUSE BANSOS (star schema)  |  schema: dw  | PostgreSQL 13+
--  Dijalankan di database yang SAMA dengan OLTP (schema bansos harus sudah terisi).
--  Fakta:
--    fact_penyaluran      accumulating snapshot, grain = 1 transaksi (KK x periode)
--    fact_status_event    transaction fact,      grain = 1 perubahan status
--    fact_verifikasi      transaction fact,      grain = 1 hasil verifikasi (KK x periode)
--  Dimensi: tanggal, wilayah, program, periode, kanal, alasan, petugas, keluarga (SCD Tipe 2)
--  Catatan privasi: NIK dan nomor KK sengaja TIDAK dibawa ke DW.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS dw;
SET search_path TO dw, public;

-- ---------------------------------------------------------------------
-- DIMENSI
-- ---------------------------------------------------------------------
CREATE TABLE dim_tanggal (
    date_key          INTEGER     PRIMARY KEY,           -- yyyymmdd; 99991231 = "belum terjadi"
    tanggal           DATE        NOT NULL UNIQUE,
    tahun             SMALLINT    NOT NULL,
    kuartal           SMALLINT    NOT NULL,
    bulan             SMALLINT    NOT NULL,
    nama_bulan        VARCHAR(20) NOT NULL,
    tahun_bulan       CHAR(7)     NOT NULL,              -- 'YYYY-MM'
    hari_dalam_bulan  SMALLINT    NOT NULL,
    nama_hari         VARCHAR(10) NOT NULL,
    is_akhir_pekan    BOOLEAN     NOT NULL
);

CREATE TABLE dim_wilayah (
    wilayah_key          INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kode_kelurahan_desa  CHAR(10)     NOT NULL UNIQUE,   -- natural key
    nama_kelurahan_desa  VARCHAR(100) NOT NULL,
    jenis_kelurahan_desa VARCHAR(10)  NOT NULL,
    kode_kecamatan       CHAR(6)      NOT NULL,
    nama_kecamatan       VARCHAR(100) NOT NULL,
    kode_kabupaten_kota  CHAR(4)      NOT NULL,
    nama_kabupaten_kota  VARCHAR(100) NOT NULL,
    jenis_kabupaten_kota VARCHAR(10)  NOT NULL,
    kode_provinsi        CHAR(2)      NOT NULL,
    nama_provinsi        VARCHAR(100) NOT NULL,
    etl_updated_at       TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX ix_dim_wilayah_kab  ON dim_wilayah (kode_kabupaten_kota);
CREATE INDEX ix_dim_wilayah_prov ON dim_wilayah (kode_provinsi);

CREATE TABLE dim_program (
    program_key      SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_program       SMALLINT     NOT NULL UNIQUE,
    kode_program     VARCHAR(20)  NOT NULL,
    nama_program     VARCHAR(150) NOT NULL,
    kategori_bantuan VARCHAR(10)  NOT NULL,
    sumber_dana      VARCHAR(20)  NOT NULL,
    etl_updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE dim_periode (
    periode_key         INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_periode          INTEGER       NOT NULL UNIQUE,
    kode_program        VARCHAR(20)   NOT NULL,
    label_periode       VARCHAR(60)   NOT NULL,
    tahun_anggaran      SMALLINT      NOT NULL,
    tahap               SMALLINT      NOT NULL,
    tanggal_mulai       DATE          NOT NULL,
    tanggal_selesai     DATE          NOT NULL,
    total_pagu_anggaran NUMERIC(18,2) NOT NULL,
    kuota_kpm           INTEGER       NOT NULL,
    status_periode      VARCHAR(10)   NOT NULL,
    etl_updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE TABLE dim_kanal (
    kanal_key      SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_kanal       SMALLINT     NOT NULL UNIQUE,
    kode_kanal     VARCHAR(20)  NOT NULL,
    nama_kanal     VARCHAR(100) NOT NULL,
    jenis_kanal    VARCHAR(10)  NOT NULL,
    etl_updated_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE dim_alasan (
    alasan_key        SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kode_alasan       VARCHAR(40)  NOT NULL UNIQUE,      -- 'TIDAK_ADA' = baris sentinel
    deskripsi         VARCHAR(255) NOT NULL,
    kategori          VARCHAR(15)  NOT NULL,
    bisa_dicoba_ulang BOOLEAN      NOT NULL,
    etl_updated_at    TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE TABLE dim_petugas (
    petugas_key         INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_petugas          BIGINT       NOT NULL UNIQUE,
    nomor_induk_petugas VARCHAR(30)  NOT NULL,
    nama_lengkap        VARCHAR(150) NOT NULL,
    jenis_petugas       VARCHAR(25)  NOT NULL,
    etl_updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- SCD Tipe 2: setiap perubahan atribut terlacak membuat versi baru
CREATE TABLE dim_keluarga (
    keluarga_key             INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_kk                    BIGINT      NOT NULL,        -- natural key (business key)
    kode_kelurahan_desa      CHAR(10)    NOT NULL,
    skor_desil_kesejahteraan SMALLINT,
    kelompok_desil           VARCHAR(15) NOT NULL,        -- DESIL_1_4 | DESIL_5_7 | DESIL_8_10 | TANPA_DESIL
    status_dtks              VARCHAR(20) NOT NULL,
    status_kepemilikan_rumah VARCHAR(20) NOT NULL,
    daya_listrik_va          INTEGER     NOT NULL,
    jenis_lantai             VARCHAR(20),
    jumlah_anggota           SMALLINT    NOT NULL,
    hash_atribut             CHAR(32)    NOT NULL,        -- md5 atribut yang dilacak
    berlaku_dari             DATE        NOT NULL,
    berlaku_sampai           DATE        NOT NULL DEFAULT DATE '9999-12-31',
    is_current               BOOLEAN     NOT NULL DEFAULT TRUE,
    CONSTRAINT ux_dim_keluarga_versi UNIQUE (id_kk, berlaku_dari),
    CONSTRAINT ck_dim_keluarga_rentang CHECK (berlaku_sampai >= berlaku_dari)
);
CREATE UNIQUE INDEX ux_dim_keluarga_current ON dim_keluarga (id_kk) WHERE is_current;
CREATE INDEX ix_dim_keluarga_desil ON dim_keluarga (skor_desil_kesejahteraan);

-- ---------------------------------------------------------------------
-- FAKTA
-- ---------------------------------------------------------------------
-- Accumulating snapshot: 1 baris per transaksi, kolom milestone diisi seiring status maju
CREATE TABLE fact_penyaluran (
    penyaluran_key              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_transaksi                UUID        NOT NULL UNIQUE,          -- degenerate dimension
    keluarga_key                INTEGER     NOT NULL REFERENCES dim_keluarga (keluarga_key),
    wilayah_key                 INTEGER     NOT NULL REFERENCES dim_wilayah (wilayah_key),
    program_key                 SMALLINT    NOT NULL REFERENCES dim_program (program_key),
    periode_key                 INTEGER     NOT NULL REFERENCES dim_periode (periode_key),
    kanal_key                   SMALLINT    NOT NULL REFERENCES dim_kanal (kanal_key),
    tanggal_diajukan_key        INTEGER     NOT NULL REFERENCES dim_tanggal (date_key),
    tanggal_divalidasi_key      INTEGER     NOT NULL DEFAULT 99991231 REFERENCES dim_tanggal (date_key),
    tanggal_diproses_kanal_key  INTEGER     NOT NULL DEFAULT 99991231 REFERENCES dim_tanggal (date_key),
    tanggal_tersalur_key        INTEGER     NOT NULL DEFAULT 99991231 REFERENCES dim_tanggal (date_key),
    tanggal_cair_key            INTEGER     NOT NULL DEFAULT 99991231 REFERENCES dim_tanggal (date_key),
    tanggal_retur_key           INTEGER     NOT NULL DEFAULT 99991231 REFERENCES dim_tanggal (date_key),
    -- ukuran
    nominal_bantuan             NUMERIC(15,2) NOT NULL,
    nominal_dicairkan           NUMERIC(15,2) NOT NULL DEFAULT 0,      -- = nominal_bantuan bila DICAIRKAN
    jumlah_kegagalan            SMALLINT    NOT NULL DEFAULT 0,
    jumlah_perubahan_status     SMALLINT    NOT NULL,
    lag_hari_diajukan_ke_tersalur NUMERIC(8,2),
    lag_hari_diajukan_ke_cair   NUMERIC(8,2),
    -- flag
    status_terkini              VARCHAR(25) NOT NULL,
    is_dicairkan                BOOLEAN     NOT NULL,
    is_pernah_gagal             BOOLEAN     NOT NULL,                  -- pernah berstatus GAGAL
    is_gagal_atau_retur_final   BOOLEAN     NOT NULL,                  -- status akhir GAGAL / RETUR
    etl_loaded_at               TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_fp_keluarga ON fact_penyaluran (keluarga_key);
CREATE INDEX ix_fp_wilayah  ON fact_penyaluran (wilayah_key);
CREATE INDEX ix_fp_program  ON fact_penyaluran (program_key);
CREATE INDEX ix_fp_periode  ON fact_penyaluran (periode_key);
CREATE INDEX ix_fp_kanal    ON fact_penyaluran (kanal_key);
CREATE INDEX ix_fp_cair     ON fact_penyaluran (tanggal_cair_key);

-- Fakta peristiwa: 1 baris per perubahan status (sumber analisis alasan kegagalan)
CREATE TABLE fact_status_event (
    id_log           BIGINT      PRIMARY KEY,                           -- degenerate (id log OLTP)
    id_transaksi     UUID        NOT NULL,
    tanggal_key      INTEGER     NOT NULL REFERENCES dim_tanggal (date_key),
    waktu_perubahan  TIMESTAMPTZ NOT NULL,
    wilayah_key      INTEGER     NOT NULL REFERENCES dim_wilayah (wilayah_key),
    program_key      SMALLINT    NOT NULL REFERENCES dim_program (program_key),
    periode_key      INTEGER     NOT NULL REFERENCES dim_periode (periode_key),
    kanal_key        SMALLINT    NOT NULL REFERENCES dim_kanal (kanal_key),
    alasan_key       SMALLINT    NOT NULL REFERENCES dim_alasan (alasan_key),
    status_asal      VARCHAR(25),
    status_baru      VARCHAR(25) NOT NULL,
    sumber_perubahan VARCHAR(20) NOT NULL,
    is_kegagalan     BOOLEAN     NOT NULL,                              -- status_baru = GAGAL
    is_retur         BOOLEAN     NOT NULL,                              -- status_baru = RETUR
    etl_loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_fse_transaksi ON fact_status_event (id_transaksi);
CREATE INDEX ix_fse_kanal     ON fact_status_event (kanal_key, alasan_key) WHERE is_kegagalan;
CREATE INDEX ix_fse_tanggal   ON fact_status_event (tanggal_key);

-- Fakta verifikasi: 1 baris per KK x periode (termasuk yang tidak layak)
CREATE TABLE fact_verifikasi (
    id_verifikasi        BIGINT      PRIMARY KEY,                       -- degenerate
    keluarga_key         INTEGER     NOT NULL REFERENCES dim_keluarga (keluarga_key),  -- versi yang berlaku saat survei
    wilayah_key          INTEGER     NOT NULL REFERENCES dim_wilayah (wilayah_key),
    program_key          SMALLINT    NOT NULL REFERENCES dim_program (program_key),
    periode_key          INTEGER     NOT NULL REFERENCES dim_periode (periode_key),
    petugas_key          INTEGER     NOT NULL REFERENCES dim_petugas (petugas_key),
    tanggal_survei_key   INTEGER     NOT NULL REFERENCES dim_tanggal (date_key),
    status_hasil         VARCHAR(25) NOT NULL,
    metode_survei        VARCHAR(20) NOT NULL,
    is_layak             BOOLEAN     NOT NULL,
    is_tidak_layak       BOOLEAN     NOT NULL,                          -- LAYAK <> status_hasil
    is_menerima_bantuan  BOOLEAN     NOT NULL,                          -- ada transaksi DICAIRKAN pada KK x periode ini
    etl_loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_fv_keluarga ON fact_verifikasi (keluarga_key);
CREATE INDEX ix_fv_wilayah  ON fact_verifikasi (wilayah_key);
CREATE INDEX ix_fv_program  ON fact_verifikasi (program_key);
CREATE INDEX ix_fv_periode  ON fact_verifikasi (periode_key);
CREATE INDEX ix_fv_petugas  ON fact_verifikasi (petugas_key);
