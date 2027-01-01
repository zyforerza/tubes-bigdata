-- DDL data warehouse ETL (PostgreSQL), dibuat dari kamus SKEMA di etl/transform.py

CREATE TABLE IF NOT EXISTS dim_tanggal (
    tanggal_key INTEGER NOT NULL,
    tanggal TIMESTAMP,
    tahun SMALLINT,
    kuartal SMALLINT,
    bulan SMALLINT,
    nama_bulan TEXT,
    hari SMALLINT,
    nama_hari TEXT,
    akhir_pekan BOOLEAN,
    periode_lengkap BOOLEAN,
    CONSTRAINT pk_dim_tanggal PRIMARY KEY (tanggal_key)
);

CREATE TABLE IF NOT EXISTS dim_cuaca (
    cuaca_key BIGINT NOT NULL,
    waktu_utc TIMESTAMP,
    suhu_c DOUBLE PRECISION,
    kelembapan_pct DOUBLE PRECISION,
    suhu_terasa_c DOUBLE PRECISION,
    presipitasi_mm DOUBLE PRECISION,
    hujan_mm DOUBLE PRECISION,
    salju_cm DOUBLE PRECISION,
    kode_cuaca_wmo SMALLINT,
    kategori_cuaca_api TEXT,
    tutupan_awan_pct DOUBLE PRECISION,
    tekanan_hpa DOUBLE PRECISION,
    kecepatan_angin_kmh DOUBLE PRECISION,
    embusan_angin_kmh DOUBLE PRECISION,
    siang BOOLEAN,
    ada_presipitasi BOOLEAN,
    suhu_beku BOOLEAN,
    angin_kencang BOOLEAN,
    suhu_norm DOUBLE PRECISION,
    kecepatan_angin_norm DOUBLE PRECISION,
    suhu_outlier BOOLEAN,
    angin_outlier BOOLEAN,
    cuaca_cerah SMALLINT,
    cuaca_berawan SMALLINT,
    cuaca_kabut SMALLINT,
    cuaca_gerimis SMALLINT,
    cuaca_hujan SMALLINT,
    cuaca_salju SMALLINT,
    cuaca_badai_petir SMALLINT,
    CONSTRAINT pk_dim_cuaca PRIMARY KEY (cuaca_key)
);

CREATE TABLE IF NOT EXISTS dim_kondisi (
    kondisi_key TEXT NOT NULL,
    cuaca_laporan TEXT,
    pencahayaan TEXT,
    permukaan_jalan TEXT,
    cacat_jalan TEXT,
    alat_pengendali TEXT,
    cuaca_buruk_laporan BOOLEAN,
    kondisi_gelap BOOLEAN,
    jalan_licin BOOLEAN,
    ada_cacat_jalan BOOLEAN,
    CONSTRAINT pk_dim_kondisi PRIMARY KEY (kondisi_key)
);

CREATE TABLE IF NOT EXISTS dim_jenis_kecelakaan (
    jenis_key TEXT NOT NULL,
    jenis_tabrakan_pertama TEXT,
    tipe_kecelakaan TEXT,
    tipe_jalur TEXT,
    CONSTRAINT pk_dim_jenis_kecelakaan PRIMARY KEY (jenis_key)
);

CREATE TABLE IF NOT EXISTS fact_kecelakaan (
    crash_record_id TEXT NOT NULL,
    tanggal_key INTEGER NOT NULL,
    cuaca_key BIGINT NOT NULL,
    kondisi_key TEXT NOT NULL,
    jenis_key TEXT NOT NULL,
    waktu_kejadian_utc TIMESTAMP,
    waktu_lapor_utc TIMESTAMP,
    waktu_kejadian_lokal TIMESTAMP,
    waktu_ambigu_dst BOOLEAN,
    jam SMALLINT,
    periode_waktu TEXT,
    periode_dini_hari SMALLINT,
    periode_pagi SMALLINT,
    periode_siang SMALLINT,
    periode_sore SMALLINT,
    periode_malam SMALLINT,
    jam_sibuk BOOLEAN,
    jeda_lapor_jam DOUBLE PRECISION,
    jeda_lapor_jam_cap DOUBLE PRECISION,
    jeda_lapor_outlier BOOLEAN,
    jeda_lapor_norm DOUBLE PRECISION,
    batas_kecepatan DOUBLE PRECISION,
    batas_kecepatan_imputasi BOOLEAN,
    jumlah_kendaraan SMALLINT,
    jumlah_kendaraan_outlier BOOLEAN,
    cedera_total SMALLINT,
    cedera_fatal SMALLINT,
    cedera_berat SMALLINT,
    data_cedera_lengkap BOOLEAN,
    tingkat_keparahan TEXT,
    tingkat_keparahan_kode SMALLINT,
    kecelakaan_berat BOOLEAN,
    rasio_cedera_per_kendaraan DOUBLE PRECISION,
    kategori_kerusakan TEXT,
    skala_kerusakan SMALLINT,
    penyebab_utama TEXT,
    tabrak_lari BOOLEAN,
    nama_jalan TEXT,
    nama_jalan_frekuensi DOUBLE PRECISION,
    arah_jalan TEXT,
    beat SMALLINT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    lokasi_tersedia BOOLEAN,
    indikasi_laporan_ganda BOOLEAN,
    kecelakaan_jalan_30h INTEGER,
    cuaca_laporan_sesuai BOOLEAN,
    _source_file TEXT,
    CONSTRAINT pk_fact_kecelakaan PRIMARY KEY (crash_record_id),
    CONSTRAINT fk_fact_tanggal_key FOREIGN KEY (tanggal_key) REFERENCES dim_tanggal (tanggal_key),
    CONSTRAINT fk_fact_cuaca_key FOREIGN KEY (cuaca_key) REFERENCES dim_cuaca (cuaca_key),
    CONSTRAINT fk_fact_kondisi_key FOREIGN KEY (kondisi_key) REFERENCES dim_kondisi (kondisi_key),
    CONSTRAINT fk_fact_jenis_key FOREIGN KEY (jenis_key) REFERENCES dim_jenis_kecelakaan (jenis_key)
);

CREATE TABLE IF NOT EXISTS etl_load_log (
    id TEXT PRIMARY KEY, run_id TEXT, tabel TEXT, baris_dimuat BIGINT, baris_di_tabel BIGINT, status TEXT,
    mulai TIMESTAMP, selesai TIMESTAMP, durasi_detik DOUBLE PRECISION, pesan TEXT
);

CREATE INDEX IF NOT EXISTS idx_fact_tanggal_key ON fact_kecelakaan (tanggal_key);

CREATE INDEX IF NOT EXISTS idx_fact_cuaca_key ON fact_kecelakaan (cuaca_key);

CREATE INDEX IF NOT EXISTS idx_fact_kondisi_key ON fact_kecelakaan (kondisi_key);

CREATE INDEX IF NOT EXISTS idx_fact_jenis_key ON fact_kecelakaan (jenis_key);
