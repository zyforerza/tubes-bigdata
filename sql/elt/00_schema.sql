-- 00 SKEMA: lapisan raw -> staging -> mart, ditambah meta untuk log dan validasi
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS meta.load_log (
    id BIGSERIAL PRIMARY KEY, run_id TEXT, tabel TEXT, sumber TEXT, format TEXT, jumlah_baris BIGINT, jumlah_kolom INT,
    ukuran_mb DOUBLE PRECISION, struktur JSONB, mulai TIMESTAMP, selesai TIMESTAMP, durasi_detik DOUBLE PRECISION,
    status TEXT, pesan TEXT
);
CREATE TABLE IF NOT EXISTS meta.transform_log (
    id BIGSERIAL PRIMARY KEY, run_id TEXT, skrip TEXT, objek TEXT, jumlah_baris BIGINT, mulai TIMESTAMP,
    durasi_detik DOUBLE PRECISION, status TEXT, pesan TEXT
);
CREATE TABLE IF NOT EXISTS meta.validasi (
    id BIGSERIAL PRIMARY KEY, run_id TEXT, aturan TEXT, pemeriksaan TEXT, pelanggaran BIGINT, status TEXT,
    keterangan TEXT, waktu TIMESTAMP DEFAULT now()
);
