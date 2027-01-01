-- 04 MART: star schema yang sama dengan ETL (schema mart) + tabel agregat dan view untuk dashboard
DROP TABLE IF EXISTS mart.fact_kecelakaan, mart.dim_tanggal, mart.dim_cuaca, mart.dim_kondisi,
                     mart.dim_jenis_kecelakaan, mart.agg_bulanan, mart.agg_jalan, mart.agg_hari_jam CASCADE;

CREATE TABLE mart.dim_tanggal (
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
    CONSTRAINT mart_pk_dim_tanggal PRIMARY KEY (tanggal_key)
);

CREATE TABLE mart.dim_cuaca (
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
    CONSTRAINT mart_pk_dim_cuaca PRIMARY KEY (cuaca_key)
);

CREATE TABLE mart.dim_kondisi (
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
    CONSTRAINT mart_pk_dim_kondisi PRIMARY KEY (kondisi_key)
);

CREATE TABLE mart.dim_jenis_kecelakaan (
    jenis_key TEXT NOT NULL,
    jenis_tabrakan_pertama TEXT,
    tipe_kecelakaan TEXT,
    tipe_jalur TEXT,
    CONSTRAINT mart_pk_dim_jenis_kecelakaan PRIMARY KEY (jenis_key)
);

INSERT INTO mart.dim_tanggal
SELECT DISTINCT tanggal_key, date_trunc('day', waktu_kejadian_lokal)::timestamp, EXTRACT(YEAR FROM waktu_kejadian_lokal)::bigint,
       EXTRACT(QUARTER FROM waktu_kejadian_lokal)::bigint, EXTRACT(MONTH FROM waktu_kejadian_lokal)::bigint,
       (ARRAY['Jan','Feb','Mar','Apr','Mei','Jun','Jul','Agu','Sep','Okt','Nov','Des'])[EXTRACT(MONTH FROM waktu_kejadian_lokal)::int],
       hari, (ARRAY['Senin','Selasa','Rabu','Kamis','Jumat','Sabtu','Minggu'])[hari + 1], hari >= 5, periode_lengkap
FROM (SELECT to_char(waktu_kejadian_lokal, 'YYYYMMDD')::bigint AS tanggal_key, waktu_kejadian_lokal,
             (EXTRACT(ISODOW FROM waktu_kejadian_lokal) - 1)::bigint AS hari,
             EXTRACT(YEAR FROM waktu_kejadian_lokal) BETWEEN 2018 AND 2023 AS periode_lengkap,
             ROW_NUMBER() OVER (PARTITION BY to_char(waktu_kejadian_lokal, 'YYYYMMDD') ORDER BY waktu_kejadian_lokal) AS rn
      FROM staging.kecelakaan) t
WHERE rn = 1;

INSERT INTO mart.dim_cuaca
SELECT cuaca_key, waktu_utc, suhu_c, kelembapan_pct, suhu_terasa_c, presipitasi_mm, hujan_mm, salju_cm, kode_cuaca_wmo,
       kategori_cuaca_api, tutupan_awan_pct, tekanan_hpa, kecepatan_angin_kmh, embusan_angin_kmh, siang, ada_presipitasi,
       suhu_beku, angin_kencang, suhu_norm, kecepatan_angin_norm, suhu_outlier, angin_outlier,
       (kategori_cuaca_api = 'CERAH')::int::smallint, (kategori_cuaca_api = 'BERAWAN')::int::smallint,
       (kategori_cuaca_api = 'KABUT')::int::smallint, (kategori_cuaca_api = 'GERIMIS')::int::smallint,
       (kategori_cuaca_api = 'HUJAN')::int::smallint, (kategori_cuaca_api = 'SALJU')::int::smallint,
       (kategori_cuaca_api = 'BADAI_PETIR')::int::smallint
FROM staging.fitur_cuaca;

INSERT INTO mart.dim_kondisi
SELECT DISTINCT ON (kondisi_key) kondisi_key, cuaca_laporan, pencahayaan, permukaan_jalan, cacat_jalan, alat_pengendali,
       CASE WHEN cuaca_laporan IN ('RAIN', 'SNOW', 'FREEZING RAIN/DRIZZLE', 'SLEET/HAIL', 'FOG/SMOKE/HAZE', 'BLOWING SNOW',
                                   'SEVERE CROSS WIND GATE', 'BLOWING SAND, SOIL, DIRT') THEN true
            WHEN cuaca_laporan IN ('CLEAR', 'CLOUDY/OVERCAST') THEN false END,
       CASE WHEN pencahayaan IN ('DARKNESS', 'DARKNESS, LIGHTED ROAD', 'DAWN', 'DUSK') THEN true
            WHEN pencahayaan = 'DAYLIGHT' THEN false END,
       CASE WHEN permukaan_jalan IN ('WET', 'SNOW OR SLUSH', 'ICE', 'SAND, MUD, DIRT') THEN true
            WHEN permukaan_jalan = 'DRY' THEN false END,
       CASE WHEN cacat_jalan IN ('RUT, HOLES', 'WORN SURFACE', 'SHOULDER DEFECT', 'DEBRIS ON ROADWAY') THEN true
            WHEN cacat_jalan = 'NO DEFECTS' THEN false END
FROM (SELECT LEFT(md5(concat_ws('|', cuaca_laporan, pencahayaan, permukaan_jalan, cacat_jalan, alat_pengendali)), 12) AS kondisi_key,
             cuaca_laporan, pencahayaan, permukaan_jalan, cacat_jalan, alat_pengendali FROM staging.kecelakaan) k
ORDER BY kondisi_key;

INSERT INTO mart.dim_jenis_kecelakaan
SELECT DISTINCT ON (jenis_key) jenis_key, jenis_tabrakan_pertama, tipe_kecelakaan, tipe_jalur
FROM (SELECT LEFT(md5(concat_ws('|', jenis_tabrakan_pertama, tipe_kecelakaan, tipe_jalur)), 12) AS jenis_key,
             jenis_tabrakan_pertama, tipe_kecelakaan, tipe_jalur FROM staging.kecelakaan) j
ORDER BY jenis_key;

CREATE TABLE mart.fact_kecelakaan (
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
    _source_file TEXT
);

INSERT INTO mart.fact_kecelakaan (
    crash_record_id,
    tanggal_key,
    cuaca_key,
    kondisi_key,
    jenis_key,
    waktu_kejadian_utc,
    waktu_lapor_utc,
    waktu_kejadian_lokal,
    waktu_ambigu_dst,
    jam,
    periode_waktu,
    periode_dini_hari,
    periode_pagi,
    periode_siang,
    periode_sore,
    periode_malam,
    jam_sibuk,
    jeda_lapor_jam,
    jeda_lapor_jam_cap,
    jeda_lapor_outlier,
    jeda_lapor_norm,
    batas_kecepatan,
    batas_kecepatan_imputasi,
    jumlah_kendaraan,
    jumlah_kendaraan_outlier,
    cedera_total,
    cedera_fatal,
    cedera_berat,
    data_cedera_lengkap,
    tingkat_keparahan,
    tingkat_keparahan_kode,
    kecelakaan_berat,
    rasio_cedera_per_kendaraan,
    kategori_kerusakan,
    skala_kerusakan,
    penyebab_utama,
    tabrak_lari,
    nama_jalan,
    nama_jalan_frekuensi,
    arah_jalan,
    beat,
    latitude,
    longitude,
    lokasi_tersedia,
    indikasi_laporan_ganda,
    kecelakaan_jalan_30h,
    cuaca_laporan_sesuai,
    _source_file)
SELECT
    crash_record_id, tanggal_key, cuaca_key, kondisi_key, jenis_key, waktu_kejadian_utc, waktu_lapor_utc, waktu_kejadian_lokal,
    waktu_ambigu_dst, jam, periode_waktu,
    (periode_waktu = 'DINI_HARI')::int::smallint, (periode_waktu = 'PAGI')::int::smallint, (periode_waktu = 'SIANG')::int::smallint,
    (periode_waktu = 'SORE')::int::smallint, (periode_waktu = 'MALAM')::int::smallint,
    jam_sibuk, jeda_lapor_jam, jeda_lapor_jam_cap, jeda_lapor_outlier, jeda_lapor_norm, batas_kecepatan,
    batas_kecepatan_imputasi, jumlah_kendaraan, jumlah_kendaraan_outlier, cedera_total, cedera_fatal, cedera_berat,
    data_cedera_lengkap, tingkat_keparahan, tingkat_keparahan_kode, kecelakaan_berat, rasio_cedera_per_kendaraan,
    kategori_kerusakan, skala_kerusakan, penyebab_utama, tabrak_lari, nama_jalan, nama_jalan_frekuensi, arah_jalan, beat,
    latitude, longitude, lokasi_tersedia, indikasi_laporan_ganda, kecelakaan_jalan_30h, cuaca_laporan_sesuai, _source_file
FROM staging.fitur_kecelakaan;

-- PRIMARY KEY dan FOREIGN KEY ditambahkan setelah data masuk: indeks dibangun sekali secara terurut
ALTER TABLE mart.fact_kecelakaan
    ADD CONSTRAINT mart_pk_fact_kecelakaan PRIMARY KEY (crash_record_id),
    ADD CONSTRAINT mart_fk_fact_tanggal_key FOREIGN KEY (tanggal_key) REFERENCES mart.dim_tanggal (tanggal_key),
    ADD CONSTRAINT mart_fk_fact_cuaca_key FOREIGN KEY (cuaca_key) REFERENCES mart.dim_cuaca (cuaca_key),
    ADD CONSTRAINT mart_fk_fact_kondisi_key FOREIGN KEY (kondisi_key) REFERENCES mart.dim_kondisi (kondisi_key),
    ADD CONSTRAINT mart_fk_fact_jenis_key FOREIGN KEY (jenis_key) REFERENCES mart.dim_jenis_kecelakaan (jenis_key);

-- tabel agregat untuk dashboard (dihitung sekali di warehouse, dibaca cepat oleh Looker Studio)
CREATE TABLE mart.agg_bulanan AS
SELECT tahun, bulan, make_date(tahun::int, bulan::int, 1) AS bulan_mulai, jumlah_kecelakaan, kecelakaan_berat, persen_berat,
       korban_meninggal, korban_total,
       LAG(kecelakaan_berat) OVER (ORDER BY tahun, bulan) AS kecelakaan_berat_bulan_lalu,
       ROUND(100.0 * (kecelakaan_berat - LAG(kecelakaan_berat) OVER (ORDER BY tahun, bulan))
             / NULLIF(LAG(kecelakaan_berat) OVER (ORDER BY tahun, bulan), 0), 1) AS pertumbuhan_mom_persen,
       ROUND(AVG(kecelakaan_berat) OVER (ORDER BY tahun, bulan ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 1) AS rata_bergerak_3_bulan
FROM (SELECT d.tahun, d.bulan, COUNT(*) AS jumlah_kecelakaan, COUNT(*) FILTER (WHERE f.kecelakaan_berat) AS kecelakaan_berat,
             ROUND(100.0 * COUNT(*) FILTER (WHERE f.kecelakaan_berat) / NULLIF(COUNT(f.kecelakaan_berat), 0), 2) AS persen_berat,
             SUM(f.cedera_fatal) AS korban_meninggal, SUM(f.cedera_total) AS korban_total
      FROM mart.fact_kecelakaan f JOIN mart.dim_tanggal d ON d.tanggal_key = f.tanggal_key
      WHERE d.periode_lengkap GROUP BY d.tahun, d.bulan) b;

CREATE TABLE mart.agg_jalan AS
SELECT nama_jalan, jumlah_kecelakaan, kecelakaan_berat, persen_berat, rata_kecelakaan_30h,
       RANK() OVER (ORDER BY kecelakaan_berat DESC) AS peringkat_berat
FROM (SELECT f.nama_jalan, COUNT(*) AS jumlah_kecelakaan, COUNT(*) FILTER (WHERE f.kecelakaan_berat) AS kecelakaan_berat,
             ROUND(100.0 * COUNT(*) FILTER (WHERE f.kecelakaan_berat) / NULLIF(COUNT(f.kecelakaan_berat), 0), 2) AS persen_berat,
             ROUND(AVG(f.kecelakaan_jalan_30h), 1) AS rata_kecelakaan_30h
      FROM mart.fact_kecelakaan f JOIN mart.dim_tanggal d ON d.tanggal_key = f.tanggal_key
      WHERE d.periode_lengkap AND f.nama_jalan <> 'TIDAK DIKETAHUI' GROUP BY f.nama_jalan) j;

CREATE TABLE mart.agg_hari_jam AS
SELECT d.hari, d.nama_hari, f.jam, COUNT(*) AS jumlah_kecelakaan, COUNT(*) FILTER (WHERE f.kecelakaan_berat) AS kecelakaan_berat
FROM mart.fact_kecelakaan f JOIN mart.dim_tanggal d ON d.tanggal_key = f.tanggal_key
WHERE d.periode_lengkap GROUP BY d.hari, d.nama_hari, f.jam;

-- view datar untuk Looker Studio: satu baris per kecelakaan dengan atribut dimensi yang dipakai dashboard
CREATE OR REPLACE VIEW mart.v_dashboard AS
SELECT f.crash_record_id, d.tanggal, d.tahun, d.bulan, d.nama_bulan, d.hari, d.nama_hari, d.akhir_pekan, d.periode_lengkap,
       f.jam, f.periode_waktu, f.jam_sibuk, f.tingkat_keparahan, f.kecelakaan_berat, f.cedera_total, f.cedera_fatal,
       f.cedera_berat, f.jumlah_kendaraan, f.batas_kecepatan, f.jeda_lapor_jam_cap, f.nama_jalan, f.penyebab_utama,
       f.latitude, f.longitude, f.cuaca_laporan_sesuai, f.kecelakaan_jalan_30h,
       c.kategori_cuaca_api, c.suhu_c, c.presipitasi_mm, c.ada_presipitasi, c.suhu_beku, c.angin_kencang,
       (FLOOR(c.suhu_c / 5) * 5)::int AS suhu_bin_5c,
       k.cuaca_laporan, k.pencahayaan, k.permukaan_jalan, k.kondisi_gelap, k.jalan_licin,
       j.jenis_tabrakan_pertama, j.tipe_kecelakaan, j.tipe_jalur,
       -- kolom bantu numerik: rumus KPI di Looker Studio cukup SUM(...) / SUM(...)
       1 AS jumlah, CASE WHEN f.kecelakaan_berat THEN 1 ELSE 0 END AS berat,
       CASE WHEN f.kecelakaan_berat IS NOT NULL THEN 1 ELSE 0 END AS keparahan_diketahui,
       CASE WHEN f.cuaca_laporan_sesuai THEN 1 ELSE 0 END AS laporan_sesuai,
       CASE WHEN f.cuaca_laporan_sesuai IS NOT NULL THEN 1 ELSE 0 END AS laporan_dinilai,
       CASE WHEN f.latitude IS NOT NULL THEN f.latitude || ',' || f.longitude END AS lokasi
FROM mart.fact_kecelakaan f
JOIN mart.dim_tanggal d ON d.tanggal_key = f.tanggal_key
JOIN mart.dim_cuaca c ON c.cuaca_key = f.cuaca_key
JOIN mart.dim_kondisi k ON k.kondisi_key = f.kondisi_key
JOIN mart.dim_jenis_kecelakaan j ON j.jenis_key = f.jenis_key;
