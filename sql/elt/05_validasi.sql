-- 05 VALIDASI: enam aturan kualitas data yang sama dengan ETL, dijalankan sebagai query SQL terhadap mart
WITH f AS (SELECT * FROM mart.fact_kecelakaan),
raw_unik AS (SELECT DISTINCT ON (TRIM("CRASH_RECORD_ID")) UPPER(TRIM("MOST_SEVERE_INJURY")) AS keparahan,
                    NULLIF(TRIM("POSTED_SPEED_LIMIT"), '') AS kecepatan, NULLIF(TRIM("NUM_UNITS"), '') AS unit,
                    COALESCE(NULLIF(UPPER(TRIM("WEATHER_CONDITION")), ''), 'UNKNOWN') AS cuaca
             FROM raw.crashes ORDER BY TRIM("CRASH_RECORD_ID")),
tipe_harapan(tabel, kolom, tipe) AS (VALUES
        ('dim_tanggal', 'tanggal_key', 'integer'),
        ('dim_tanggal', 'tanggal', 'timestamp without time zone'),
        ('dim_tanggal', 'tahun', 'smallint'),
        ('dim_tanggal', 'kuartal', 'smallint'),
        ('dim_tanggal', 'bulan', 'smallint'),
        ('dim_tanggal', 'nama_bulan', 'text'),
        ('dim_tanggal', 'hari', 'smallint'),
        ('dim_tanggal', 'nama_hari', 'text'),
        ('dim_tanggal', 'akhir_pekan', 'boolean'),
        ('dim_tanggal', 'periode_lengkap', 'boolean'),
        ('dim_cuaca', 'cuaca_key', 'bigint'),
        ('dim_cuaca', 'waktu_utc', 'timestamp without time zone'),
        ('dim_cuaca', 'suhu_c', 'double precision'),
        ('dim_cuaca', 'kelembapan_pct', 'double precision'),
        ('dim_cuaca', 'suhu_terasa_c', 'double precision'),
        ('dim_cuaca', 'presipitasi_mm', 'double precision'),
        ('dim_cuaca', 'hujan_mm', 'double precision'),
        ('dim_cuaca', 'salju_cm', 'double precision'),
        ('dim_cuaca', 'kode_cuaca_wmo', 'smallint'),
        ('dim_cuaca', 'kategori_cuaca_api', 'text'),
        ('dim_cuaca', 'tutupan_awan_pct', 'double precision'),
        ('dim_cuaca', 'tekanan_hpa', 'double precision'),
        ('dim_cuaca', 'kecepatan_angin_kmh', 'double precision'),
        ('dim_cuaca', 'embusan_angin_kmh', 'double precision'),
        ('dim_cuaca', 'siang', 'boolean'),
        ('dim_cuaca', 'ada_presipitasi', 'boolean'),
        ('dim_cuaca', 'suhu_beku', 'boolean'),
        ('dim_cuaca', 'angin_kencang', 'boolean'),
        ('dim_cuaca', 'suhu_norm', 'double precision'),
        ('dim_cuaca', 'kecepatan_angin_norm', 'double precision'),
        ('dim_cuaca', 'suhu_outlier', 'boolean'),
        ('dim_cuaca', 'angin_outlier', 'boolean'),
        ('dim_cuaca', 'cuaca_cerah', 'smallint'),
        ('dim_cuaca', 'cuaca_berawan', 'smallint'),
        ('dim_cuaca', 'cuaca_kabut', 'smallint'),
        ('dim_cuaca', 'cuaca_gerimis', 'smallint'),
        ('dim_cuaca', 'cuaca_hujan', 'smallint'),
        ('dim_cuaca', 'cuaca_salju', 'smallint'),
        ('dim_cuaca', 'cuaca_badai_petir', 'smallint'),
        ('dim_kondisi', 'kondisi_key', 'text'),
        ('dim_kondisi', 'cuaca_laporan', 'text'),
        ('dim_kondisi', 'pencahayaan', 'text'),
        ('dim_kondisi', 'permukaan_jalan', 'text'),
        ('dim_kondisi', 'cacat_jalan', 'text'),
        ('dim_kondisi', 'alat_pengendali', 'text'),
        ('dim_kondisi', 'cuaca_buruk_laporan', 'boolean'),
        ('dim_kondisi', 'kondisi_gelap', 'boolean'),
        ('dim_kondisi', 'jalan_licin', 'boolean'),
        ('dim_kondisi', 'ada_cacat_jalan', 'boolean'),
        ('dim_jenis_kecelakaan', 'jenis_key', 'text'),
        ('dim_jenis_kecelakaan', 'jenis_tabrakan_pertama', 'text'),
        ('dim_jenis_kecelakaan', 'tipe_kecelakaan', 'text'),
        ('dim_jenis_kecelakaan', 'tipe_jalur', 'text'),
        ('fact_kecelakaan', 'crash_record_id', 'text'),
        ('fact_kecelakaan', 'tanggal_key', 'integer'),
        ('fact_kecelakaan', 'cuaca_key', 'bigint'),
        ('fact_kecelakaan', 'kondisi_key', 'text'),
        ('fact_kecelakaan', 'jenis_key', 'text'),
        ('fact_kecelakaan', 'waktu_kejadian_utc', 'timestamp without time zone'),
        ('fact_kecelakaan', 'waktu_lapor_utc', 'timestamp without time zone'),
        ('fact_kecelakaan', 'waktu_kejadian_lokal', 'timestamp without time zone'),
        ('fact_kecelakaan', 'waktu_ambigu_dst', 'boolean'),
        ('fact_kecelakaan', 'jam', 'smallint'),
        ('fact_kecelakaan', 'periode_waktu', 'text'),
        ('fact_kecelakaan', 'periode_dini_hari', 'smallint'),
        ('fact_kecelakaan', 'periode_pagi', 'smallint'),
        ('fact_kecelakaan', 'periode_siang', 'smallint'),
        ('fact_kecelakaan', 'periode_sore', 'smallint'),
        ('fact_kecelakaan', 'periode_malam', 'smallint'),
        ('fact_kecelakaan', 'jam_sibuk', 'boolean'),
        ('fact_kecelakaan', 'jeda_lapor_jam', 'double precision'),
        ('fact_kecelakaan', 'jeda_lapor_jam_cap', 'double precision'),
        ('fact_kecelakaan', 'jeda_lapor_outlier', 'boolean'),
        ('fact_kecelakaan', 'jeda_lapor_norm', 'double precision'),
        ('fact_kecelakaan', 'batas_kecepatan', 'double precision'),
        ('fact_kecelakaan', 'batas_kecepatan_imputasi', 'boolean'),
        ('fact_kecelakaan', 'jumlah_kendaraan', 'smallint'),
        ('fact_kecelakaan', 'jumlah_kendaraan_outlier', 'boolean'),
        ('fact_kecelakaan', 'cedera_total', 'smallint'),
        ('fact_kecelakaan', 'cedera_fatal', 'smallint'),
        ('fact_kecelakaan', 'cedera_berat', 'smallint'),
        ('fact_kecelakaan', 'data_cedera_lengkap', 'boolean'),
        ('fact_kecelakaan', 'tingkat_keparahan', 'text'),
        ('fact_kecelakaan', 'tingkat_keparahan_kode', 'smallint'),
        ('fact_kecelakaan', 'kecelakaan_berat', 'boolean'),
        ('fact_kecelakaan', 'rasio_cedera_per_kendaraan', 'double precision'),
        ('fact_kecelakaan', 'kategori_kerusakan', 'text'),
        ('fact_kecelakaan', 'skala_kerusakan', 'smallint'),
        ('fact_kecelakaan', 'penyebab_utama', 'text'),
        ('fact_kecelakaan', 'tabrak_lari', 'boolean'),
        ('fact_kecelakaan', 'nama_jalan', 'text'),
        ('fact_kecelakaan', 'nama_jalan_frekuensi', 'double precision'),
        ('fact_kecelakaan', 'arah_jalan', 'text'),
        ('fact_kecelakaan', 'beat', 'smallint'),
        ('fact_kecelakaan', 'latitude', 'double precision'),
        ('fact_kecelakaan', 'longitude', 'double precision'),
        ('fact_kecelakaan', 'lokasi_tersedia', 'boolean'),
        ('fact_kecelakaan', 'indikasi_laporan_ganda', 'boolean'),
        ('fact_kecelakaan', 'kecelakaan_jalan_30h', 'integer'),
        ('fact_kecelakaan', 'cuaca_laporan_sesuai', 'boolean'),
        ('fact_kecelakaan', '_source_file', 'text')
),
tipe_aktual AS (SELECT table_name AS tabel, column_name AS kolom, data_type AS tipe
                FROM information_schema.columns WHERE table_schema = 'mart'),
cuaca_raw AS (SELECT cuaca, 100.0 * COUNT(*) / SUM(COUNT(*)) OVER () AS persen FROM raw_unik GROUP BY cuaca),
cuaca_mart AS (SELECT k.cuaca_laporan AS cuaca, 100.0 * COUNT(*) / SUM(COUNT(*)) OVER () AS persen
               FROM f JOIN mart.dim_kondisi k ON k.kondisi_key = f.kondisi_key GROUP BY k.cuaca_laporan),
berat AS (SELECT 100.0 * COUNT(*) FILTER (WHERE keparahan IN ('FATAL', 'INCAPACITATING INJURY'))
                 / COUNT(*) FILTER (WHERE keparahan IN ('FATAL', 'INCAPACITATING INJURY', 'NONINCAPACITATING INJURY',
                                                        'REPORTED, NOT EVIDENT', 'NO INDICATION OF INJURY')) AS raw_persen,
                 (SELECT 100.0 * COUNT(*) FILTER (WHERE kecelakaan_berat) / COUNT(kecelakaan_berat) FROM f) AS mart_persen
          FROM raw_unik),
per_bulan AS (SELECT tanggal_key / 100 AS bulan, COUNT(*) AS n FROM f
              WHERE tanggal_key / 10000 BETWEEN 2018 AND 2023 GROUP BY 1),
musim AS (SELECT AVG(suhu_c) FILTER (WHERE EXTRACT(MONTH FROM waktu_utc) = 1) AS jan,
                 AVG(suhu_c) FILTER (WHERE EXTRACT(MONTH FROM waktu_utc) = 7) AS jul FROM mart.dim_cuaca)
SELECT 'uniqueness' AS aturan, 'fact_kecelakaan.crash_record_id unik' AS pemeriksaan,
       (SELECT COUNT(*) - COUNT(DISTINCT crash_record_id) FROM f) AS pelanggaran, '' AS keterangan
UNION ALL SELECT 'uniqueness', 'dim_tanggal.tanggal_key unik', (SELECT COUNT(*) - COUNT(DISTINCT tanggal_key) FROM mart.dim_tanggal), ''
UNION ALL SELECT 'uniqueness', 'dim_cuaca.cuaca_key unik', (SELECT COUNT(*) - COUNT(DISTINCT cuaca_key) FROM mart.dim_cuaca), ''
UNION ALL SELECT 'uniqueness', 'dim_kondisi.kondisi_key unik', (SELECT COUNT(*) - COUNT(DISTINCT kondisi_key) FROM mart.dim_kondisi), ''
UNION ALL SELECT 'uniqueness', 'dim_jenis_kecelakaan.jenis_key unik',
       (SELECT COUNT(*) - COUNT(DISTINCT jenis_key) FROM mart.dim_jenis_kecelakaan), ''
UNION ALL SELECT 'null', 'fact: ID, 4 kunci, waktu, batas kecepatan, keparahan, nama jalan tidak NULL',
       (SELECT COUNT(*) FROM f WHERE crash_record_id IS NULL OR tanggal_key IS NULL OR cuaca_key IS NULL OR kondisi_key IS NULL
               OR jenis_key IS NULL OR waktu_kejadian_utc IS NULL OR waktu_lapor_utc IS NULL OR batas_kecepatan IS NULL
               OR tingkat_keparahan IS NULL OR nama_jalan IS NULL), ''
UNION ALL SELECT 'null', 'dim_cuaca: 12 variabel cuaca tidak NULL',
       (SELECT COUNT(*) FROM mart.dim_cuaca WHERE suhu_c IS NULL OR kelembapan_pct IS NULL OR suhu_terasa_c IS NULL
               OR presipitasi_mm IS NULL OR hujan_mm IS NULL OR salju_cm IS NULL OR kode_cuaca_wmo IS NULL
               OR tutupan_awan_pct IS NULL OR tekanan_hpa IS NULL OR kecepatan_angin_kmh IS NULL
               OR embusan_angin_kmh IS NULL OR siang IS NULL), ''
UNION ALL SELECT 'range', 'koordinat di wilayah Chicago',
       (SELECT COUNT(*) FROM f WHERE latitude IS NOT NULL AND NOT (latitude BETWEEN 41.6 AND 42.1 AND longitude BETWEEN -88.0 AND -87.5)), ''
UNION ALL SELECT 'range', 'batas_kecepatan 5-70 mph', (SELECT COUNT(*) FROM f WHERE batas_kecepatan NOT BETWEEN 5 AND 70), ''
UNION ALL SELECT 'range', 'cedera dan jumlah kendaraan >= 0',
       (SELECT COUNT(*) FROM f WHERE cedera_total < 0 OR cedera_fatal < 0 OR cedera_berat < 0 OR jumlah_kendaraan < 0), ''
UNION ALL SELECT 'range', 'jeda_lapor_jam_cap >= 0', (SELECT COUNT(*) FROM f WHERE jeda_lapor_jam_cap < 0), ''
UNION ALL SELECT 'range', 'waktu kejadian dalam periode studi',
       (SELECT COUNT(*) FROM f WHERE waktu_kejadian_utc NOT BETWEEN '2013-03-01' AND '2024-01-05'), '2013-03-01 s.d. 2024-01-05'
UNION ALL SELECT 'range', 'suhu -40..45 C, kelembapan 0..100 %',
       (SELECT COUNT(*) FROM mart.dim_cuaca WHERE suhu_c NOT BETWEEN -40 AND 45 OR kelembapan_pct NOT BETWEEN 0 AND 100), ''
UNION ALL SELECT 'range', 'presipitasi, hujan, salju >= 0',
       (SELECT COUNT(*) FROM mart.dim_cuaca WHERE presipitasi_mm < 0 OR hujan_mm < 0 OR salju_cm < 0), ''
UNION ALL SELECT 'range', 'kolom min-max (_norm) di rentang 0..1',
       (SELECT COUNT(*) FROM mart.dim_cuaca WHERE suhu_norm NOT BETWEEN 0 AND 1 OR kecepatan_angin_norm NOT BETWEEN 0 AND 1), ''
UNION ALL SELECT 'datatype', 'tipe kolom mart sesuai data dictionary',
       (SELECT COUNT(*) FROM tipe_harapan h LEFT JOIN tipe_aktual a USING (tabel, kolom) WHERE a.tipe IS DISTINCT FROM h.tipe),
       (SELECT COALESCE(string_agg(h.tabel || '.' || h.kolom, ', '), '') FROM tipe_harapan h LEFT JOIN tipe_aktual a USING (tabel, kolom)
        WHERE a.tipe IS DISTINCT FROM h.tipe)
UNION ALL SELECT 'datatype', 'semua nama kolom mart snake_case',
       (SELECT COUNT(*) FROM tipe_aktual WHERE kolom !~ '^_?[a-z0-9_]+$'), ''
UNION ALL SELECT 'referential integrity', 'fact.tanggal_key -> dim_tanggal',
       (SELECT COUNT(*) FROM f LEFT JOIN mart.dim_tanggal d USING (tanggal_key) WHERE d.tanggal_key IS NULL), ''
UNION ALL SELECT 'referential integrity', 'fact.cuaca_key -> dim_cuaca',
       (SELECT COUNT(*) FROM f LEFT JOIN mart.dim_cuaca d USING (cuaca_key) WHERE d.cuaca_key IS NULL), ''
UNION ALL SELECT 'referential integrity', 'fact.kondisi_key -> dim_kondisi',
       (SELECT COUNT(*) FROM f LEFT JOIN mart.dim_kondisi d USING (kondisi_key) WHERE d.kondisi_key IS NULL), ''
UNION ALL SELECT 'referential integrity', 'fact.jenis_key -> dim_jenis_kecelakaan',
       (SELECT COUNT(*) FROM f LEFT JOIN mart.dim_jenis_kecelakaan d USING (jenis_key) WHERE d.jenis_key IS NULL), ''
UNION ALL SELECT 'distribusi', 'proporsi kecelakaan berat raw vs mart (batas 0,05 poin %)',
       (SELECT (ABS(raw_persen - mart_persen) > 0.05)::int FROM berat),
       (SELECT ROUND(raw_persen, 3) || '% -> ' || ROUND(mart_persen, 3) || '%' FROM berat)
UNION ALL SELECT 'distribusi', 'median batas kecepatan raw vs mart (harus sama)',
       (SELECT (percentile_cont(0.5) WITHIN GROUP (ORDER BY kecepatan::double precision) <>
                (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY batas_kecepatan) FROM f))::int
        FROM raw_unik WHERE kecepatan ~ '^\d+$'), ''
UNION ALL SELECT 'distribusi', 'rata-rata jumlah kendaraan raw vs mart (batas 0,01)',
       (SELECT (ABS(AVG(unit::double precision) - (SELECT AVG(jumlah_kendaraan) FROM f)) > 0.01)::int FROM raw_unik WHERE unit ~ '^\d+$'), ''
UNION ALL SELECT 'distribusi', 'selisih maks. proporsi kategori cuaca_laporan (batas 0,05 poin %)',
       (SELECT (COALESCE(MAX(ABS(r.persen - COALESCE(m.persen, 0))), 0) > 0.05)::int FROM cuaca_raw r LEFT JOIN cuaca_mart m USING (cuaca)), ''
UNION ALL SELECT 'distribusi', '24 jam dan 7 hari terwakili',
       (SELECT (24 - COUNT(DISTINCT jam)) FROM f) + (SELECT 7 - COUNT(DISTINCT hari) FROM mart.dim_tanggal), ''
UNION ALL SELECT 'distribusi', '72 bulan 2018-2023 masing-masing >= 1.000 kecelakaan (data penuh)',
       (SELECT CASE WHEN (SELECT COUNT(*) FROM f) < 200000 THEN 0 ELSE (72 - COUNT(*)) + COUNT(*) FILTER (WHERE n < 1000) END FROM per_bulan),
       (SELECT 'min ' || MIN(n) || '/bulan' FROM per_bulan)
UNION ALL SELECT 'distribusi', 'musiman suhu: rata-rata Juli > Januari + 15 C',
       (SELECT (jul - jan <= 15)::int FROM musim), (SELECT 'Jan ' || ROUND(jan::numeric, 1) || ' C, Jul ' || ROUND(jul::numeric, 1) || ' C' FROM musim);
