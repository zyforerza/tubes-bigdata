-- 01 STAGING CLEAN: deduplikasi, format tanggal, nilai tidak valid, missing value (setara bagian 4a ETL)
-- Staging berbentuk VIEW (pola dbt: staging = view, mart = tabel), sehingga tidak memakan ruang penyimpanan.

CREATE OR REPLACE VIEW staging.kecelakaan AS
WITH dasar AS (                                   -- trim + huruf besar + teks kosong -> NULL, parse tanggal
    SELECT
        NULLIF(TRIM("CRASH_RECORD_ID"), '')                       AS crash_record_id,
        NULLIF(UPPER(TRIM("CRASH_DATE")), '')                     AS crash_date,
        CASE WHEN TRIM("CRASH_DATE") ~ '^\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2} [AP]M$'
             THEN to_timestamp(TRIM("CRASH_DATE"), 'MM/DD/YYYY HH12:MI:SS AM')::timestamp END AS waktu_kejadian_lokal,
        CASE WHEN TRIM("DATE_POLICE_NOTIFIED") ~ '^\d{2}/\d{2}/\d{4} \d{2}:\d{2}:\d{2} [AP]M$'
             THEN to_timestamp(TRIM("DATE_POLICE_NOTIFIED"), 'MM/DD/YYYY HH12:MI:SS AM')::timestamp END AS waktu_lapor_lokal,
        NULLIF(UPPER(TRIM("POSTED_SPEED_LIMIT")), '')             AS posted_speed_limit,
        NULLIF(UPPER(TRIM("TRAFFIC_CONTROL_DEVICE")), '')         AS traffic_control_device,
        NULLIF(UPPER(TRIM("WEATHER_CONDITION")), '')              AS weather_condition,
        NULLIF(UPPER(TRIM("LIGHTING_CONDITION")), '')             AS lighting_condition,
        NULLIF(UPPER(TRIM("ROADWAY_SURFACE_COND")), '')           AS roadway_surface_cond,
        NULLIF(UPPER(TRIM("ROAD_DEFECT")), '')                    AS road_defect,
        NULLIF(UPPER(TRIM("FIRST_CRASH_TYPE")), '')               AS first_crash_type,
        NULLIF(UPPER(TRIM("TRAFFICWAY_TYPE")), '')                AS trafficway_type,
        NULLIF(UPPER(TRIM("CRASH_TYPE")), '')                     AS crash_type,
        NULLIF(UPPER(TRIM("DAMAGE")), '')                         AS damage,
        NULLIF(UPPER(TRIM("PRIM_CONTRIBUTORY_CAUSE")), '')        AS prim_contributory_cause,
        NULLIF(UPPER(TRIM("HIT_AND_RUN_I")), '')                  AS hit_and_run_i,
        NULLIF(UPPER(TRIM("STREET_NO")), '')                      AS street_no,
        NULLIF(UPPER(TRIM("STREET_NAME")), '')                    AS street_name,
        NULLIF(UPPER(TRIM("STREET_DIRECTION")), '')               AS street_direction,
        NULLIF(UPPER(TRIM("BEAT_OF_OCCURRENCE")), '')             AS beat_of_occurrence,
        NULLIF(UPPER(TRIM("NUM_UNITS")), '')                      AS num_units,
        NULLIF(UPPER(TRIM("MOST_SEVERE_INJURY")), '')             AS most_severe_injury,
        NULLIF(UPPER(TRIM("INJURIES_TOTAL")), '')                 AS injuries_total,
        NULLIF(UPPER(TRIM("INJURIES_FATAL")), '')                 AS injuries_fatal,
        NULLIF(UPPER(TRIM("INJURIES_INCAPACITATING")), '')        AS injuries_incapacitating,
        NULLIF(UPPER(TRIM("LATITUDE")), '')                       AS latitude_teks,
        NULLIF(UPPER(TRIM("LONGITUDE")), '')                      AS longitude_teks,
        _source_file, _loaded_at
    FROM raw.crashes
),
unik AS (                                         -- C1 duplikat PK: ROW_NUMBER, simpan laporan terbaru lalu batch terakhir
    SELECT *, ROW_NUMBER() OVER (PARTITION BY crash_record_id
                                 ORDER BY waktu_lapor_lokal DESC NULLS LAST, _source_file DESC) AS rn
    FROM dasar
    WHERE crash_record_id IS NOT NULL AND waktu_kejadian_lokal IS NOT NULL      -- C3 kolom kunci wajib ada
),
bersih AS (
    SELECT u.*,
        -- C3 zona baku UTC; jam ambigu saat DST berakhir (Minggu pertama November pukul 01.xx) ditandai
        (waktu_kejadian_lokal AT TIME ZONE 'America/Chicago') AT TIME ZONE 'UTC' AS waktu_kejadian_utc,
        (waktu_lapor_lokal AT TIME ZONE 'America/Chicago') AT TIME ZONE 'UTC'    AS waktu_lapor_utc,
        (EXTRACT(MONTH FROM waktu_kejadian_lokal) = 11 AND EXTRACT(DOW FROM waktu_kejadian_lokal) = 0
         AND EXTRACT(DAY FROM waktu_kejadian_lokal) <= 7 AND EXTRACT(HOUR FROM waktu_kejadian_lokal) = 1) AS waktu_ambigu_dst,
        -- C2 indikasi laporan ganda: ID berbeda, kejadian identik (ditandai, tidak dihapus)
        COUNT(*) OVER (PARTITION BY crash_date, street_no, street_name, latitude_teks, longitude_teks, num_units,
                       first_crash_type) > 1 AS indikasi_laporan_ganda,
        -- C4 nilai tidak valid -> NULL
        CASE WHEN posted_speed_limit ~ '^\d+$' AND posted_speed_limit::int BETWEEN 5 AND 70
             THEN posted_speed_limit::double precision END AS batas_kecepatan_valid,
        CASE WHEN latitude_teks ~ '^-?\d+(\.\d+)?$' AND longitude_teks ~ '^-?\d+(\.\d+)?$'
              AND latitude_teks::double precision BETWEEN 41.6 AND 42.1
              AND longitude_teks::double precision BETWEEN -88.0 AND -87.5
             THEN latitude_teks::double precision END AS latitude,
        CASE WHEN latitude_teks ~ '^-?\d+(\.\d+)?$' AND longitude_teks ~ '^-?\d+(\.\d+)?$'
              AND latitude_teks::double precision BETWEEN 41.6 AND 42.1
              AND longitude_teks::double precision BETWEEN -88.0 AND -87.5
             THEN longitude_teks::double precision END AS longitude,
        -- C5 missing value kategorikal -> 'UNKNOWN'
        COALESCE(trafficway_type, 'UNKNOWN') AS tipe_jalur
    FROM unik u
    WHERE rn = 1
),
median_jalur AS (                                  -- C5 imputasi median per tipe_jalur (subquery agregat)
    SELECT tipe_jalur, percentile_cont(0.5) WITHIN GROUP (ORDER BY batas_kecepatan_valid) AS median_kecepatan
    FROM bersih GROUP BY tipe_jalur
),
median_global AS (
    SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY batas_kecepatan_valid) AS median_kecepatan FROM bersih
)
SELECT
    b.crash_record_id, b.crash_date, b.waktu_kejadian_lokal, b.waktu_lapor_lokal, b.waktu_kejadian_utc, b.waktu_lapor_utc,
    b.waktu_ambigu_dst, b.indikasi_laporan_ganda,
    CASE WHEN EXTRACT(EPOCH FROM (b.waktu_lapor_utc - b.waktu_kejadian_utc)) >= 0
         THEN EXTRACT(EPOCH FROM (b.waktu_lapor_utc - b.waktu_kejadian_utc)) / 3600.0 END::double precision AS jeda_lapor_jam,
    COALESCE(b.batas_kecepatan_valid, m.median_kecepatan, g.median_kecepatan) AS batas_kecepatan,
    b.batas_kecepatan_valid IS NULL                          AS batas_kecepatan_imputasi,
    COALESCE(b.weather_condition, 'UNKNOWN')                 AS cuaca_laporan,
    COALESCE(b.lighting_condition, 'UNKNOWN')                AS pencahayaan,
    COALESCE(b.roadway_surface_cond, 'UNKNOWN')              AS permukaan_jalan,
    COALESCE(b.road_defect, 'UNKNOWN')                       AS cacat_jalan,
    COALESCE(b.traffic_control_device, 'UNKNOWN')            AS alat_pengendali,
    COALESCE(b.first_crash_type, 'UNKNOWN')                  AS jenis_tabrakan_pertama,
    COALESCE(b.crash_type, 'UNKNOWN')                        AS tipe_kecelakaan,
    b.tipe_jalur,
    COALESCE(b.prim_contributory_cause, 'UNKNOWN')           AS penyebab_utama,
    COALESCE(b.street_direction, 'UNKNOWN')                  AS arah_jalan,
    COALESCE(b.street_name, 'TIDAK DIKETAHUI')               AS nama_jalan,
    COALESCE(b.hit_and_run_i = 'Y', false)                   AS tabrak_lari,
    CASE WHEN b.injuries_total ~ '^\d+$' THEN b.injuries_total::bigint END                   AS cedera_total,
    CASE WHEN b.injuries_fatal ~ '^\d+$' THEN b.injuries_fatal::bigint END                   AS cedera_fatal,
    CASE WHEN b.injuries_incapacitating ~ '^\d+$' THEN b.injuries_incapacitating::bigint END AS cedera_berat,
    CASE WHEN b.num_units ~ '^\d+$' THEN b.num_units::bigint END                             AS jumlah_kendaraan,
    CASE WHEN b.beat_of_occurrence ~ '^\d+$' THEN b.beat_of_occurrence::bigint END           AS beat,
    COALESCE(b.injuries_total ~ '^\d+$', false)             AS data_cedera_lengkap,
    b.latitude, b.longitude, b.latitude IS NOT NULL          AS lokasi_tersedia,
    CASE b.most_severe_injury WHEN 'FATAL' THEN 'FATAL' WHEN 'INCAPACITATING INJURY' THEN 'CEDERA BERAT'
         WHEN 'NONINCAPACITATING INJURY' THEN 'CEDERA RINGAN' WHEN 'REPORTED, NOT EVIDENT' THEN 'CEDERA RINGAN'
         WHEN 'NO INDICATION OF INJURY' THEN 'TANPA CEDERA' ELSE 'TIDAK DIKETAHUI' END AS tingkat_keparahan,
    CASE b.damage WHEN '$500 OR LESS' THEN 'RENDAH' WHEN '$501 - $1,500' THEN 'SEDANG' WHEN 'OVER $1,500' THEN 'TINGGI'
         ELSE 'TIDAK DIKETAHUI' END AS kategori_kerusakan,
    b._source_file
FROM bersih b
LEFT JOIN median_jalur m ON m.tipe_jalur = b.tipe_jalur
CROSS JOIN median_global g;


CREATE OR REPLACE VIEW staging.cuaca AS
WITH jam AS (                                     -- buka array JSONB per variabel menjadi baris (ROWS FROM ... WITH ORDINALITY)
    SELECT w._source_file, h.*
    FROM raw.weather_json w,
    LATERAL ROWS FROM (
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'time'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'temperature_2m'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'relative_humidity_2m'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'apparent_temperature'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'precipitation'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'rain'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'snowfall'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'weather_code'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'cloud_cover'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'pressure_msl'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'wind_speed_10m'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'wind_gusts_10m'),
        jsonb_array_elements_text(w.payload -> 'hourly' -> 'is_day')
    ) WITH ORDINALITY AS h(waktu, temperature_2m, relative_humidity_2m, apparent_temperature, precipitation, rain, snowfall,
                           weather_code, cloud_cover, pressure_msl, wind_speed_10m, wind_gusts_10m, is_day, urutan)
),
unik AS (                                         -- C1 duplikat jam: simpan dari file terakhir
    SELECT *, ROW_NUMBER() OVER (PARTITION BY waktu ORDER BY _source_file DESC) AS rn FROM jam
),
bertipe AS (
    SELECT to_timestamp(waktu, 'YYYY-MM-DD"T"HH24:MI')::timestamp AS waktu_utc,
           temperature_2m::double precision AS suhu_c, relative_humidity_2m::double precision AS kelembapan_pct,
           apparent_temperature::double precision AS suhu_terasa_c, precipitation::double precision AS presipitasi_mm,
           rain::double precision AS hujan_mm, snowfall::double precision AS salju_cm, weather_code::double precision AS kode_wmo,
           cloud_cover::double precision AS tutupan_awan_pct, pressure_msl::double precision AS tekanan_hpa,
           wind_speed_10m::double precision AS kecepatan_angin_kmh, wind_gusts_10m::double precision AS embusan_angin_kmh,
           is_day::double precision AS is_day
    FROM unik WHERE rn = 1
)
SELECT waktu_utc,                                 -- C5 missing deret waktu: rata-rata jam sebelum dan sesudah
    COALESCE(suhu_c, (LAG(suhu_c) OVER w + LEAD(suhu_c) OVER w) / 2)                               AS suhu_c,
    COALESCE(kelembapan_pct, (LAG(kelembapan_pct) OVER w + LEAD(kelembapan_pct) OVER w) / 2)       AS kelembapan_pct,
    COALESCE(suhu_terasa_c, (LAG(suhu_terasa_c) OVER w + LEAD(suhu_terasa_c) OVER w) / 2)          AS suhu_terasa_c,
    COALESCE(presipitasi_mm, (LAG(presipitasi_mm) OVER w + LEAD(presipitasi_mm) OVER w) / 2)       AS presipitasi_mm,
    COALESCE(hujan_mm, (LAG(hujan_mm) OVER w + LEAD(hujan_mm) OVER w) / 2)                         AS hujan_mm,
    COALESCE(salju_cm, (LAG(salju_cm) OVER w + LEAD(salju_cm) OVER w) / 2)                         AS salju_cm,
    COALESCE(kode_wmo, LAG(kode_wmo) OVER w)::bigint                                               AS kode_cuaca_wmo,
    COALESCE(tutupan_awan_pct, (LAG(tutupan_awan_pct) OVER w + LEAD(tutupan_awan_pct) OVER w) / 2) AS tutupan_awan_pct,
    COALESCE(tekanan_hpa, (LAG(tekanan_hpa) OVER w + LEAD(tekanan_hpa) OVER w) / 2)                AS tekanan_hpa,
    COALESCE(kecepatan_angin_kmh, (LAG(kecepatan_angin_kmh) OVER w + LEAD(kecepatan_angin_kmh) OVER w) / 2) AS kecepatan_angin_kmh,
    COALESCE(embusan_angin_kmh, (LAG(embusan_angin_kmh) OVER w + LEAD(embusan_angin_kmh) OVER w) / 2) AS embusan_angin_kmh,
    COALESCE(is_day, LAG(is_day) OVER w) = 1                                                       AS siang
FROM bertipe
WINDOW w AS (ORDER BY waktu_utc);
