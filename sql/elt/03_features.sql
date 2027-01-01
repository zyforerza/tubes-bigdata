-- 03 FEATURES: fitur baru, outlier, normalisasi, dan encoding dengan window function (VIEW)

CREATE OR REPLACE VIEW staging.fitur_cuaca AS
SELECT c.*,
    to_char(waktu_utc, 'YYYYMMDDHH24')::bigint AS cuaca_key,
    CASE WHEN kode_cuaca_wmo = 0 THEN 'CERAH' WHEN kode_cuaca_wmo <= 3 THEN 'BERAWAN'
         WHEN kode_cuaca_wmo IN (45, 48) THEN 'KABUT' WHEN kode_cuaca_wmo BETWEEN 51 AND 57 THEN 'GERIMIS'
         WHEN kode_cuaca_wmo BETWEEN 61 AND 67 OR kode_cuaca_wmo BETWEEN 80 AND 82 THEN 'HUJAN'
         WHEN kode_cuaca_wmo BETWEEN 71 AND 77 OR kode_cuaca_wmo IN (85, 86) THEN 'SALJU'
         WHEN kode_cuaca_wmo >= 95 THEN 'BADAI_PETIR' ELSE 'LAINNYA' END AS kategori_cuaca_api,
    presipitasi_mm >= 0.1      AS ada_presipitasi,
    suhu_c <= 0                AS suhu_beku,
    embusan_angin_kmh >= 50    AS angin_kencang,
    (suhu_c - MIN(suhu_c) OVER ()) / NULLIF(MAX(suhu_c) OVER () - MIN(suhu_c) OVER (), 0) AS suhu_norm,
    (kecepatan_angin_kmh - MIN(kecepatan_angin_kmh) OVER ())
        / NULLIF(MAX(kecepatan_angin_kmh) OVER () - MIN(kecepatan_angin_kmh) OVER (), 0)   AS kecepatan_angin_norm,
    COALESCE(ABS(suhu_c - AVG(suhu_c) OVER ()) / NULLIF(STDDEV_SAMP(suhu_c) OVER (), 0) > 3, false) AS suhu_outlier,
    COALESCE(ABS(embusan_angin_kmh - AVG(embusan_angin_kmh) OVER ())
             / NULLIF(STDDEV_SAMP(embusan_angin_kmh) OVER (), 0) > 3, false)                     AS angin_outlier
FROM staging.cuaca c;


CREATE OR REPLACE VIEW staging.fitur_kecelakaan AS
WITH batas AS (                                   -- outlier IQR pada ln(1 + jeda lapor) dengan PERCENTILE_CONT
    SELECT q1 - 1.5 * (q3 - q1) AS bawah, q3 + 1.5 * (q3 - q1) AS atas
    FROM (SELECT percentile_cont(0.25) WITHIN GROUP (ORDER BY ln(1 + jeda_lapor_jam)) AS q1,
                 percentile_cont(0.75) WITHIN GROUP (ORDER BY ln(1 + jeda_lapor_jam)) AS q3
          FROM staging.kecelakaan_cuaca WHERE jeda_lapor_jam IS NOT NULL) q
),
dasar AS (
    SELECT k.*,
        to_char(waktu_kejadian_lokal, 'YYYYMMDD')::bigint            AS tanggal_key,
        EXTRACT(HOUR FROM waktu_kejadian_lokal)::bigint               AS jam,
        (EXTRACT(ISODOW FROM waktu_kejadian_lokal) - 1)::bigint       AS hari,
        EXTRACT(YEAR FROM waktu_kejadian_lokal) BETWEEN 2018 AND 2023 AS periode_lengkap,
        -- outlier: capping IQR (CASE/LEAST/GREATEST) dan flag Z-score (AVG/STDDEV OVER ())
        jeda_lapor_jam IS NOT NULL AND (ln(1 + jeda_lapor_jam) < b.bawah OR ln(1 + jeda_lapor_jam) > b.atas) AS jeda_lapor_outlier,
        exp(LEAST(GREATEST(ln(1 + jeda_lapor_jam), GREATEST(b.bawah, 0)), b.atas)) - 1                       AS jeda_lapor_jam_cap,
        COALESCE(ABS(jumlah_kendaraan - AVG(jumlah_kendaraan) OVER ())
                 / NULLIF(STDDEV_SAMP(jumlah_kendaraan) OVER (), 0) > 3, false)                            AS jumlah_kendaraan_outlier,
        -- fitur agregasi historis: kecelakaan di jalan yang sama dalam 30 hari sebelumnya
        CASE WHEN nama_jalan = 'TIDAK DIKETAHUI' THEN 0
             ELSE COUNT(*) OVER (PARTITION BY nama_jalan ORDER BY waktu_kejadian_lokal
                                 RANGE BETWEEN INTERVAL '30 days' PRECEDING AND CURRENT ROW EXCLUDE GROUP) END AS kecelakaan_jalan_30h,
        -- frequency encoding untuk kolom berkardinalitas tinggi
        CASE WHEN nama_jalan = 'TIDAK DIKETAHUI' THEN 0
             ELSE ROUND((COUNT(*) OVER (PARTITION BY nama_jalan))::numeric / COUNT(*) OVER (), 6)::double precision END AS nama_jalan_frekuensi
    FROM staging.kecelakaan_cuaca k CROSS JOIN batas b
)
SELECT d.*,
    (ln(1 + jeda_lapor_jam_cap) - AVG(ln(1 + jeda_lapor_jam_cap)) OVER ())
        / NULLIF(STDDEV_SAMP(ln(1 + jeda_lapor_jam_cap)) OVER (), 0)                           AS jeda_lapor_norm,
    hari >= 5                                                     AS akhir_pekan,
    hari < 5 AND jam IN (7, 8, 9, 16, 17, 18)                     AS jam_sibuk,
    CASE WHEN jam <= 5 THEN 'DINI_HARI' WHEN jam <= 10 THEN 'PAGI' WHEN jam <= 14 THEN 'SIANG'
         WHEN jam <= 18 THEN 'SORE' ELSE 'MALAM' END              AS periode_waktu,
    CASE tingkat_keparahan WHEN 'TANPA CEDERA' THEN 0 WHEN 'CEDERA RINGAN' THEN 1 WHEN 'CEDERA BERAT' THEN 2
         WHEN 'FATAL' THEN 3 END::bigint                          AS tingkat_keparahan_kode,
    CASE WHEN tingkat_keparahan IN ('FATAL', 'CEDERA BERAT') THEN true
         WHEN tingkat_keparahan IN ('CEDERA RINGAN', 'TANPA CEDERA') THEN false END AS kecelakaan_berat,
    CASE kategori_kerusakan WHEN 'RENDAH' THEN 1 WHEN 'SEDANG' THEN 2 WHEN 'TINGGI' THEN 3 END::bigint AS skala_kerusakan,
    ROUND((cedera_total::numeric / NULLIF(jumlah_kendaraan, 0)), 3)::double precision AS rasio_cedera_per_kendaraan,
    CASE WHEN cuaca_laporan IN ('RAIN', 'SNOW', 'FREEZING RAIN/DRIZZLE', 'SLEET/HAIL', 'BLOWING SNOW') THEN true
         WHEN cuaca_laporan IN ('CLEAR', 'CLOUDY/OVERCAST') THEN false END = ada_presipitasi AS cuaca_laporan_sesuai,
    LEFT(md5(concat_ws('|', cuaca_laporan, pencahayaan, permukaan_jalan, cacat_jalan, alat_pengendali)), 12) AS kondisi_key,
    LEFT(md5(concat_ws('|', jenis_tabrakan_pertama, tipe_kecelakaan, tipe_jalur)), 12)                       AS jenis_key
FROM dasar d;
