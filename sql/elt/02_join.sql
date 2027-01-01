-- 02 JOIN: kecelakaan (kiri) LEFT JOIN cuaca pada jam UTC, dikerjakan di dalam warehouse
CREATE OR REPLACE VIEW staging.kecelakaan_cuaca AS
SELECT k.*,
       to_char(c.waktu_utc, 'YYYYMMDDHH24')::bigint AS cuaca_key,
       c.presipitasi_mm >= 0.1                       AS ada_presipitasi
FROM staging.kecelakaan k
LEFT JOIN staging.cuaca c ON c.waktu_utc = date_trunc('hour', k.waktu_kejadian_utc);
