-- Query analitik data warehouse ETL (PostgreSQL)

-- Q1: Verifikasi jumlah baris setiap tabel
SELECT 'fact_kecelakaan' AS tabel, COUNT(*) AS jumlah_baris FROM fact_kecelakaan UNION ALL SELECT 'dim_tanggal', COUNT(*) FROM dim_tanggal UNION ALL SELECT 'dim_cuaca', COUNT(*) FROM dim_cuaca UNION ALL SELECT 'dim_kondisi', COUNT(*) FROM dim_kondisi UNION ALL SELECT 'dim_jenis_kecelakaan', COUNT(*) FROM dim_jenis_kecelakaan;

-- Q2: Orphan foreign key di tabel fakta (harus 0)
SELECT SUM(CASE WHEN w.tanggal_key IS NULL THEN 1 ELSE 0 END) AS orphan_tanggal, SUM(CASE WHEN c.cuaca_key IS NULL THEN 1 ELSE 0 END) AS orphan_cuaca, SUM(CASE WHEN k.kondisi_key IS NULL THEN 1 ELSE 0 END) AS orphan_kondisi, SUM(CASE WHEN j.jenis_key IS NULL THEN 1 ELSE 0 END) AS orphan_jenis FROM fact_kecelakaan f LEFT JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key LEFT JOIN dim_cuaca c ON f.cuaca_key = c.cuaca_key LEFT JOIN dim_kondisi k ON f.kondisi_key = k.kondisi_key LEFT JOIN dim_jenis_kecelakaan j ON f.jenis_key = j.jenis_key;

-- Q3: KPI per bulan (tahun-bulan)
SELECT w.tahun, w.bulan, COUNT(*) AS jumlah_kecelakaan, SUM(CASE WHEN f.kecelakaan_berat THEN 1 ELSE 0 END) AS kecelakaan_berat, ROUND(100.0 * SUM(CASE WHEN f.kecelakaan_berat THEN 1 ELSE 0 END) / NULLIF(COUNT(f.kecelakaan_berat), 0), 2) AS persen_berat, SUM(f.cedera_fatal)::bigint AS korban_meninggal FROM fact_kecelakaan f JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key WHERE w.periode_lengkap GROUP BY w.tahun, w.bulan ORDER BY w.tahun, w.bulan;

-- Q4: Top 10 jalan dengan kecelakaan berat terbanyak
SELECT f.nama_jalan, COUNT(*) AS jumlah_kecelakaan, SUM(CASE WHEN f.kecelakaan_berat THEN 1 ELSE 0 END) AS kecelakaan_berat, ROUND(100.0 * SUM(CASE WHEN f.kecelakaan_berat THEN 1 ELSE 0 END) / NULLIF(COUNT(f.kecelakaan_berat), 0), 2) AS persen_berat, ROUND(AVG(f.kecelakaan_jalan_30h), 1) AS rata_kecelakaan_30h_sebelumnya FROM fact_kecelakaan f JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key WHERE w.periode_lengkap AND f.nama_jalan <> 'TIDAK DIKETAHUI' GROUP BY f.nama_jalan ORDER BY kecelakaan_berat DESC LIMIT 10;

-- Q5: Pertumbuhan month-over-month kecelakaan berat (LAG)
SELECT tahun, bulan, kecelakaan_berat, LAG(kecelakaan_berat) OVER (ORDER BY tahun, bulan) AS bulan_lalu, ROUND(100.0 * (kecelakaan_berat - LAG(kecelakaan_berat) OVER (ORDER BY tahun, bulan)) / NULLIF(LAG(kecelakaan_berat) OVER (ORDER BY tahun, bulan), 0), 1) AS pertumbuhan_mom_persen FROM (SELECT w.tahun, w.bulan, SUM(CASE WHEN f.kecelakaan_berat THEN 1 ELSE 0 END) AS kecelakaan_berat FROM fact_kecelakaan f JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key WHERE w.periode_lengkap GROUP BY w.tahun, w.bulan) b ORDER BY tahun DESC, bulan DESC;

-- Q6: Tiga penyebab utama teratas per kategori cuaca terukur (RANK dalam grup)
SELECT * FROM ( SELECT c.kategori_cuaca_api, f.penyebab_utama, COUNT(*) AS jumlah, RANK() OVER (PARTITION BY c.kategori_cuaca_api ORDER BY COUNT(*) DESC) AS peringkat FROM fact_kecelakaan f JOIN dim_cuaca c ON f.cuaca_key = c.cuaca_key WHERE f.penyebab_utama NOT IN ('UNABLE TO DETERMINE', 'NOT APPLICABLE', 'UNKNOWN') GROUP BY c.kategori_cuaca_api, f.penyebab_utama) t WHERE peringkat <= 3 ORDER BY kategori_cuaca_api, peringkat;

-- Q7: Kecelakaan berat bulanan + rata-rata bergerak 3 bulan
SELECT tahun, bulan, kecelakaan_berat, ROUND(AVG(kecelakaan_berat) OVER (ORDER BY tahun, bulan ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 1) AS rata_bergerak_3_bulan, (SUM(kecelakaan_berat) OVER (PARTITION BY tahun ORDER BY bulan))::bigint AS total_berjalan_tahun_ini FROM (SELECT w.tahun, w.bulan, SUM(CASE WHEN f.kecelakaan_berat THEN 1 ELSE 0 END) AS kecelakaan_berat FROM fact_kecelakaan f JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key WHERE w.periode_lengkap GROUP BY w.tahun, w.bulan) b ORDER BY tahun DESC, bulan DESC;

-- Q8: Lintas dimensi: presipitasi terukur (dim_cuaca) x kondisi gelap (dim_kondisi)
SELECT c.ada_presipitasi, k.kondisi_gelap, COUNT(*) AS jumlah_kecelakaan, ROUND(100.0 * SUM(CASE WHEN f.kecelakaan_berat THEN 1 ELSE 0 END) / NULLIF(COUNT(f.kecelakaan_berat), 0), 2) AS persen_berat FROM fact_kecelakaan f JOIN dim_cuaca c ON f.cuaca_key = c.cuaca_key JOIN dim_kondisi k ON f.kondisi_key = k.kondisi_key JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key WHERE w.periode_lengkap AND k.kondisi_gelap IS NOT NULL GROUP BY c.ada_presipitasi, k.kondisi_gelap ORDER BY c.ada_presipitasi, k.kondisi_gelap;

-- Q9: Sepuluh slot hari x jam dengan kecelakaan berat terbanyak
SELECT w.nama_hari, f.jam, COUNT(*) AS jumlah_kecelakaan, SUM(CASE WHEN f.kecelakaan_berat THEN 1 ELSE 0 END) AS kecelakaan_berat FROM fact_kecelakaan f JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key WHERE w.periode_lengkap GROUP BY w.hari, w.nama_hari, f.jam ORDER BY kecelakaan_berat DESC LIMIT 10;

-- Q10: Kesesuaian catatan cuaca polisi dengan cuaca terukur
SELECT k.cuaca_laporan, COUNT(*) AS jumlah, SUM(CASE WHEN f.cuaca_laporan_sesuai THEN 1 ELSE 0 END) AS sesuai, ROUND(100.0 * SUM(CASE WHEN f.cuaca_laporan_sesuai THEN 1 ELSE 0 END) / COUNT(*), 1) AS persen_sesuai FROM fact_kecelakaan f JOIN dim_kondisi k ON f.kondisi_key = k.kondisi_key WHERE f.cuaca_laporan_sesuai IS NOT NULL GROUP BY k.cuaca_laporan ORDER BY jumlah DESC;
