"""ETL - Load ke PostgreSQL: DDL star schema, COPY per chunk, upsert idempoten, log load.

Dibuat otomatis dari notebooks/01_ETL_Pipeline.ipynb (blok kode yang sama).
"""
import io
import logging
import time
from datetime import datetime

import pandas as pd
from sqlalchemy import create_engine, inspect, text

from config import SQL_DIR, tulis_log
from etl.transform import KATEGORI_CUACA, SKEMA

log = logging.getLogger("tubes")


TIPE_SQL = {"int64": "BIGINT", "Int64": "BIGINT", "int32": "INTEGER", "Int32": "INTEGER", "int16": "SMALLINT", "Int16": "SMALLINT",
            "float64": "DOUBLE PRECISION", "str": "TEXT",
            "datetime64[ns]": "TIMESTAMP", "bool": "BOOLEAN", "boolean": "BOOLEAN"}
PK = {"dim_tanggal": "tanggal_key", "dim_cuaca": "cuaca_key", "dim_kondisi": "kondisi_key",
      "dim_jenis_kecelakaan": "jenis_key", "fact_kecelakaan": "crash_record_id"}
FK = {"tanggal_key": "dim_tanggal", "cuaca_key": "dim_cuaca", "kondisi_key": "dim_kondisi", "jenis_key": "dim_jenis_kecelakaan"}
URUTAN_LOAD = ["dim_tanggal", "dim_cuaca", "dim_kondisi", "dim_jenis_kecelakaan", "fact_kecelakaan"]


def ddl_tabel(nama):
    baris = []
    for k, t in SKEMA[nama].items():
        wajib = " NOT NULL" if k == PK[nama] or (nama == "fact_kecelakaan" and k in FK) else ""
        baris.append(f"    {k} {TIPE_SQL[t]}{wajib}")
    baris.append(f"    CONSTRAINT pk_{nama} PRIMARY KEY ({PK[nama]})")
    if nama == "fact_kecelakaan":
        baris += [f"    CONSTRAINT fk_fact_{k} FOREIGN KEY ({k}) REFERENCES {d} ({PK[d]})" for k, d in FK.items()]
    return f"CREATE TABLE IF NOT EXISTS {nama} (\n" + ",\n".join(baris) + "\n);"


DDL_LOG = '''CREATE TABLE IF NOT EXISTS etl_load_log (
    id TEXT PRIMARY KEY, run_id TEXT, tabel TEXT, baris_dimuat BIGINT, baris_di_tabel BIGINT, status TEXT,
    mulai TIMESTAMP, selesai TIMESTAMP, durasi_detik DOUBLE PRECISION, pesan TEXT
);'''


def ddl_lengkap():
    bagian = ["-- DDL data warehouse ETL (PostgreSQL), dibuat dari kamus SKEMA di etl/transform.py"]
    bagian += [ddl_tabel(n) for n in URUTAN_LOAD] + [DDL_LOG]
    bagian += [f"CREATE INDEX IF NOT EXISTS idx_fact_{k} ON fact_kecelakaan ({k});" for k in FK]
    return "\n\n".join(bagian) + "\n"


def buat_engine(url):
    return create_engine(url, pool_pre_ping=True)


def siapkan_dw(engine, bersih=False):
    with engine.begin() as con:
        if bersih:
            con.execute(text("DROP TABLE IF EXISTS fact_kecelakaan, dim_tanggal, dim_cuaca, dim_kondisi, "
                             "dim_jenis_kecelakaan, etl_load_log CASCADE"))
        con.execute(text(ddl_lengkap()))
    (SQL_DIR / "ddl_etl.sql").write_text(ddl_lengkap(), encoding="utf-8")


def ukuran_tabel(engine, tabel, schema="public"):
    with engine.connect() as con:
        return {t: round(con.execute(text("SELECT pg_total_relation_size(:t)"), {"t": f"{schema}.{t}"}).scalar() / 1e6, 2)
                for t in tabel}


DESKRIPSI = {
    "tanggal_key": ("kunci tanggal lokal Chicago (YYYYMMDD)", "turunan CRASH_DATE"),
    "tanggal": ("tanggal kejadian (lokal Chicago)", "turunan CRASH_DATE"), "tahun": ("tahun", "turunan CRASH_DATE"),
    "kuartal": ("kuartal 1-4", "turunan CRASH_DATE"), "bulan": ("bulan 1-12", "turunan CRASH_DATE"),
    "nama_bulan": ("nama bulan", "turunan CRASH_DATE"), "hari": ("hari, 0 = Senin ... 6 = Minggu", "turunan CRASH_DATE"),
    "nama_hari": ("nama hari", "turunan CRASH_DATE"), "akhir_pekan": ("Sabtu/Minggu", "fitur baru"),
    "periode_lengkap": ("tahun 2018-2023 (semua distrik sudah melapor)", "aturan bisnis"),
    "cuaca_key": ("kunci jam cuaca UTC (YYYYMMDDHH)", "turunan time (API)"), "waktu_utc": ("jam pengukuran cuaca, UTC", "API: time"),
    "suhu_c": ("suhu udara 2 m (°C)", "API: temperature_2m"), "kelembapan_pct": ("kelembapan relatif (%)", "API: relative_humidity_2m"),
    "suhu_terasa_c": ("suhu terasa (°C)", "API: apparent_temperature"), "presipitasi_mm": ("presipitasi total (mm)", "API: precipitation"),
    "hujan_mm": ("hujan (mm)", "API: rain"), "salju_cm": ("salju (cm)", "API: snowfall"),
    "kode_cuaca_wmo": ("kode cuaca WMO", "API: weather_code"), "kategori_cuaca_api": ("kategori dari kode WMO", "turunan weather_code"),
    "tutupan_awan_pct": ("tutupan awan (%)", "API: cloud_cover"), "tekanan_hpa": ("tekanan permukaan laut (hPa)", "API: pressure_msl"),
    "kecepatan_angin_kmh": ("kecepatan angin 10 m (km/jam)", "API: wind_speed_10m"),
    "embusan_angin_kmh": ("embusan angin 10 m (km/jam)", "API: wind_gusts_10m"), "siang": ("jam siang hari", "API: is_day"),
    "ada_presipitasi": ("presipitasi >= 0,1 mm", "fitur baru"), "suhu_beku": ("suhu <= 0 °C", "fitur baru"),
    "angin_kencang": ("embusan >= 50 km/jam", "fitur baru"), "suhu_norm": ("min-max suhu_c", "normalisasi"),
    "kecepatan_angin_norm": ("min-max kecepatan_angin_kmh", "normalisasi"), "suhu_outlier": ("|z| suhu > 3", "outlier Z-score"),
    "angin_outlier": ("|z| embusan angin > 3", "outlier Z-score"),
    "kondisi_key": ("hash MD5 kombinasi 5 kolom kondisi", "label encoding"), "cuaca_laporan": ("cuaca menurut polisi", "CSV: WEATHER_CONDITION"),
    "pencahayaan": ("kondisi cahaya", "CSV: LIGHTING_CONDITION"), "permukaan_jalan": ("kondisi permukaan jalan", "CSV: ROADWAY_SURFACE_COND"),
    "cacat_jalan": ("cacat jalan", "CSV: ROAD_DEFECT"), "alat_pengendali": ("alat pengendali lalu lintas", "CSV: TRAFFIC_CONTROL_DEVICE"),
    "cuaca_buruk_laporan": ("polisi mencatat cuaca buruk", "fitur baru"), "kondisi_gelap": ("gelap/fajar/senja", "fitur baru"),
    "jalan_licin": ("jalan basah/salju/es/pasir", "fitur baru"), "ada_cacat_jalan": ("ada cacat jalan", "fitur baru"),
    "jenis_key": ("hash MD5 kombinasi jenis kecelakaan", "label encoding"),
    "jenis_tabrakan_pertama": ("jenis tabrakan pertama", "CSV: FIRST_CRASH_TYPE"), "tipe_kecelakaan": ("tipe kecelakaan", "CSV: CRASH_TYPE"),
    "tipe_jalur": ("tipe jalur", "CSV: TRAFFICWAY_TYPE"), "crash_record_id": ("ID unik kecelakaan (hash)", "CSV: CRASH_RECORD_ID"),
    "waktu_kejadian_utc": ("waktu kejadian, UTC (zona baku)", "CSV: CRASH_DATE"), "waktu_lapor_utc": ("waktu lapor polisi, UTC", "CSV: DATE_POLICE_NOTIFIED"),
    "waktu_kejadian_lokal": ("waktu kejadian lokal Chicago (untuk jam lokal)", "CSV: CRASH_DATE"),
    "waktu_ambigu_dst": ("jam ambigu saat DST berakhir", "cleaning C3"), "jam": ("jam lokal 0-23", "turunan CRASH_DATE"),
    "periode_waktu": ("periode hari", "fitur baru"), "periode_dini_hari": ("one-hot periode_waktu", "encoding"),
    "periode_pagi": ("one-hot periode_waktu", "encoding"), "periode_siang": ("one-hot periode_waktu", "encoding"),
    "periode_sore": ("one-hot periode_waktu", "encoding"), "periode_malam": ("one-hot periode_waktu", "encoding"),
    "jam_sibuk": ("hari kerja 07-09 dan 16-18", "fitur baru"), "jeda_lapor_jam": ("waktu lapor - waktu kejadian (jam)", "fitur baru"),
    "jeda_lapor_jam_cap": ("jeda lapor setelah capping IQR", "outlier IQR"), "jeda_lapor_outlier": ("jeda lapor di luar pagar IQR", "outlier IQR"),
    "jeda_lapor_norm": ("z-score log(1 + jeda_lapor_jam_cap)", "normalisasi"), "batas_kecepatan": ("batas kecepatan (mph)", "CSV: POSTED_SPEED_LIMIT"),
    "batas_kecepatan_imputasi": ("batas kecepatan hasil imputasi median", "cleaning C5"), "jumlah_kendaraan": ("jumlah kendaraan", "CSV: NUM_UNITS"),
    "jumlah_kendaraan_outlier": ("|z| jumlah kendaraan > 3", "outlier Z-score"), "cedera_total": ("total korban luka/meninggal", "CSV: INJURIES_TOTAL"),
    "cedera_fatal": ("korban meninggal", "CSV: INJURIES_FATAL"), "cedera_berat": ("korban luka berat", "CSV: INJURIES_INCAPACITATING"),
    "data_cedera_lengkap": ("data cedera terisi", "cleaning C5"), "tingkat_keparahan": ("keparahan 4 kelas", "CSV: MOST_SEVERE_INJURY"),
    "tingkat_keparahan_kode": ("ordinal 0-3", "encoding"), "kecelakaan_berat": ("FATAL atau CEDERA BERAT", "fitur baru"),
    "rasio_cedera_per_kendaraan": ("cedera_total / jumlah_kendaraan", "fitur baru"), "kategori_kerusakan": ("kerusakan 3 kelas", "CSV: DAMAGE"),
    "skala_kerusakan": ("ordinal 1-3", "encoding"), "penyebab_utama": ("penyebab utama", "CSV: PRIM_CONTRIBUTORY_CAUSE"),
    "tabrak_lari": ("tabrak lari", "CSV: HIT_AND_RUN_I"), "nama_jalan": ("nama jalan", "CSV: STREET_NAME"),
    "nama_jalan_frekuensi": ("porsi kecelakaan di jalan ini", "frequency encoding"), "arah_jalan": ("arah jalan", "CSV: STREET_DIRECTION"),
    "beat": ("beat polisi", "CSV: BEAT_OF_OCCURRENCE"), "latitude": ("lintang", "CSV: LATITUDE"), "longitude": ("bujur", "CSV: LONGITUDE"),
    "lokasi_tersedia": ("koordinat valid", "cleaning C5"), "indikasi_laporan_ganda": ("kejadian identik beda ID", "cleaning C2"),
    "kecelakaan_jalan_30h": ("kecelakaan di jalan sama 30 hari sebelumnya", "fitur baru"),
    "cuaca_laporan_sesuai": ("laporan polisi sesuai presipitasi terukur", "fitur baru (lintas sumber)"),
    "_source_file": ("file ekspor asal", "audit"),
    **{f"cuaca_{k.lower()}": ("one-hot kategori_cuaca_api", "encoding") for k in KATEGORI_CUACA},
}


def data_dictionary(tabel):
    baris = []
    for nama, skema in SKEMA.items():
        for k, t in skema.items():
            desk, sumber = DESKRIPSI.get(k, ("", ""))
            baris.append({"tabel": nama, "kolom": k, "tipe": TIPE_SQL[t], "kunci": "PK" if k == PK[nama] else ("FK" if nama.startswith("fact") and k in FK else ""),
                          "deskripsi": desk, "contoh_nilai": str(tabel[nama][k].dropna().iloc[0])[:40] if tabel[nama][k].notna().any() else "NULL",
                          "sumber": sumber})
    return pd.DataFrame(baris)


def copy_df(cursor, df, tabel, chunk=100_000):
    kolom = ", ".join(df.columns)
    for i in range(0, len(df), chunk):
        buf = io.StringIO()
        df.iloc[i:i + chunk].to_csv(buf, index=False, header=False, na_rep="\\N", date_format="%Y-%m-%d %H:%M:%S")
        buf.seek(0)
        cursor.copy_expert(f"COPY {tabel} ({kolom}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)


def load_dw(engine, tabel, run_id):
    catatan = []
    for nama in URUTAN_LOAD:
        df = tabel[nama]
        mulai, t0, status, pesan = datetime.now(), time.perf_counter(), "SUCCESS", ""
        try:
            with engine.begin() as con:
                cur = con.connection.cursor()
                cur.execute(f"CREATE TEMP TABLE stg_{nama} (LIKE {nama} INCLUDING DEFAULTS) ON COMMIT DROP")
                copy_df(cur, df, f"stg_{nama}")
                kolom = ", ".join(df.columns)
                update = ", ".join(f"{k} = EXCLUDED.{k}" for k in df.columns if k != PK[nama])
                cur.execute(f"INSERT INTO {nama} ({kolom}) SELECT {kolom} FROM stg_{nama} "
                            f"ON CONFLICT ({PK[nama]}) DO UPDATE SET {update} "
                            f"WHERE ({nama}.*) IS DISTINCT FROM (EXCLUDED.*)")       # baris yang sama tidak ditulis ulang
        except Exception as e:
            status, pesan = "FAILED", f"{type(e).__name__}: {e}"[:500]
        durasi = time.perf_counter() - t0
        with engine.begin() as con:
            n_tabel = con.execute(text(f"SELECT COUNT(*) FROM {nama}")).scalar()
            baris = {"id": f"{run_id}_{nama}", "run_id": run_id, "tabel": nama, "baris_dimuat": len(df), "baris_di_tabel": n_tabel,
                     "status": status, "mulai": mulai, "selesai": datetime.now(), "durasi_detik": round(durasi, 2), "pesan": pesan}
            con.execute(text("INSERT INTO etl_load_log VALUES (:id, :run_id, :tabel, :baris_dimuat, :baris_di_tabel, :status, "
                             ":mulai, :selesai, :durasi_detik, :pesan) ON CONFLICT (id) DO NOTHING"), baris)
        tulis_log("ETL", "load", nama, "PostgreSQL", len(df), df.shape[1], df.memory_usage(deep=True).sum() / 1e6, durasi,
                  status=status, message=f"{n_tabel:,} baris di tabel {pesan}".strip())
        catatan.append(baris)
        (log.info if status == "SUCCESS" else log.error)("[LOAD] %-22s %s | %s dimuat | %s di tabel | %.2f dtk",
                                                         nama, status, f"{len(df):,}", f"{n_tabel:,}", durasi)
        if status != "SUCCESS":
            raise RuntimeError(f"load {nama} gagal: {pesan}")
    return pd.DataFrame(catatan)


BERAT = "SUM(CASE WHEN f.kecelakaan_berat THEN 1 ELSE 0 END)"
PCT = f"ROUND(100.0 * {BERAT} / NULLIF(COUNT(f.kecelakaan_berat), 0), 2)"
QUERY = {
    "Q1": ("Verifikasi jumlah baris setiap tabel", '''
        SELECT 'fact_kecelakaan' AS tabel, COUNT(*) AS jumlah_baris FROM fact_kecelakaan
        UNION ALL SELECT 'dim_tanggal', COUNT(*) FROM dim_tanggal
        UNION ALL SELECT 'dim_cuaca', COUNT(*) FROM dim_cuaca
        UNION ALL SELECT 'dim_kondisi', COUNT(*) FROM dim_kondisi
        UNION ALL SELECT 'dim_jenis_kecelakaan', COUNT(*) FROM dim_jenis_kecelakaan'''),
    "Q2": ("Orphan foreign key di tabel fakta (harus 0)", '''
        SELECT SUM(CASE WHEN w.tanggal_key IS NULL THEN 1 ELSE 0 END) AS orphan_tanggal,
               SUM(CASE WHEN c.cuaca_key IS NULL THEN 1 ELSE 0 END) AS orphan_cuaca,
               SUM(CASE WHEN k.kondisi_key IS NULL THEN 1 ELSE 0 END) AS orphan_kondisi,
               SUM(CASE WHEN j.jenis_key IS NULL THEN 1 ELSE 0 END) AS orphan_jenis
        FROM fact_kecelakaan f
        LEFT JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key
        LEFT JOIN dim_cuaca c ON f.cuaca_key = c.cuaca_key
        LEFT JOIN dim_kondisi k ON f.kondisi_key = k.kondisi_key
        LEFT JOIN dim_jenis_kecelakaan j ON f.jenis_key = j.jenis_key'''),
    "Q3": ("KPI per bulan (tahun-bulan)", f'''
        SELECT w.tahun, w.bulan, COUNT(*) AS jumlah_kecelakaan, {BERAT} AS kecelakaan_berat, {PCT} AS persen_berat,
               SUM(f.cedera_fatal)::bigint AS korban_meninggal
        FROM fact_kecelakaan f JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key
        WHERE w.periode_lengkap GROUP BY w.tahun, w.bulan ORDER BY w.tahun, w.bulan'''),
    "Q4": ("Top 10 jalan dengan kecelakaan berat terbanyak", f'''
        SELECT f.nama_jalan, COUNT(*) AS jumlah_kecelakaan, {BERAT} AS kecelakaan_berat, {PCT} AS persen_berat,
               ROUND(AVG(f.kecelakaan_jalan_30h), 1) AS rata_kecelakaan_30h_sebelumnya
        FROM fact_kecelakaan f JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key
        WHERE w.periode_lengkap AND f.nama_jalan <> 'TIDAK DIKETAHUI'
        GROUP BY f.nama_jalan ORDER BY kecelakaan_berat DESC LIMIT 10'''),
    "Q5": ("Pertumbuhan month-over-month kecelakaan berat (LAG)", f'''
        SELECT tahun, bulan, kecelakaan_berat, LAG(kecelakaan_berat) OVER (ORDER BY tahun, bulan) AS bulan_lalu,
               ROUND(100.0 * (kecelakaan_berat - LAG(kecelakaan_berat) OVER (ORDER BY tahun, bulan))
                     / NULLIF(LAG(kecelakaan_berat) OVER (ORDER BY tahun, bulan), 0), 1) AS pertumbuhan_mom_persen
        FROM (SELECT w.tahun, w.bulan, {BERAT} AS kecelakaan_berat
              FROM fact_kecelakaan f JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key
              WHERE w.periode_lengkap GROUP BY w.tahun, w.bulan) b
        ORDER BY tahun DESC, bulan DESC'''),
    "Q6": ("Tiga penyebab utama teratas per kategori cuaca terukur (RANK dalam grup)", '''
        SELECT * FROM (
            SELECT c.kategori_cuaca_api, f.penyebab_utama, COUNT(*) AS jumlah,
                   RANK() OVER (PARTITION BY c.kategori_cuaca_api ORDER BY COUNT(*) DESC) AS peringkat
            FROM fact_kecelakaan f JOIN dim_cuaca c ON f.cuaca_key = c.cuaca_key
            WHERE f.penyebab_utama NOT IN ('UNABLE TO DETERMINE', 'NOT APPLICABLE', 'UNKNOWN')
            GROUP BY c.kategori_cuaca_api, f.penyebab_utama) t
        WHERE peringkat <= 3 ORDER BY kategori_cuaca_api, peringkat'''),
    "Q7": ("Kecelakaan berat bulanan + rata-rata bergerak 3 bulan", f'''
        SELECT tahun, bulan, kecelakaan_berat,
               ROUND(AVG(kecelakaan_berat) OVER (ORDER BY tahun, bulan ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 1) AS rata_bergerak_3_bulan,
               (SUM(kecelakaan_berat) OVER (PARTITION BY tahun ORDER BY bulan))::bigint AS total_berjalan_tahun_ini
        FROM (SELECT w.tahun, w.bulan, {BERAT} AS kecelakaan_berat
              FROM fact_kecelakaan f JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key
              WHERE w.periode_lengkap GROUP BY w.tahun, w.bulan) b
        ORDER BY tahun DESC, bulan DESC'''),
    "Q8": ("Lintas dimensi: presipitasi terukur (dim_cuaca) x kondisi gelap (dim_kondisi)", f'''
        SELECT c.ada_presipitasi, k.kondisi_gelap, COUNT(*) AS jumlah_kecelakaan, {PCT} AS persen_berat
        FROM fact_kecelakaan f JOIN dim_cuaca c ON f.cuaca_key = c.cuaca_key
        JOIN dim_kondisi k ON f.kondisi_key = k.kondisi_key JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key
        WHERE w.periode_lengkap AND k.kondisi_gelap IS NOT NULL
        GROUP BY c.ada_presipitasi, k.kondisi_gelap ORDER BY c.ada_presipitasi, k.kondisi_gelap'''),
    "Q9": ("Sepuluh slot hari x jam dengan kecelakaan berat terbanyak", f'''
        SELECT w.nama_hari, f.jam, COUNT(*) AS jumlah_kecelakaan, {BERAT} AS kecelakaan_berat
        FROM fact_kecelakaan f JOIN dim_tanggal w ON f.tanggal_key = w.tanggal_key
        WHERE w.periode_lengkap GROUP BY w.hari, w.nama_hari, f.jam ORDER BY kecelakaan_berat DESC LIMIT 10'''),
    "Q10": ("Kesesuaian catatan cuaca polisi dengan cuaca terukur", '''
        SELECT k.cuaca_laporan, COUNT(*) AS jumlah, SUM(CASE WHEN f.cuaca_laporan_sesuai THEN 1 ELSE 0 END) AS sesuai,
               ROUND(100.0 * SUM(CASE WHEN f.cuaca_laporan_sesuai THEN 1 ELSE 0 END) / COUNT(*), 1) AS persen_sesuai
        FROM fact_kecelakaan f JOIN dim_kondisi k ON f.kondisi_key = k.kondisi_key
        WHERE f.cuaca_laporan_sesuai IS NOT NULL GROUP BY k.cuaca_laporan ORDER BY jumlah DESC'''),
}


def jalankan_query(engine, kode):
    judul, sql = QUERY[kode]
    t0 = time.perf_counter()
    with engine.connect() as con:
        df = pd.read_sql(text(sql), con)
    return df, time.perf_counter() - t0


def tulis_file_query():
    isi = "-- Query analitik data warehouse ETL (PostgreSQL)\n\n" + "\n\n".join(
        f"-- {k}: {judul}\n{' '.join(sql.split())};" for k, (judul, sql) in QUERY.items())
    (SQL_DIR / "analytics_queries.sql").write_text(isi + "\n", encoding="utf-8")
