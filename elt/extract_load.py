"""ELT - Extract & Load: data mentah dimuat apa adanya ke schema raw di PostgreSQL, metadata ke meta.load_log.

Dibuat otomatis dari notebooks/02_ELT_Pipeline.ipynb (blok kode yang sama).
"""
import io
import json
import logging
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

from config import CACHE_API_DIR, PERIODE_CUACA, RAW_CUACA, SISTEM_SUMBER, SQL_DIR, TANGGAL_INGEST, tulis_log
from sumber import LAT, LON, VARIABEL_CUACA, ambil_json

log = logging.getLogger("tubes")


KOLOM_RAW = ['CRASH_RECORD_ID', 'CRASH_DATE', 'DATE_POLICE_NOTIFIED', 'POSTED_SPEED_LIMIT', 'TRAFFIC_CONTROL_DEVICE', 'WEATHER_CONDITION', 'LIGHTING_CONDITION', 'ROADWAY_SURFACE_COND', 'ROAD_DEFECT', 'FIRST_CRASH_TYPE', 'TRAFFICWAY_TYPE', 'CRASH_TYPE', 'DAMAGE', 'PRIM_CONTRIBUTORY_CAUSE', 'HIT_AND_RUN_I', 'STREET_NO', 'STREET_NAME', 'STREET_DIRECTION', 'BEAT_OF_OCCURRENCE', 'NUM_UNITS', 'MOST_SEVERE_INJURY', 'INJURIES_TOTAL', 'INJURIES_FATAL', 'INJURIES_INCAPACITATING', 'LATITUDE', 'LONGITUDE']


def buat_engine(url):
    return create_engine(url, pool_pre_ping=True)


def jalankan_sql(engine, sql):
    # menjalankan skrip berisi banyak pernyataan SQL dalam satu transaksi
    with engine.begin() as con:
        con.connection.cursor().execute(sql)


def siapkan_skema(engine, bersih=False):
    if bersih:
        jalankan_sql(engine, "DROP SCHEMA IF EXISTS raw, staging, mart, meta CASCADE")
    jalankan_sql(engine, (SQL_DIR / "elt" / "00_schema.sql").read_text(encoding="utf-8"))


def catat_meta_load(engine, run_id, tabel, sumber, format, mulai, durasi, status="SUCCESS", pesan=""):
    schema, nama = tabel.split(".")
    with engine.begin() as con:
        baris = con.execute(text(f"SELECT COUNT(*) FROM {tabel}")).scalar()
        ukuran = con.execute(text("SELECT pg_total_relation_size(:t)"), {"t": tabel}).scalar() / 1e6
        kolom = con.execute(text("SELECT column_name, data_type FROM information_schema.columns "
                                 "WHERE table_schema = :s AND table_name = :n ORDER BY ordinal_position"),
                            {"s": schema, "n": nama}).fetchall()
        struktur = {k: t for k, t in kolom}
        con.execute(text('''INSERT INTO meta.load_log (run_id, tabel, sumber, format, jumlah_baris, jumlah_kolom, ukuran_mb,
                            struktur, mulai, selesai, durasi_detik, status, pesan)
                            VALUES (:r, :t, :s, :f, :b, :k, :u, CAST(:st AS JSONB), :m, :sl, :d, :status, :p)'''),
                    {"r": run_id, "t": tabel, "s": sumber, "f": format, "b": baris, "k": len(kolom), "u": round(ukuran, 2),
                     "st": json.dumps(struktur), "m": mulai, "sl": datetime.now(), "d": round(durasi, 2), "status": status, "p": pesan})
    tulis_log("ELT", "load", tabel, format, baris, len(kolom), ukuran, durasi, status, pesan)
    log.info("[LOAD RAW] %s | %s baris x %d kolom | %.1f MB | %.2f dtk", tabel, f"{baris:,}", len(kolom), ukuran, durasi)
    return baris


def extract_load_source1(engine, folder_sumber, run_id):
    # E + L sumber 1: file CSV -> COPY ke raw.crashes, semua kolom TEXT, tanpa konversi
    mulai, t0 = datetime.now(), time.perf_counter()
    files = sorted(Path(folder_sumber).glob("batch_*.csv"))
    kolom_ddl = ",\n".join(f'    "{k}" TEXT' for k in KOLOM_RAW)
    jalankan_sql(engine, f'''DROP TABLE IF EXISTS raw.crashes;
        CREATE TABLE raw.crashes (
        {kolom_ddl},
            _source_file TEXT,
            _loaded_at TIMESTAMP DEFAULT now()
        );''')
    daftar = ", ".join(f'"{k}"' for k in KOLOM_RAW) + ", _source_file"
    with engine.begin() as con:
        cur = con.connection.cursor()
        for f in files:
            for potongan in pd.read_csv(f, usecols=KOLOM_RAW, dtype=str, keep_default_na=False, chunksize=200_000):
                potongan = potongan[KOLOM_RAW].assign(_source_file=f.name)
                buf = io.StringIO()
                potongan.to_csv(buf, index=False, header=False)
                buf.seek(0)
                cur.copy_expert(f"COPY raw.crashes ({daftar}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)
    return catat_meta_load(engine, run_id, "raw.crashes", "source1_crashes_csv", "CSV", mulai, time.perf_counter() - t0,
                           pesan=f"{len(files)} file ekspor")


def extract_load_source2(engine, run_id):
    # E + L sumber 2: periode dari raw.crashes (+1 hari), respons API per tahun -> raw.weather_json (JSONB utuh)
    mulai_log, t0 = datetime.now(), time.perf_counter()
    with engine.connect() as con:
        if PERIODE_CUACA:
            mulai, selesai = (pd.Timestamp(x).date() for x in PERIODE_CUACA)
        else:
            mulai, selesai = con.execute(text(r'''
                SELECT MIN(d) - 1, MAX(d) + 1 FROM (
                    SELECT to_date(substr(TRIM("CRASH_DATE"), 1, 10), 'MM/DD/YYYY') AS d FROM raw.crashes
                    WHERE TRIM("CRASH_DATE") ~ '^\d{2}/\d{2}/\d{4}') x''')).one()
    tujuan = RAW_CUACA / TANGGAL_INGEST
    tujuan.mkdir(parents=True, exist_ok=True)
    jalankan_sql(engine, '''DROP TABLE IF EXISTS raw.weather_json;
        CREATE TABLE raw.weather_json (_source_file TEXT, _loaded_at TIMESTAMP DEFAULT now(), payload JSONB);''')
    sumber_isi = {"data/raw": 0, "cache": 0, "API": 0}
    with engine.begin() as con:
        cur = con.connection.cursor()
        for tahun in range(mulai.year, selesai.year + 1):
            a, b = max(mulai, pd.Timestamp(f"{tahun}-01-01").date()), min(selesai, pd.Timestamp(f"{tahun}-12-31").date())
            nama = f"weather_{a}_{b}.json"
            if (tujuan / nama).exists():
                isi, asal = (tujuan / nama).read_bytes(), "data/raw"
            elif CACHE_API_DIR and (CACHE_API_DIR / nama).exists():
                isi, asal = (CACHE_API_DIR / nama).read_bytes(), "cache"
            else:
                isi, asal = ambil_json({"latitude": LAT, "longitude": LON, "start_date": str(a), "end_date": str(b),
                                        "hourly": ",".join(VARIABEL_CUACA), "timezone": "GMT"}), "API"
                time.sleep(0.5)
            (tujuan / nama).write_bytes(isi)
            sumber_isi[asal] += 1
            cur.execute("INSERT INTO raw.weather_json (_source_file, payload) VALUES (%s, %s::jsonb)", (nama, isi.decode()))
    pesan = f"periode {mulai} s.d. {selesai}; asal file: " + ", ".join(f"{k} {v}" for k, v in sumber_isi.items())
    return catat_meta_load(engine, run_id, "raw.weather_json", "source2_weather_api", "JSON", mulai_log,
                           time.perf_counter() - t0, pesan=pesan)
