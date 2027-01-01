"""ELT - Transform: menjalankan skrip SQL berurutan di dalam warehouse dan mencatat waktunya.

Dibuat otomatis dari notebooks/02_ELT_Pipeline.ipynb (blok kode yang sama).
"""
import logging
import time
from datetime import datetime

from sqlalchemy import text

from config import SQL_DIR, tulis_log
from elt.extract_load import jalankan_sql

log = logging.getLogger("tubes")


SKRIP = ["01_staging_clean.sql", "02_join.sql", "03_features.sql", "04_mart_aggregates.sql"]
OBJEK = {"01_staging_clean.sql": ["staging.kecelakaan", "staging.cuaca"], "02_join.sql": ["staging.kecelakaan_cuaca"],
         "03_features.sql": ["staging.fitur_cuaca", "staging.fitur_kecelakaan"],
         "04_mart_aggregates.sql": ["mart.fact_kecelakaan", "mart.dim_tanggal", "mart.dim_cuaca", "mart.dim_kondisi",
                                    "mart.dim_jenis_kecelakaan", "mart.agg_bulanan", "mart.agg_jalan", "mart.agg_hari_jam"]}


def jalankan_skrip(engine, nama, run_id):
    mulai, t0, status, pesan = datetime.now(), time.perf_counter(), "SUCCESS", ""
    try:
        jalankan_sql(engine, (SQL_DIR / "elt" / nama).read_text(encoding="utf-8"))
    except Exception as e:
        status, pesan = "FAILED", f"{type(e).__name__}: {e}"[:500]
    durasi = time.perf_counter() - t0
    utama = OBJEK[nama][0]
    baris = None
    if status == "SUCCESS" and utama.startswith("mart."):          # view tidak dihitung agar waktu tidak bertambah
        with engine.connect() as con:
            baris = con.execute(text(f"SELECT COUNT(*) FROM {utama}")).scalar()
    with engine.begin() as con:
        con.execute(text('''INSERT INTO meta.transform_log (run_id, skrip, objek, jumlah_baris, mulai, durasi_detik, status, pesan)
                            VALUES (:r, :s, :o, :b, :m, :d, :st, :p)'''),
                    {"r": run_id, "s": nama, "o": ", ".join(OBJEK[nama]), "b": baris, "m": mulai, "d": round(durasi, 2),
                     "st": status, "p": pesan})
    tulis_log("ELT", "transform", nama, "SQL", baris or 0, len(OBJEK[nama]), 0, durasi, status, pesan)
    log.info("[TRANSFORM SQL] %-24s %s | %.2f dtk%s", nama, status, durasi, f" | {utama}: {baris:,} baris" if baris else "")
    if status != "SUCCESS":
        raise RuntimeError(f"{nama} gagal: {pesan}")
    return durasi


def transform_elt(engine, run_id):
    return {nama: round(jalankan_skrip(engine, nama, run_id), 2) for nama in SKRIP}
