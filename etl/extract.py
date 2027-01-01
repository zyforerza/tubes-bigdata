"""ETL - Extract: extract_etl_source1() dan extract_etl_source2().

Dibuat otomatis dari notebooks/01_ETL_Pipeline.ipynb (blok kode yang sama).
"""
import json
import logging
import shutil
import time
from pathlib import Path

import pandas as pd

from config import CACHE_API_DIR, RAW_CRASH, RAW_CUACA, SISTEM_SUMBER, TANGGAL_INGEST, tulis_log
from sumber import URL_ARSIP, LAT, LON, VARIABEL_CUACA, ambil_json

log = logging.getLogger("tubes")


KOLOM_CRASH = [
    "CRASH_RECORD_ID", "CRASH_DATE", "DATE_POLICE_NOTIFIED", "POSTED_SPEED_LIMIT", "TRAFFIC_CONTROL_DEVICE",
    "WEATHER_CONDITION", "LIGHTING_CONDITION", "ROADWAY_SURFACE_COND", "ROAD_DEFECT", "FIRST_CRASH_TYPE",
    "TRAFFICWAY_TYPE", "CRASH_TYPE", "DAMAGE", "PRIM_CONTRIBUTORY_CAUSE", "HIT_AND_RUN_I", "STREET_NO",
    "STREET_NAME", "STREET_DIRECTION", "BEAT_OF_OCCURRENCE", "NUM_UNITS", "MOST_SEVERE_INJURY",
    "INJURIES_TOTAL", "INJURIES_FATAL", "INJURIES_INCAPACITATING", "LATITUDE", "LONGITUDE",
]


def extract_etl_source1(folder_sumber=SISTEM_SUMBER, raw_dir=RAW_CRASH):
    # EXTRACT sumber 1: file CSV kecelakaan -> salin apa adanya -> DataFrame mentah (tanpa cleaning)
    t0 = time.perf_counter()
    files = sorted(Path(folder_sumber).glob("batch_*.csv"))
    if not files:
        raise FileNotFoundError(f"tidak ada file ekspor di {folder_sumber}")
    tujuan = Path(raw_dir) / TANGGAL_INGEST
    tujuan.mkdir(parents=True, exist_ok=True)
    frames, ukuran = [], 0
    for f in files:
        salinan = shutil.copy2(f, tujuan / f.name)                                     # 1. simpan raw apa adanya
        df = pd.read_csv(salinan, usecols=KOLOM_CRASH, dtype=str, keep_default_na=False)[KOLOM_CRASH]   # 2. baca
        df["_source_file"] = f.name
        frames.append(df)
        ukuran += f.stat().st_size
    hasil = pd.concat(frames, ignore_index=True)
    hasil.attrs["raw_path"] = str(tujuan)
    tulis_log("ETL", "extract", "source1_crashes_csv", "CSV", len(hasil), hasil.shape[1], ukuran / 1e6,
              time.perf_counter() - t0, message=f"{len(files)} file ekspor -> {tujuan}")                 # 3. log
    log.info("[EXTRACT] source1_crashes_csv | %s baris x %d kolom | %.1f MB | %.2f dtk", f"{len(hasil):,}",
             hasil.shape[1], ukuran / 1e6, time.perf_counter() - t0)
    return hasil


def extract_etl_source2(tanggal_mulai, tanggal_selesai, raw_dir=RAW_CUACA, label=""):
    # EXTRACT sumber 2: API cuaca per jam, per tahun -> simpan JSON apa adanya -> DataFrame mentah
    t0 = time.perf_counter()
    tujuan = Path(raw_dir) / TANGGAL_INGEST
    tujuan.mkdir(parents=True, exist_ok=True)
    mulai, selesai = pd.Timestamp(tanggal_mulai), pd.Timestamp(tanggal_selesai)
    frames, ukuran, dari_raw, dari_cache = [], 0, 0, 0
    for tahun in range(mulai.year, selesai.year + 1):                                  # "halaman" = satu tahun
        a, b = max(mulai, pd.Timestamp(f"{tahun}-01-01")), min(selesai, pd.Timestamp(f"{tahun}-12-31"))
        nama = f"weather_{a.date()}_{b.date()}.json"
        if (tujuan / nama).exists():
            isi = (tujuan / nama).read_bytes()        # idempoten: file ekstraksi hari ini tidak diunduh ulang
            dari_raw += 1
        elif CACHE_API_DIR and (CACHE_API_DIR / nama).exists():
            isi = (CACHE_API_DIR / nama).read_bytes()  # cadangan saat kuota API habis: respons yang pernah diambil
            (tujuan / nama).write_bytes(isi)
            dari_cache += 1
        else:
            isi = ambil_json({"latitude": LAT, "longitude": LON, "start_date": a.date().isoformat(),
                              "end_date": b.date().isoformat(), "hourly": ",".join(VARIABEL_CUACA), "timezone": "GMT"})
            (tujuan / nama).write_bytes(isi)                                            # 1. simpan raw apa adanya
            time.sleep(0.5)                                                             # rate limit sopan
        jam = json.loads(isi)["hourly"]
        df = pd.DataFrame({k: jam[k] for k in ["time"] + VARIABEL_CUACA})             # 2. array JSON -> kolom
        df["_source_file"] = nama
        frames.append(df)
        ukuran += len(isi)
    hasil = pd.concat(frames, ignore_index=True)
    hasil.attrs["raw_path"] = str(tujuan)
    pesan = (f"{len(frames)} permintaan per tahun, {dari_raw} dibaca ulang dari data/raw, "
             f"{dari_cache} dari CACHE_API_DIR, {len(hasil):,} jam")
    tulis_log("ETL", "extract", f"source2_weather_api{label}", "JSON", len(hasil), hasil.shape[1], ukuran / 1e6,
              time.perf_counter() - t0, message=pesan)                                   # 3. log
    log.info("[EXTRACT] source2_weather_api%s | %s | %.2f dtk", label, pesan, time.perf_counter() - t0)
    return hasil
