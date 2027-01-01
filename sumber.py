"""Akses sistem sumber: simulasi file ekspor kecelakaan dan pemanggilan API cuaca.

Dibuat otomatis dari notebooks/01_ETL_Pipeline.ipynb (blok kode yang sama).
"""
import hashlib
import json
import logging
import shutil
import time
from pathlib import Path

import numpy as np
import pandas as pd
import requests

log = logging.getLogger("tubes")


FMT_WAKTU = "%m/%d/%Y %I:%M:%S %p"
BATAS_1, BATAS_2 = pd.Timestamp("2022-12-31 23:59:59"), pd.Timestamp("2023-06-30 23:59:59")
JUMLAH_KIRIM_ULANG = 1_000


def ambil_sampel(potongan, fraksi):
    # sampel deterministik: baris dipilih berdasarkan hash ID, sehingga ETL dan ELT memakai baris yang sama
    if fraksi >= 1:
        return potongan
    h = potongan["CRASH_RECORD_ID"].map(lambda s: int(hashlib.md5(s.encode()).hexdigest()[:8], 16) % 10_000)
    return potongan[h < fraksi * 10_000]


def siapkan_sistem_sumber(csv_asli, folder, fraksi=1.0):
    folder = Path(folder)
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True)
    path = {1: folder / "batch_01_sd_2022.csv", 2: folder / "batch_02_2023_H1.csv", 3: folder / "batch_03_2023_H2_dst.csv"}
    header, n = {k: True for k in path}, 0
    for potongan in pd.read_csv(csv_asli, dtype=str, keep_default_na=False, chunksize=200_000):
        potongan = ambil_sampel(potongan, fraksi)
        lapor = pd.to_datetime(potongan["DATE_POLICE_NOTIFIED"], format=FMT_WAKTU, errors="coerce").fillna(pd.Timestamp("1900-01-01"))
        grup = np.where(lapor <= BATAS_1, 1, np.where(lapor <= BATAS_2, 2, 3))
        for k, p in path.items():
            bagian = potongan[grup == k]
            if len(bagian):
                bagian.to_csv(p, mode="a", header=header[k], index=False)
                header[k] = False
        n += len(potongan)
    b2 = pd.read_csv(path[2], dtype=str, keep_default_na=False)
    urut = pd.to_datetime(b2["DATE_POLICE_NOTIFIED"], format=FMT_WAKTU).sort_values(kind="stable").index
    b2.loc[urut[-round(JUMLAH_KIRIM_ULANG * min(fraksi, 1)):]].to_csv(path[3], mode="a", header=False, index=False)
    return n


URL_ARSIP = "https://archive-api.open-meteo.com/v1/archive"
LAT, LON = 41.8781, -87.6298                    # pusat Kota Chicago (sama dengan notebook cuaca kelompok)
VARIABEL_CUACA = ["temperature_2m", "relative_humidity_2m", "apparent_temperature", "precipitation", "rain", "snowfall",
                  "weather_code", "cloud_cover", "pressure_msl", "wind_speed_10m", "wind_gusts_10m", "is_day"]


def ambil_json(params, url=URL_ARSIP, percobaan=6):
    # GET dengan retry: 429 -> tunggu Retry-After; putus/timeout/5xx/JSON rusak -> jeda 5, 10, 20, 40, 60 dtk
    for i in range(1, percobaan + 1):
        try:
            r = requests.get(url, params=params, timeout=(10, 30))
            if r.status_code == 429:
                jeda = int(r.headers.get("Retry-After", 60))
                if jeda > 300:                            # kuota harian habis: jangan menunggu berjam-jam
                    raise RuntimeError(f"kuota harian Open-Meteo habis (HTTP 429), reset dalam {jeda / 3600:.1f} jam. "
                                       "Coba lagi nanti, atau isi CACHE_API_DIR dengan respons yang pernah diambil.")
                log.warning("[EXTRACT] rate limit (HTTP 429), menunggu %d dtk", jeda)
                time.sleep(jeda)
                continue
            r.raise_for_status()
            json.loads(r.content)["hourly"]              # pastikan JSON lengkap, bukan halaman error
            return r.content
        except (requests.RequestException, ValueError, KeyError) as e:
            if i == percobaan:
                raise
            jeda = min(5 * 2 ** (i - 1), 60)
            log.warning("[EXTRACT] permintaan gagal (%s), coba lagi dalam %d dtk", type(e).__name__, jeda)
            time.sleep(jeda)
    raise RuntimeError("API tetap membatasi permintaan (HTTP 429)")
