"""ETL - Validasi kualitas data (6 jenis aturan, hasil PASS/FAIL).

Dibuat otomatis dari notebooks/01_ETL_Pipeline.ipynb (blok kode yang sama).
"""
import re

import numpy as np
import pandas as pd

from etl.transform import *  # noqa: F401,F403  (konstanta dan SKEMA)


def statistik_distribusi(crash_raw, fact, dim_kondisi):
    # pembanding sebelum (teks mentah, ID unik) vs sesudah cleaning; batas perubahan yang diizinkan ditulis per baris
    r = crash_raw.drop_duplicates("CRASH_RECORD_ID")
    keparahan = r["MOST_SEVERE_INJURY"].str.strip().str.upper()
    diketahui = keparahan.isin(list(PETA_KEPARAHAN))
    berat_raw = 100 * keparahan.isin(["FATAL", "INCAPACITATING INJURY"]).sum() / diketahui.sum()
    berat_hasil = 100 * fact["kecelakaan_berat"].eq(True).sum() / fact["kecelakaan_berat"].notna().sum()
    kec_raw = pd.to_numeric(r["POSTED_SPEED_LIMIT"], errors="coerce")
    unit_raw = pd.to_numeric(r["NUM_UNITS"], errors="coerce")
    cuaca_raw = r["WEATHER_CONDITION"].str.strip().str.upper().replace("", "UNKNOWN").value_counts(normalize=True) * 100
    cuaca_hasil = fact[["kondisi_key"]].merge(dim_kondisi[["kondisi_key", "cuaca_laporan"]], on="kondisi_key")["cuaca_laporan"] \
        .value_counts(normalize=True) * 100
    beda_cuaca = (cuaca_raw - cuaca_hasil.reindex(cuaca_raw.index).fillna(0)).abs().max()
    return pd.DataFrame([
        ("proporsi kecelakaan berat (%)", berat_raw, berat_hasil, 0.05),
        ("median batas kecepatan (mph)", kec_raw.median(), fact["batas_kecepatan"].median(), 0.0),
        ("rata-rata batas kecepatan (mph)", kec_raw.mean(), fact["batas_kecepatan"].mean(), 0.5),
        ("rata-rata jumlah kendaraan", unit_raw.mean(), fact["jumlah_kendaraan"].astype(float).mean(), 0.01),
        ("selisih maks. proporsi kategori cuaca_laporan (poin %)", 0.0, beda_cuaca, 0.05),
    ], columns=["statistik", "sebelum", "sesudah", "batas_selisih"]).assign(
        selisih=lambda d: (d["sesudah"] - d["sebelum"]).abs().round(4),
        status=lambda d: np.where((d["sesudah"] - d["sebelum"]).abs() <= d["batas_selisih"], "PASS", "FAIL"))


def validasi(tabel, crash_raw, periode=("2013-03-01", "2024-01-05")):
    f, dw, dc, dk, dj = (tabel[n] for n in ["fact_kecelakaan", "dim_tanggal", "dim_cuaca", "dim_kondisi", "dim_jenis_kecelakaan"])
    aturan = []

    def cek(jenis, nama, pelanggaran, keterangan=""):
        aturan.append({"aturan": jenis, "pemeriksaan": nama, "pelanggaran": int(pelanggaran),
                       "status": "PASS" if pelanggaran == 0 else "FAIL", "keterangan": keterangan})

    # 1. UNIQUENESS
    for n, pk in [("fact_kecelakaan", "crash_record_id"), ("dim_tanggal", "tanggal_key"), ("dim_cuaca", "cuaca_key"),
                  ("dim_kondisi", "kondisi_key"), ("dim_jenis_kecelakaan", "jenis_key")]:
        cek("uniqueness", f"{n}.{pk} unik", tabel[n][pk].duplicated().sum())
    # 2. NULL CHECK
    for k in ["crash_record_id", "tanggal_key", "cuaca_key", "kondisi_key", "jenis_key", "waktu_kejadian_utc",
              "waktu_lapor_utc", "batas_kecepatan", "tingkat_keparahan", "nama_jalan"]:
        cek("null", f"fact.{k} tidak NULL", f[k].isna().sum())
    cek("null", "dim_cuaca: 12 variabel cuaca tidak NULL", dc[list(NAMA_CUACA.values())].isna().sum().sum())
    # 3. RANGE CHECK
    cek("range", "koordinat di wilayah Chicago",
        (f["latitude"].notna() & ~(f["latitude"].between(LAT_MIN, LAT_MAKS) & f["longitude"].between(LON_MIN, LON_MAKS))).sum())
    cek("range", "batas_kecepatan 5-70 mph", (~f["batas_kecepatan"].between(5, 70)).sum())
    cek("range", "cedera dan jumlah kendaraan >= 0",
        sum(int((f[k].astype(float) < 0).sum()) for k in ["cedera_total", "cedera_fatal", "cedera_berat", "jumlah_kendaraan"]))
    cek("range", "jeda_lapor_jam_cap >= 0", (f["jeda_lapor_jam_cap"] < 0).sum())
    cek("range", "waktu kejadian dalam periode studi", (~f["waktu_kejadian_utc"].between(pd.Timestamp(periode[0]), pd.Timestamp(periode[1]))).sum(), f"{periode[0]} s.d. {periode[1]}")
    cek("range", "suhu -40..45 C, kelembapan 0..100 %", (~dc["suhu_c"].between(-40, 45)).sum() + (~dc["kelembapan_pct"].between(0, 100)).sum())
    cek("range", "presipitasi, hujan, salju >= 0", (dc[["presipitasi_mm", "hujan_mm", "salju_cm"]] < 0).sum().sum())
    cek("range", "kolom min-max (_norm) di rentang 0..1", (~dc["suhu_norm"].between(0, 1)).sum() + (~dc["kecepatan_angin_norm"].between(0, 1)).sum())
    # 4. DATATYPE CONSISTENCY
    for n, skema in SKEMA.items():
        beda = [k for k, t in skema.items() if str(tabel[n][k].dtype) not in ({t, "object", "string"} if t == "str" else {t})]
        cek("datatype", f"{n}: tipe kolom sesuai SKEMA", len(beda), ", ".join(beda))
    cek("datatype", "semua nama kolom snake_case", sum(not re.fullmatch(r"_?[a-z0-9_]+", k) for d in tabel.values() for k in d.columns))
    # 5. REFERENTIAL INTEGRITY
    for fk, dim, pk in [("tanggal_key", dw, "tanggal_key"), ("cuaca_key", dc, "cuaca_key"),
                        ("kondisi_key", dk, "kondisi_key"), ("jenis_key", dj, "jenis_key")]:
        cek("referential integrity", f"fact.{fk} -> {pk}", (~f[fk].isin(dim[pk])).sum())
    # 6. DISTRIBUSI DATA
    for _, s in statistik_distribusi(crash_raw, f, dk).iterrows():
        cek("distribusi", f"{s['statistik']}: sebelum vs sesudah", int(s["status"] == "FAIL"),
            f"{s['sebelum']:.3f} -> {s['sesudah']:.3f} (batas {s['batas_selisih']})")
    cek("distribusi", "24 jam dan 7 hari terwakili", (24 - f["jam"].nunique()) + (7 - dw["hari"].nunique()))
    per_bulan = f[f["tanggal_key"] // 10000 >= TAHUN_LENGKAP[0]].groupby(f["tanggal_key"] // 100).size()
    per_bulan = per_bulan[(per_bulan.index // 100) <= TAHUN_LENGKAP[1]]
    if len(f) >= 200_000:
        cek("distribusi", "72 bulan 2018-2023 masing-masing >= 1.000 kecelakaan",
            (72 - len(per_bulan)) + int((per_bulan < 1000).sum()), f"min {per_bulan.min():,}/bulan")
    musim = dc.groupby(dc["waktu_utc"].dt.month)["suhu_c"].mean()
    cek("distribusi", "musiman suhu: rata-rata Juli > Januari + 15 C", int(musim[7] - musim[1] <= 15),
        f"Jan {musim[1]:.1f} C, Jul {musim[7]:.1f} C")
    return pd.DataFrame(aturan)
