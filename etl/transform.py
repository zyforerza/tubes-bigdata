"""ETL - Transform: cleaning, standarisasi, enrichment, dan pembentukan tabel star schema (pandas).

Dibuat otomatis dari notebooks/01_ETL_Pipeline.ipynb (blok kode yang sama).
"""
import hashlib
import re

import numpy as np
import pandas as pd

from sumber import FMT_WAKTU


def periode_cuaca(crash_raw, penyangga_hari=0):
    # rentang tanggal cuaca yang diminta, dibaca dari teks CRASH_DATE (metadata ekstraksi, bukan transformasi)
    tgl = pd.to_datetime(crash_raw["CRASH_DATE"].str[:10], format="%m/%d/%Y")
    d = pd.Timedelta(days=penyangga_hari)
    return (tgl.min() - d).date(), (tgl.max() + d).date()


LOG_TRANSFORM = []


def catat(tahap, langkah, sebelum, sesudah, terdampak, alasan):
    LOG_TRANSFORM.append({"tahap": tahap, "langkah": langkah, "baris_sebelum": int(sebelum), "baris_sesudah": int(sesudah),
                          "terdampak": int(terdampak), "alasan": alasan})


def snake_case(nama):
    nama = re.sub(r"[^0-9a-zA-Z]+", "_", str(nama))
    nama = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", nama)
    return nama.strip("_").lower()


PETA_KEPARAHAN = {"FATAL": "FATAL", "INCAPACITATING INJURY": "CEDERA BERAT", "NONINCAPACITATING INJURY": "CEDERA RINGAN",
                  "REPORTED, NOT EVIDENT": "CEDERA RINGAN", "NO INDICATION OF INJURY": "TANPA CEDERA"}
KODE_KEPARAHAN = {"TANPA CEDERA": 0, "CEDERA RINGAN": 1, "CEDERA BERAT": 2, "FATAL": 3}
PETA_KERUSAKAN = {"$500 OR LESS": "RENDAH", "$501 - $1,500": "SEDANG", "OVER $1,500": "TINGGI"}
SKALA_KERUSAKAN = {"RENDAH": 1, "SEDANG": 2, "TINGGI": 3}
KATEGORI = {"weather_condition": "cuaca_laporan", "lighting_condition": "pencahayaan", "roadway_surface_cond": "permukaan_jalan",
            "road_defect": "cacat_jalan", "traffic_control_device": "alat_pengendali", "first_crash_type": "jenis_tabrakan_pertama",
            "crash_type": "tipe_kecelakaan", "trafficway_type": "tipe_jalur", "prim_contributory_cause": "penyebab_utama"}
NAMA_CUACA = {"temperature_2m": "suhu_c", "relative_humidity_2m": "kelembapan_pct", "apparent_temperature": "suhu_terasa_c",
              "precipitation": "presipitasi_mm", "rain": "hujan_mm", "snowfall": "salju_cm", "weather_code": "kode_cuaca_wmo",
              "cloud_cover": "tutupan_awan_pct", "pressure_msl": "tekanan_hpa", "wind_speed_10m": "kecepatan_angin_kmh",
              "wind_gusts_10m": "embusan_angin_kmh", "is_day": "siang"}
LAT_MIN, LAT_MAKS, LON_MIN, LON_MAKS = 41.6, 42.1, -88.0, -87.5
TAHUN_LENGKAP = (2018, 2023)
NAMA_BULAN = ["Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des"]
NAMA_HARI = ["Senin", "Selasa", "Rabu", "Kamis", "Jumat", "Sabtu", "Minggu"]


def ke_utc(lokal):
    # waktu lokal Chicago -> UTC; jam ambigu (DST berakhir) dianggap masih DST
    return lokal.dt.tz_localize("America/Chicago", ambiguous=True, nonexistent="shift_forward").dt.tz_convert("UTC").dt.tz_localize(None)


def bersihkan_crash(raw):
    df = raw.copy()
    n_awal = len(df)
    df.columns = [snake_case(c) if not c.startswith("_") else c for c in df.columns]            # S1 snake_case
    teks = [c for c in df.columns if c not in ("crash_record_id", "_source_file")]
    for c in teks:
        df[c] = df[c].str.strip().str.upper()
    df["crash_record_id"] = df["crash_record_id"].str.strip()
    kosong_awal = int(df[teks].eq("").sum().sum())
    df[teks] = df[teks].mask(df[teks].eq(""))
    catat("4a", "persiapan: trim, huruf besar, kosong -> NULL", n_awal, len(df), kosong_awal,
          "sel kosong di CSV berarti tidak diisi; dijadikan NULL agar bisa ditangani per tipe")

    # C3 format tanggal/waktu (kolom kunci)
    df["waktu_kejadian_lokal"] = pd.to_datetime(df["crash_date"], format=FMT_WAKTU, errors="coerce")
    df["waktu_lapor_lokal"] = pd.to_datetime(df["date_police_notified"], format=FMT_WAKTU, errors="coerce")
    buang = df["waktu_kejadian_lokal"].isna() | df["crash_record_id"].isna()
    n0 = len(df)
    df = df.loc[~buang].copy()
    catat("4a", "C3 parse tanggal, buang tanpa kunci", n0, len(df), int(buang.sum()),
          "tanggal kejadian dan ID adalah kolom kunci; tanpa keduanya baris tidak bisa dipakai")

    # C1 duplikat berdasarkan primary key
    n0 = len(df)
    df = df.sort_values(["waktu_lapor_lokal", "_source_file"], na_position="first", kind="stable")
    df = df.drop_duplicates("crash_record_id", keep="last")
    catat("4a", "C1 duplikat crash_record_id", n0, len(df), n0 - len(df),
          "kiriman ulang; simpan waktu lapor terbaru lalu batch terakhir (versi paling mutakhir)")

    # C3 lanjutan: lokal Chicago -> zona baku UTC
    ambigu = df["waktu_kejadian_lokal"].dt.tz_localize("America/Chicago", ambiguous="NaT", nonexistent="shift_forward").isna()
    df["waktu_ambigu_dst"] = ambigu.astype(bool)
    df["waktu_kejadian_utc"] = ke_utc(df["waktu_kejadian_lokal"])
    df["waktu_lapor_utc"] = ke_utc(df["waktu_lapor_lokal"])
    catat("4a", "C3 konversi ke UTC", len(df), len(df), int(ambigu.sum()),
          "satu zona waktu baku (UTC) untuk join dengan cuaca; jam ambigu DST ditandai")

    # C2 indikasi laporan ganda (ditandai, tidak dihapus)
    kunci = ["crash_date", "street_no", "street_name", "latitude", "longitude", "num_units", "first_crash_type"]
    df["indikasi_laporan_ganda"] = df.duplicated(kunci, keep=False)
    catat("4a", "C2 indikasi laporan ganda", len(df), len(df), int(df.duplicated(kunci).sum()),
          "ID berbeda tetapi kejadian identik; ditandai karena bisa saja kejadian beruntun yang nyata")

    # C4 nilai tidak valid -> NULL
    kec = pd.to_numeric(df["posted_speed_limit"], errors="coerce")
    tidak_valid = kec.notna() & ~kec.between(5, 70)
    df["batas_kecepatan"] = kec.where(~tidak_valid)
    lat, lon = pd.to_numeric(df["latitude"], errors="coerce"), pd.to_numeric(df["longitude"], errors="coerce")
    ok = lat.between(LAT_MIN, LAT_MAKS) & lon.between(LON_MIN, LON_MAKS)
    df["latitude"], df["longitude"] = lat.where(ok), lon.where(ok)
    jeda = (df["waktu_lapor_utc"] - df["waktu_kejadian_utc"]).dt.total_seconds() / 3600
    df["jeda_lapor_jam"] = jeda.where(jeda >= 0)
    n_koord, n_jeda = int((lat.notna() & ~ok).sum()), int((jeda < 0).sum())
    catat("4a", "C4 nilai tidak valid -> NULL", len(df), len(df), int(tidak_valid.sum()) + n_koord + n_jeda,
          f"kecepatan di luar 5-70 mph {int(tidak_valid.sum()):,}, koordinat (0,0) {n_koord}, jeda negatif {n_jeda}")

    # C5 missing value per tipe data
    n_kat = 0
    for asal, baru in KATEGORI.items():
        n_kat += int(df[asal].isna().sum())
        df[baru] = df[asal].fillna("UNKNOWN")
    df["arah_jalan"] = df["street_direction"].fillna("UNKNOWN")
    df["nama_jalan"] = df["street_name"].fillna("TIDAK DIKETAHUI")
    df["tabrak_lari"] = df["hit_and_run_i"].eq("Y")
    median_jalur = df.groupby("tipe_jalur")["batas_kecepatan"].median()
    df["batas_kecepatan_imputasi"] = df["batas_kecepatan"].isna()
    df["batas_kecepatan"] = df["batas_kecepatan"].fillna(df["tipe_jalur"].map(median_jalur)).fillna(df["batas_kecepatan"].median())
    for asal, baru in [("injuries_total", "cedera_total"), ("injuries_fatal", "cedera_fatal"),
                       ("injuries_incapacitating", "cedera_berat"), ("num_units", "jumlah_kendaraan"), ("beat_of_occurrence", "beat")]:
        df[baru] = pd.to_numeric(df[asal], errors="coerce")
    df["data_cedera_lengkap"] = df["cedera_total"].notna()
    df["lokasi_tersedia"] = df["latitude"].notna()
    catat("4a", "C5 kategorikal -> 'UNKNOWN'", len(df), len(df), n_kat, "kategori jujur, tidak mengarang kondisi")
    catat("4a", "C5 indikator Y/N kosong -> False", len(df), len(df), int(df["hit_and_run_i"].isna().sum()),
          "sumber hanya mengisi 'Y' saat tabrak lari")
    catat("4a", "C5 imputasi median per tipe_jalur", len(df), len(df), int(df["batas_kecepatan_imputasi"].sum()),
          "batas kecepatan mengikuti jenis jalan; median tahan nilai ekstrem")
    catat("4a", "C5 cedera & koordinat tetap NULL + flag", len(df), len(df),
          int((~df["data_cedera_lengkap"]).sum()) + int((~df["lokasi_tersedia"]).sum()),
          "mengisi 0 atau rata-rata akan memalsukan jumlah korban dan lokasi")
    return df


def bersihkan_cuaca(raw):
    df = raw.rename(columns=NAMA_CUACA).copy()
    df["waktu_utc"] = pd.to_datetime(df["time"], format="%Y-%m-%dT%H:%M")                         # C3 (sudah UTC)
    n0 = len(df)
    df = df.sort_values(["waktu_utc", "_source_file"]).drop_duplicates("waktu_utc", keep="last")     # C1
    catat("4a", "C1 duplikat jam cuaca", n0, len(df), n0 - len(df), "satu baris per jam UTC")
    numerik = [v for v in NAMA_CUACA.values() if v not in ("kode_cuaca_wmo", "siang")]
    df = df.set_index("waktu_utc")
    n_null = int(df[numerik + ["kode_cuaca_wmo", "siang"]].isna().sum().sum())
    df[numerik] = df[numerik].interpolate(method="time", limit=3)                                 # C5 deret waktu
    df[["kode_cuaca_wmo", "siang"]] = df[["kode_cuaca_wmo", "siang"]].ffill()
    catat("4a", "C5 missing cuaca", len(df), len(df), n_null, "numerik: interpolasi waktu; kode: forward fill")
    return df.reset_index()


def tabel_missing(raw, bersih):
    peta = {"WEATHER_CONDITION": "cuaca_laporan", "LIGHTING_CONDITION": "pencahayaan", "ROADWAY_SURFACE_COND": "permukaan_jalan",
            "ROAD_DEFECT": "cacat_jalan", "TRAFFIC_CONTROL_DEVICE": "alat_pengendali", "FIRST_CRASH_TYPE": "jenis_tabrakan_pertama",
            "CRASH_TYPE": "tipe_kecelakaan", "TRAFFICWAY_TYPE": "tipe_jalur", "PRIM_CONTRIBUTORY_CAUSE": "penyebab_utama",
            "HIT_AND_RUN_I": "tabrak_lari", "POSTED_SPEED_LIMIT": "batas_kecepatan", "STREET_NAME": "nama_jalan",
            "STREET_DIRECTION": "arah_jalan", "INJURIES_TOTAL": "cedera_total", "INJURIES_FATAL": "cedera_fatal",
            "INJURIES_INCAPACITATING": "cedera_berat", "NUM_UNITS": "jumlah_kendaraan", "LATITUDE": "latitude",
            "LONGITUDE": "longitude", "CRASH_DATE": "waktu_kejadian_utc", "DATE_POLICE_NOTIFIED": "waktu_lapor_utc",
            "MOST_SEVERE_INJURY": "tingkat_keparahan"}
    baris = []
    for asal, hasil in peta.items():
        if hasil not in bersih:
            continue
        s = bersih[hasil]
        teks = s.dtype == object or str(s.dtype) in ("str", "string")
        unknown = (s.astype(str).isin(["UNKNOWN", "TIDAK DIKETAHUI"]) & s.notna()) if teks else pd.Series(False, index=s.index)
        baris.append({"kolom_mentah": asal, "kolom_hasil": hasil,
                      "persen_kosong_sebelum": round(100 * raw[asal].str.strip().eq("").mean(), 3),
                      "persen_UNKNOWN_sebelum": round(100 * raw[asal].str.strip().str.upper().eq("UNKNOWN").mean(), 3),
                      "persen_null_sesudah": round(100 * s.isna().mean(), 3),
                      "persen_kategori_unknown_sesudah": round(100 * unknown.mean(), 3)})
    return pd.DataFrame(baris)


def tangani_outlier(crash, cuaca):
    hasil = []
    x = np.log1p(crash["jeda_lapor_jam"])                                    # IQR pada log(1 + jeda lapor)
    q1, q3 = x.quantile([0.25, 0.75])
    bawah, atas = q1 - 1.5 * (q3 - q1), q3 + 1.5 * (q3 - q1)
    flag = x.notna() & ~x.between(bawah, atas)
    crash["jeda_lapor_outlier"] = flag.astype(bool)
    crash["jeda_lapor_jam_cap"] = np.expm1(x.clip(lower=max(bawah, 0), upper=atas))
    hasil.append(("jeda_lapor_jam", "IQR (log1p)", f"[{np.expm1(max(bawah, 0)):.2f}, {np.expm1(atas):.2f}] jam", int(flag.sum()),
                  "capping ke batas -> jeda_lapor_jam_cap"))
    for df, kolom, nama_flag in [(crash, "jumlah_kendaraan", "jumlah_kendaraan_outlier"),
                                 (cuaca, "suhu_c", "suhu_outlier"), (cuaca, "embusan_angin_kmh", "angin_outlier")]:
        rata, sb = df[kolom].mean(), df[kolom].std()
        f = ((df[kolom] - rata) / sb).abs() > 3                              # Z-score: ditandai saja
        df[nama_flag] = f.astype(bool)
        hasil.append((kolom, "Z-score", f"[{rata - 3 * sb:.1f}, {rata + 3 * sb:.1f}]", int(f.sum()), "ditandai, nilai asli dipertahankan"))
    for k, m, b, n, p in hasil:
        catat("4a", f"C6 outlier {k}", len(crash), len(crash), n, f"{m} batas {b}: {p}")
    return pd.DataFrame(hasil, columns=["kolom", "metode", "batas_normal", "jumlah_outlier", "penanganan"])


def kategori_wmo(kode):
    if pd.isna(kode):
        return "TIDAK DIKETAHUI"
    k = int(kode)
    if k == 0: return "CERAH"
    if k <= 3: return "BERAWAN"
    if k in (45, 48): return "KABUT"
    if 51 <= k <= 57: return "GERIMIS"
    if 61 <= k <= 67 or 80 <= k <= 82: return "HUJAN"
    if 71 <= k <= 77 or k in (85, 86): return "SALJU"
    if k >= 95: return "BADAI_PETIR"
    return "LAINNYA"


KATEGORI_CUACA = ["CERAH", "BERAWAN", "KABUT", "GERIMIS", "HUJAN", "SALJU", "BADAI_PETIR"]
PERIODE = {**{j: "DINI_HARI" for j in range(0, 6)}, **{j: "PAGI" for j in range(6, 11)}, **{j: "SIANG" for j in range(11, 15)},
           **{j: "SORE" for j in range(15, 19)}, **{j: "MALAM" for j in range(19, 24)}}


def standarisasi(crash, cuaca):
    n = len(crash)
    for kolom in ["suhu_c", "kecepatan_angin_kmh"]:                          # S2 min-max
        mn, mx = cuaca[kolom].min(), cuaca[kolom].max()
        cuaca[f"{kolom.rsplit('_', 1)[0]}_norm"] = (cuaca[kolom] - mn) / (mx - mn)
    x = np.log1p(crash["jeda_lapor_jam_cap"])                               # S2 z-score
    crash["jeda_lapor_norm"] = (x - x.mean()) / x.std()
    catat("4b", "S2 normalisasi", n, n, 3, "min-max: suhu_c, kecepatan_angin_kmh; z-score: log1p(jeda_lapor_jam_cap)")

    crash["tingkat_keparahan"] = crash["most_severe_injury"].map(PETA_KEPARAHAN).fillna("TIDAK DIKETAHUI")   # S3 ordinal
    crash["tingkat_keparahan_kode"] = crash["tingkat_keparahan"].map(KODE_KEPARAHAN).astype("Int64")
    crash["kategori_kerusakan"] = crash["damage"].map(PETA_KERUSAKAN).fillna("TIDAK DIKETAHUI")
    crash["skala_kerusakan"] = crash["kategori_kerusakan"].map(SKALA_KERUSAKAN).astype("Int64")
    crash["jam"] = crash["waktu_kejadian_lokal"].dt.hour
    crash["periode_waktu"] = crash["jam"].map(PERIODE)
    for p in ["DINI_HARI", "PAGI", "SIANG", "SORE", "MALAM"]:                 # S3 one-hot
        crash[f"periode_{p.lower()}"] = (crash["periode_waktu"] == p).astype("int16")
    cuaca["kategori_cuaca_api"] = cuaca["kode_cuaca_wmo"].map(kategori_wmo)
    for k in KATEGORI_CUACA:
        cuaca[f"cuaca_{k.lower()}"] = (cuaca["kategori_cuaca_api"] == k).astype("int16")
    frek = crash["nama_jalan"].map(crash["nama_jalan"].value_counts(normalize=True))   # S3 frequency encoding
    crash["nama_jalan_frekuensi"] = frek.where(crash["nama_jalan"] != "TIDAK DIKETAHUI", 0.0).round(6)
    catat("4b", "S3 encoding", n, n, 16,
          "ordinal: keparahan, kerusakan; one-hot: periode_waktu (5), kategori_cuaca_api (7); frequency: nama_jalan")
    return crash, cuaca


BURUK_LAPORAN = {"RAIN", "SNOW", "FREEZING RAIN/DRIZZLE", "SLEET/HAIL", "FOG/SMOKE/HAZE", "BLOWING SNOW",
                 "SEVERE CROSS WIND GATE", "BLOWING SAND, SOIL, DIRT"}
PRESIPITASI_LAPORAN = {"RAIN", "SNOW", "FREEZING RAIN/DRIZZLE", "SLEET/HAIL", "BLOWING SNOW"}
KERING_LAPORAN = {"CLEAR", "CLOUDY/OVERCAST"}


def flag(s, ya, tidak):
    # True / False / NULL (kategori di luar kedua himpunan, misalnya UNKNOWN)
    hasil = pd.Series(pd.NA, index=s.index, dtype="boolean")
    hasil[s.isin(ya)] = True
    hasil[s.isin(tidak)] = False
    return hasil


def kecelakaan_sebelumnya(df, hari=30):
    # jumlah kecelakaan di jalan yang sama dalam [t - hari, t), dihitung per jalan dengan pencarian biner
    t = df["waktu_kejadian_lokal"].to_numpy(dtype="datetime64[ns]")
    hasil = np.zeros(len(df), dtype="int64")
    for nama, posisi in df.groupby("nama_jalan").indices.items():
        if nama == "TIDAK DIKETAHUI":
            continue
        urut = posisi[np.argsort(t[posisi], kind="stable")]
        tt = t[urut]
        hasil[urut] = np.searchsorted(tt, tt, "left") - np.searchsorted(tt, tt - np.timedelta64(hari, "D"), "left")
    return hasil


def enrichment(crash, cuaca):
    w = crash["waktu_kejadian_lokal"]
    crash["tanggal_key"] = (w.dt.year * 10000 + w.dt.month * 100 + w.dt.day).astype("int64")
    crash["hari"] = w.dt.dayofweek
    crash["akhir_pekan"] = crash["hari"] >= 5
    crash["jam_sibuk"] = (crash["hari"] < 5) & crash["jam"].isin([7, 8, 9, 16, 17, 18])
    crash["periode_lengkap"] = w.dt.year.between(*TAHUN_LENGKAP)
    crash["kecelakaan_berat"] = flag(crash["tingkat_keparahan"], {"FATAL", "CEDERA BERAT"}, {"CEDERA RINGAN", "TANPA CEDERA"})
    crash["rasio_cedera_per_kendaraan"] = (crash["cedera_total"] / crash["jumlah_kendaraan"].where(crash["jumlah_kendaraan"] > 0)).round(3)
    crash["kecelakaan_jalan_30h"] = kecelakaan_sebelumnya(crash)
    crash["kondisi_gelap"] = flag(crash["pencahayaan"], {"DARKNESS", "DARKNESS, LIGHTED ROAD", "DAWN", "DUSK"}, {"DAYLIGHT"})
    crash["jalan_licin"] = flag(crash["permukaan_jalan"], {"WET", "SNOW OR SLUSH", "ICE", "SAND, MUD, DIRT"}, {"DRY"})
    crash["cuaca_buruk_laporan"] = flag(crash["cuaca_laporan"], BURUK_LAPORAN, KERING_LAPORAN)
    crash["ada_cacat_jalan"] = flag(crash["cacat_jalan"], {"RUT, HOLES", "WORN SURFACE", "SHOULDER DEFECT", "DEBRIS ON ROADWAY"}, {"NO DEFECTS"})

    cuaca["cuaca_key"] = cuaca["waktu_utc"].dt.strftime("%Y%m%d%H").astype("int64")
    cuaca["ada_presipitasi"] = cuaca["presipitasi_mm"] >= 0.1
    cuaca["suhu_beku"] = cuaca["suhu_c"] <= 0
    cuaca["angin_kencang"] = cuaca["embusan_angin_kmh"] >= 50

    crash["jam_utc"] = crash["waktu_kejadian_utc"].dt.floor("h")                 # JOIN: jam UTC -> jam cuaca
    gabung = crash.merge(cuaca[["waktu_utc", "cuaca_key", "ada_presipitasi"]], left_on="jam_utc", right_on="waktu_utc",
                         how="left", validate="many_to_one")
    lapor_presip = flag(gabung["cuaca_laporan"], PRESIPITASI_LAPORAN, KERING_LAPORAN)
    gabung["cuaca_laporan_sesuai"] = (lapor_presip == gabung["ada_presipitasi"].astype("boolean"))
    gabung["cuaca_key"] = gabung["cuaca_key"].astype("Int64")
    cocok = int(gabung["cuaca_key"].notna().sum())
    catat("4c", "LEFT JOIN kecelakaan-cuaca (jam UTC)", len(crash), len(gabung), len(gabung) - cocok,
          f"{cocok:,} cocok, {len(gabung) - cocok:,} tanpa cuaca; jumlah baris tetap karena relasi many-to-one")
    catat("4c", "fitur baru", len(gabung), len(gabung), 12, "waktu, rasio, agregasi 30 hari, cuaca terukur, lintas sumber")
    return gabung.drop(columns=["waktu_utc", "ada_presipitasi"]), cuaca


def buat_kunci(df, kolom):
    gabung = df[kolom[0]].astype(str).str.cat([df[k].astype(str) for k in kolom[1:]], sep="|")
    kamus = {s: hashlib.md5(s.encode()).hexdigest()[:12] for s in gabung.unique()}
    return gabung.map(kamus)


KOLOM_KONDISI = ["cuaca_laporan", "pencahayaan", "permukaan_jalan", "cacat_jalan", "alat_pengendali"]
KOLOM_JENIS = ["jenis_tabrakan_pertama", "tipe_kecelakaan", "tipe_jalur"]
FLAG_CUACA = {f"cuaca_{k.lower()}": "int16" for k in KATEGORI_CUACA}
SKEMA = {
    "dim_tanggal": {"tanggal_key": "int32", "tanggal": "datetime64[ns]", "tahun": "int16", "kuartal": "int16", "bulan": "int16",
                    "nama_bulan": "str", "hari": "int16", "nama_hari": "str", "akhir_pekan": "bool", "periode_lengkap": "bool"},
    "dim_cuaca": {"cuaca_key": "int64", "waktu_utc": "datetime64[ns]", "suhu_c": "float64", "kelembapan_pct": "float64",
                  "suhu_terasa_c": "float64", "presipitasi_mm": "float64", "hujan_mm": "float64", "salju_cm": "float64",
                  "kode_cuaca_wmo": "int16", "kategori_cuaca_api": "str", "tutupan_awan_pct": "float64", "tekanan_hpa": "float64",
                  "kecepatan_angin_kmh": "float64", "embusan_angin_kmh": "float64", "siang": "bool", "ada_presipitasi": "bool",
                  "suhu_beku": "bool", "angin_kencang": "bool", "suhu_norm": "float64", "kecepatan_angin_norm": "float64",
                  "suhu_outlier": "bool", "angin_outlier": "bool", **FLAG_CUACA},
    "dim_kondisi": {"kondisi_key": "str", **{k: "str" for k in KOLOM_KONDISI}, "cuaca_buruk_laporan": "boolean",
                    "kondisi_gelap": "boolean", "jalan_licin": "boolean", "ada_cacat_jalan": "boolean"},
    "dim_jenis_kecelakaan": {"jenis_key": "str", **{k: "str" for k in KOLOM_JENIS}},
    "fact_kecelakaan": {
        "crash_record_id": "str", "tanggal_key": "int32", "cuaca_key": "Int64", "kondisi_key": "str", "jenis_key": "str",
        "waktu_kejadian_utc": "datetime64[ns]", "waktu_lapor_utc": "datetime64[ns]", "waktu_kejadian_lokal": "datetime64[ns]",
        "waktu_ambigu_dst": "bool", "jam": "int16", "periode_waktu": "str",
        **{f"periode_{p}": "int16" for p in ["dini_hari", "pagi", "siang", "sore", "malam"]},
        "jam_sibuk": "bool", "jeda_lapor_jam": "float64", "jeda_lapor_jam_cap": "float64", "jeda_lapor_outlier": "bool",
        "jeda_lapor_norm": "float64", "batas_kecepatan": "float64", "batas_kecepatan_imputasi": "bool",
        "jumlah_kendaraan": "Int16", "jumlah_kendaraan_outlier": "bool", "cedera_total": "Int16", "cedera_fatal": "Int16",
        "cedera_berat": "Int16", "data_cedera_lengkap": "bool", "tingkat_keparahan": "str", "tingkat_keparahan_kode": "Int16",
        "kecelakaan_berat": "boolean", "rasio_cedera_per_kendaraan": "float64", "kategori_kerusakan": "str",
        "skala_kerusakan": "Int16", "penyebab_utama": "str", "tabrak_lari": "bool", "nama_jalan": "str",
        "nama_jalan_frekuensi": "float64", "arah_jalan": "str", "beat": "Int16", "latitude": "float64", "longitude": "float64",
        "lokasi_tersedia": "bool", "indikasi_laporan_ganda": "bool", "kecelakaan_jalan_30h": "int32",
        "cuaca_laporan_sesuai": "boolean", "_source_file": "str"},
}


def bentuk_tabel(data, cuaca):
    w = data["waktu_kejadian_lokal"]
    dim_tanggal = pd.DataFrame({"tanggal_key": data["tanggal_key"], "tanggal": w.dt.normalize(), "tahun": w.dt.year,
                                "kuartal": w.dt.quarter, "bulan": w.dt.month, "nama_bulan": w.dt.month.map(dict(enumerate(NAMA_BULAN, 1))),
                                "hari": data["hari"], "nama_hari": data["hari"].map(dict(enumerate(NAMA_HARI))),
                                "akhir_pekan": data["akhir_pekan"], "periode_lengkap": data["periode_lengkap"]}).drop_duplicates("tanggal_key")
    data["kondisi_key"] = buat_kunci(data, KOLOM_KONDISI)
    data["jenis_key"] = buat_kunci(data, KOLOM_JENIS)
    dim_kondisi = data[["kondisi_key"] + KOLOM_KONDISI + ["cuaca_buruk_laporan", "kondisi_gelap", "jalan_licin", "ada_cacat_jalan"]].drop_duplicates("kondisi_key")
    dim_jenis = data[["jenis_key"] + KOLOM_JENIS].drop_duplicates("jenis_key")
    tabel = {"dim_tanggal": dim_tanggal, "dim_cuaca": cuaca, "dim_kondisi": dim_kondisi, "dim_jenis_kecelakaan": dim_jenis,
             "fact_kecelakaan": data}
    for nama, skema in SKEMA.items():                                    # S4 konsistensi tipe data
        df = tabel[nama][list(skema)].copy()
        for k, tipe in skema.items():
            if tipe in ("str", "bool") and df[k].isna().any():
                raise ValueError(f"{nama}.{k} bertipe {tipe} tetapi masih ada NULL")
            df[k] = df[k].astype(tipe)
        tabel[nama] = df.sort_values(list(skema)[0]).reset_index(drop=True)
    catat("4b", "S4 konsistensi tipe data", len(data), len(tabel["fact_kecelakaan"]), sum(len(s) for s in SKEMA.values()),
          "ID teks, nominal numerik, tanggal datetime, indikator boolean (kamus SKEMA)")
    return tabel
