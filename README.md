# Antisipasi Kecelakaan Lalu Lintas Chicago dengan Data Cuaca Terukur

Tugas Besar Big Data Ganjil 2026/2027 · **Kelompok 15** · Farrel Erza Farandi (101032330169)
Topik nomor 3: Analitik Transportasi dan Mobilitas Perkotaan

Proyek ini membangun dua pipeline Big Data atas data kecelakaan lalu lintas Kota Chicago (file CSV, 794.956 kejadian) dan data cuaca historis per jam (API Open-Meteo, JSON):

- **ETL**: data dibersihkan dan diperkaya di Python (pandas), lalu dimuat ke PostgreSQL sebagai star schema.
- **ELT**: data mentah dimuat dulu ke PostgreSQL (schema `raw`), lalu seluruh transformasi dikerjakan dengan SQL (`staging` → `mart`).

Hasilnya disajikan di dashboard Looker Studio yang terhubung langsung ke warehouse, dan kedua pipeline dibandingkan lewat eksperimen berulang.

![Arsitektur sistem](docs/arsitektur_sistem.png)

## Struktur repository

```
tubes-bigdata/
├── README.md                 cara menjalankan dari awal (berkas ini)
├── requirements.txt
├── .env.example              contoh string koneksi (salin ke .env, jangan di-commit)
├── config.py                 lokasi file, koneksi database, log, pemantau memori
├── sumber.py                 akses sistem sumber: file ekspor CSV dan API cuaca (retry, rate limit)
├── etl/
│   ├── extract.py            extract_etl_source1(), extract_etl_source2()
│   ├── transform.py          cleaning, standarisasi, enrichment, star schema (pandas)
│   ├── validate.py           6 aturan validasi, hasil PASS/FAIL
│   ├── load.py               DDL, COPY per chunk, upsert idempoten, 10 query analitik
│   └── pipeline.py           python -m etl.pipeline
├── elt/
│   ├── extract_load.py       COPY ke raw.crashes, JSON ke raw.weather_json (JSONB), meta.load_log
│   ├── transform.py          menjalankan sql/elt/01..04 berurutan, meta.transform_log
│   ├── validate.py           menjalankan sql/elt/05_validasi.sql, meta.validasi
│   └── pipeline.py           python -m elt.pipeline
├── sql/
│   ├── ddl_etl.sql
│   ├── analytics_queries.sql
│   └── elt/00_schema.sql ... 05_validasi.sql
├── notebooks/
│   ├── 01_ETL_Pipeline.ipynb            Bagian I (penjelasan + kode + hasil)
│   ├── 02_ELT_Pipeline.ipynb            Bagian II
│   └── 03_Eksperimen_ETL_vs_ELT.ipynb   Bagian IV
├── data/                     tidak di-commit (lihat data/README.md)
├── logs/                     log extract/transform/load, hasil validasi, hasil eksperimen
├── dashboard/                tautan dashboard Looker Studio
└── docs/                     diagram arsitektur, ERD, data dictionary, grafik, panduan dashboard
```

Kode fungsi di notebook sama persis dengan modul `.py` (keduanya dibuat dari sumber yang sama), sehingga notebook bisa dibaca sebagai penjelasan dan modul bisa dijalankan dari terminal.

## Kebutuhan

- Python 3.10 atau lebih baru.
- Dua database PostgreSQL. Disarankan dua proyek **Neon** gratis (https://neon.com): satu untuk ETL dan satu untuk ELT. Paket gratis Neon dibatasi 1 GB per proyek; ukuran hasil di uji coba kami sekitar 0,55 GB untuk ETL dan 0,9 GB untuk ELT, jadi keduanya tidak muat dalam satu proyek.
- Dataset kecelakaan (±431 MB, tidak di-commit karena lebih dari 100 MB), lihat `data/README.md`.

## Menjalankan di Google Colab (disarankan)

1. **Clone repo ke Google Drive** (sekali saja). Di sel Colab:
   ```
   from google.colab import drive; drive.mount('/content/drive')
   %cd /content/drive/MyDrive
   !git clone https://github.com/<akun>/tubes-bigdata.git
   ```
2. **Letakkan dataset** di `MyDrive/Chicago Traffic Crashes/Traffic_Crashes_-_Crashes.csv`.
3. **Buat dua proyek Neon**, salin string koneksinya (tombol *Connect*), lalu simpan di **Colab Secrets** (ikon kunci di panel kiri) dengan nama `DW_URL_ETL` dan `DW_URL_ELT`. Format bawaan Neon (`postgresql://...?sslmode=require`) bisa langsung dipakai.
4. Jalankan berurutan: `notebooks/01_ETL_Pipeline.ipynb` → `02_ELT_Pipeline.ipynb` → `03_Eksperimen_ETL_vs_ELT.ipynb` (*Runtime → Run all*).
   - Notebook 01 sekitar 5 menit (ditambah waktu kirim data ke Neon).
   - Notebook 02 sekitar 6–10 menit.
   - Notebook 03 sekitar 40–60 menit: memasang PostgreSQL di mesin Colab lalu menjalankan 24 run. Jika sesi terputus, jalankan ulang; run yang sudah selesai dilewati.

## Menjalankan di komputer lokal

```
pip install -r requirements.txt
cp .env.example .env          # isi DW_URL_ETL dan DW_URL_ELT
python -c "from config import *; from sumber import siapkan_sistem_sumber; siapkan_sistem_sumber(CSV_ASLI, SISTEM_SUMBER)"
python -m etl.pipeline        # ETL end-to-end -> logs/etl_metrics.json
python -m elt.pipeline        # ELT end-to-end -> logs/elt_metrics.json
```

Untuk eksperimen lokal, isi `URL_EKSPERIMEN` di `.env` dengan server PostgreSQL lokal, lalu jalankan notebook 03.

## Catatan API cuaca

API gratis Open-Meteo membatasi jumlah permintaan per hari. Satu kali extract mengambil 12 permintaan (satu per tahun). Jika kuota habis, API menjawab HTTP 429 dan pipeline berhenti dengan pesan yang jelas. Respons yang sudah diambil hari itu disimpan di `data/raw/weather/<tanggal>/` dan dipakai ulang otomatis. Sebagai cadangan, `CACHE_API_DIR` bisa diarahkan ke folder berisi respons JSON yang pernah diambil.

## Hasil utama

| | ETL | ELT |
|---|---|---|
| Baris tabel fakta | 794.956 | 794.956 |
| Validasi | 42/42 PASS (setelah perbaikan) | 28/28 PASS |
| Tabel | `public.fact_kecelakaan` + 4 dimensi | `mart.*` + `agg_bulanan`, `agg_jalan`, `agg_hari_jam`, `v_dashboard` |

Angka waktu, memori, dan penyimpanan ada di `logs/eksperimen_tabel_metrik.csv` dan notebook 03.

## Dashboard

Tautan dan panduan: `dashboard/README.md` dan `docs/panduan_dashboard_looker_studio.md`. Sumber datanya mart ELT.

## Sumber data dan lisensi

- *Traffic Crashes – Crashes*, City of Chicago Data Portal, snapshot via Kaggle. Lisensi: Chicago Data Portal Terms of Use.
- *Historical Weather API*, Open-Meteo (https://open-meteo.com). Lisensi data: CC BY 4.0.

## Pengakuan alat bantu

Sesuai ketentuan akademik tugas besar: sebagian kode dan teks penjelasan disusun dengan bantuan asisten AI (Claude, Anthropic), lalu dijalankan, diperiksa, dan dipahami oleh anggota kelompok. Library yang dipakai tercantum di `requirements.txt`.
