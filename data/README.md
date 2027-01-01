# Data

Folder ini tidak di-commit karena ukurannya lebih dari 100 MB.

| Folder | Isi | Cara mengisi |
|---|---|---|
| `source/` | `Traffic_Crashes_-_Crashes.csv` (±431 MB) dan `crashes_export/` (3 file ekspor hasil simulasi sistem sumber) | unduh CSV dari Kaggle "Chicago Traffic Crashes" atau City of Chicago Data Portal (*Traffic Crashes - Crashes*, ekspor CSV); `crashes_export/` dibuat otomatis oleh notebook 01 |
| `raw/` | data mentah hasil extract: `crashes/<tanggal>/` dan `weather/<tanggal>/` | dibuat oleh `extract_etl_source1()` dan `extract_etl_source2()` |
| `processed/` | (tidak dipakai; hasil transform ETL langsung dimuat ke warehouse) | |
| `eksperimen/` | sampel 25/50/75% dan folder kerja setiap run eksperimen | dibuat oleh notebook 03 |

Di Colab, CSV cukup diletakkan di `MyDrive/Chicago Traffic Crashes/`.
