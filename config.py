"""Konfigurasi bersama pipeline ETL dan ELT: lokasi file, koneksi database, dan log."""
import csv
import logging
import os
import re
import sys
import threading
import time
from datetime import date, datetime
from pathlib import Path

ROOT = Path(os.getenv("TUBES_ROOT", Path(__file__).resolve().parent))
try:                                    # kredensial dibaca dari .env (tidak ikut di-commit)
    from dotenv import load_dotenv
    load_dotenv(ROOT / ".env", override=False)
except ImportError:
    pass

# ---- lokasi file ----------------------------------------------------------------
CSV_ASLI = Path(os.getenv("CSV_ASLI", ROOT / "data" / "source" / "Traffic_Crashes_-_Crashes.csv"))
SISTEM_SUMBER = Path(os.getenv("SISTEM_SUMBER", ROOT / "data" / "source" / "crashes_export"))
RAW_DIR = Path(os.getenv("RAW_DIR", ROOT / "data" / "raw"))     # data/raw/<sumber>/<tanggal_ekstraksi>/
RAW_CRASH, RAW_CUACA = RAW_DIR / "crashes", RAW_DIR / "weather"
PROCESSED_DIR = ROOT / "data" / "processed"
LOG_DIR = Path(os.getenv("LOG_DIR", ROOT / "logs"))
SQL_DIR, DOCS_DIR = ROOT / "sql", ROOT / "docs"
for _p in [RAW_CRASH, RAW_CUACA, PROCESSED_DIR, LOG_DIR, SQL_DIR / "elt", DOCS_DIR]:
    _p.mkdir(parents=True, exist_ok=True)

# ---- data warehouse (PostgreSQL) -------------------------------------------------
def normalisasi_url(url):
    """Terima string koneksi Neon apa adanya (postgresql://...) dan pakai driver psycopg2."""
    return re.sub(r"^postgres(ql)?://", "postgresql+psycopg2://", url.strip()) if url else url


DW_URL_ETL = normalisasi_url(os.getenv("DW_URL_ETL", "postgresql+psycopg2://postgres@localhost:5432/tubes"))
DW_URL_ELT = normalisasi_url(os.getenv("DW_URL_ELT", DW_URL_ETL))
TANGGAL_INGEST = os.getenv("TANGGAL_INGEST", date.today().isoformat())
# cadangan opsional: folder berisi respons API yang pernah diambil (dipakai jika kuota harian Open-Meteo habis)
CACHE_API_DIR = Path(os.environ["CACHE_API_DIR"]) if os.getenv("CACHE_API_DIR") else None
# opsional untuk eksperimen: periode cuaca tetap "YYYY-MM-DD,YYYY-MM-DD" agar sumber 2 identik di semua ukuran sampel
PERIODE_CUACA = tuple(os.environ["PERIODE_CUACA"].split(",")) if os.getenv("PERIODE_CUACA") else None


def url_aman(url):
    """String koneksi tanpa password, untuk log dan tampilan."""
    return re.sub(r"://([^:/@]+):[^@]*@", r"://\1:***@", str(url))


# ---- log ------------------------------------------------------------------------
KOLOM_LOG = ["timestamp", "pipeline", "stage", "source", "format", "rows", "cols", "size_mb", "duration_s", "status", "message"]


def tulis_log(pipeline, stage, source, format, rows, cols, size_mb, duration_s, status="SUCCESS", message=""):
    """Tulis satu baris ke logs/pipeline_log.csv (format sama untuk ETL dan ELT)."""
    file = LOG_DIR / "pipeline_log.csv"
    baris = {"timestamp": datetime.now().isoformat(timespec="seconds"), "pipeline": pipeline, "stage": stage,
             "source": source, "format": format, "rows": rows, "cols": cols, "size_mb": round(float(size_mb), 2),
             "duration_s": round(float(duration_s), 2), "status": status, "message": message}
    baru = not file.exists()
    with open(file, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=KOLOM_LOG)
        if baru:
            w.writeheader()
        w.writerow(baris)
    return baris


def siapkan_logger(file_log=None):
    """Logger 'tubes': tampil di layar dan ditulis ke file (format waktu | level | pesan)."""
    logger = logging.getLogger("tubes")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    logger.propagate = False
    fmt = logging.Formatter("%(asctime)s | %(levelname)-5s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
    handlers = [logging.StreamHandler(sys.stdout)]
    if file_log:
        handlers.append(logging.FileHandler(file_log, encoding="utf-8"))
    for h in handlers:
        h.setFormatter(fmt)
        logger.addHandler(h)
    return logger


class PemantauMemori:
    """Memori puncak proses Python (RSS), diukur di thread terpisah setiap 0,1 detik."""

    def __init__(self):
        import psutil
        self.proses, self.puncak, self._jalan = psutil.Process(), 0, False

    def __enter__(self):
        self.puncak, self._jalan = self.proses.memory_info().rss, True
        threading.Thread(target=self._ukur, daemon=True).start()
        return self

    def _ukur(self):
        while self._jalan:
            self.puncak = max(self.puncak, self.proses.memory_info().rss)
            time.sleep(0.1)

    def __exit__(self, *_):
        self._jalan = False
        self.puncak = max(self.puncak, self.proses.memory_info().rss)
