"""ETL - integrasi Extract -> Transform -> Validasi -> Load, dengan metrik waktu dan memori.

Jalankan dari folder repo:  python -m etl.pipeline --db postgresql+psycopg2://... --metrik logs/etl_metrics.json
Dibuat otomatis dari notebooks/01_ETL_Pipeline.ipynb (blok kode yang sama).
"""
import argparse
import json
import threading
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
import psutil

from config import DW_URL_ETL, LOG_DIR, PERIODE_CUACA, RAW_DIR, SISTEM_SUMBER, PemantauMemori, siapkan_logger, url_aman
from etl.extract import extract_etl_source1, extract_etl_source2
from etl.load import buat_engine, load_dw, siapkan_dw, ukuran_tabel
from etl.transform import (LOG_TRANSFORM, bentuk_tabel, bersihkan_crash, bersihkan_cuaca, enrichment,
                           periode_cuaca, standarisasi, tangani_outlier)
from etl.validate import validasi

log = siapkan_logger(LOG_DIR / "etl_pipeline.log")


def run_etl_pipeline(folder_sumber=SISTEM_SUMBER, db_url=DW_URL_ETL, bersih=True, file_metrik=None):
    run_id = datetime.now().strftime("ETL_%Y%m%d_%H%M%S")
    metrik = {"run_id": run_id, "pipeline": "ETL", "db": url_aman(db_url), "tahap": {}}
    t_awal = time.perf_counter()
    LOG_TRANSFORM.clear()
    log.info("=" * 80)
    log.info("ETL PIPELINE DIMULAI | run_id = %s | target: %s", run_id, url_aman(db_url))

    def ukur(nama, fungsi):
        log.info("[%s] dimulai", nama.upper())
        t0 = time.perf_counter()
        with PemantauMemori() as m:
            hasil = fungsi()
        metrik["tahap"][nama] = {"durasi_detik": round(time.perf_counter() - t0, 2), "memori_puncak_mb": round(m.puncak / 1e6, 1)}
        log.info("[%s] selesai %.2f dtk | memori puncak %.0f MB", nama.upper(), *metrik["tahap"][nama].values())
        return hasil

    c_raw = ukur("extract_source1", lambda: extract_etl_source1(folder_sumber))
    periode = PERIODE_CUACA or periode_cuaca(c_raw, penyangga_hari=1)          # penyangga 1 hari: perbaikan bagian 5
    w_raw = ukur("extract_source2", lambda: extract_etl_source2(*periode))

    def transform():
        c = bersihkan_crash(c_raw)
        w = bersihkan_cuaca(w_raw)
        tangani_outlier(c, w)
        c, w = standarisasi(c, w)
        d, w = enrichment(c, w)
        return bentuk_tabel(d, w)
    tbl = ukur("transform", transform)
    pd.DataFrame(LOG_TRANSFORM).to_csv(LOG_DIR / f"transform_log_{run_id}.csv", index=False)

    hv = ukur("validasi", lambda: validasi(tbl, c_raw))
    hv.to_csv(LOG_DIR / f"validasi_{run_id}.csv", index=False)
    if (hv["status"] == "FAIL").any():
        log.error("[VALIDASI] %d aturan FAIL -> Load dibatalkan", int((hv["status"] == "FAIL").sum()))
        raise RuntimeError("validasi gagal")
    log.info("[VALIDASI] %d/%d pemeriksaan PASS", len(hv), len(hv))

    engine = buat_engine(db_url)
    ll = ukur("load", lambda: (siapkan_dw(engine, bersih=bersih), load_dw(engine, tbl, run_id))[1])
    ukuran = ukuran_tabel(engine, list(tbl))
    engine.dispose()
    metrik.update({"durasi_total_detik": round(time.perf_counter() - t_awal, 2), "status": "SUCCESS",
                   "memori_puncak_mb": max(t["memori_puncak_mb"] for t in metrik["tahap"].values()),
                   "baris_extract": {"source1": len(c_raw), "source2": len(w_raw)}, "baris_fact": len(tbl["fact_kecelakaan"]),
                   "validasi_pass": int((hv["status"] == "PASS").sum()), "validasi_total": len(hv),
                   "ukuran_tabel_mb": ukuran, "ukuran_dw_mb": round(sum(ukuran.values()), 1),
                   "ukuran_raw_mb": round(sum(f.stat().st_size for f in RAW_DIR.rglob("*") if f.is_file()) / 1e6, 1)})
    file_metrik = Path(file_metrik or LOG_DIR / "etl_metrics.json")
    file_metrik.write_text(json.dumps(metrik, indent=2, default=str), encoding="utf-8")
    log.info("ETL PIPELINE SELESAI | SUCCESS | %.1f dtk", metrik["durasi_total_detik"])
    return metrik, tbl, hv, ll


def main():
    p = argparse.ArgumentParser(description="Jalankan pipeline ETL end-to-end")
    p.add_argument("--sumber", default=str(SISTEM_SUMBER), help="folder file ekspor kecelakaan")
    p.add_argument("--db", default=DW_URL_ETL, help="URL SQLAlchemy PostgreSQL")
    p.add_argument("--metrik", default=None, help="file JSON metrik")
    a = p.parse_args()
    run_etl_pipeline(a.sumber, a.db, bersih=True, file_metrik=a.metrik)


if __name__ == "__main__":
    main()
