"""ELT - integrasi Extract-Load -> Transform (SQL) -> Validasi, dengan metrik waktu, memori, dan penyimpanan.

Jalankan dari folder repo:  python -m elt.pipeline --db postgresql+psycopg2://... --metrik logs/elt_metrics.json
Dibuat otomatis dari notebooks/02_ELT_Pipeline.ipynb (blok kode yang sama).
"""
import argparse
import json
import time
from datetime import datetime
from pathlib import Path

from sqlalchemy import text

from config import DW_URL_ELT, LOG_DIR, SISTEM_SUMBER, PemantauMemori, siapkan_logger, url_aman
from elt.extract_load import buat_engine, extract_load_source1, extract_load_source2, siapkan_skema
from elt.transform import transform_elt
from elt.validate import validasi_elt

log = siapkan_logger(LOG_DIR / "elt_pipeline.log")


def statistik_db(engine):
    with engine.connect() as con:
        temp = con.execute(text("SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()")).scalar() or 0
        ukuran = dict(con.execute(text('''SELECT n.nspname, ROUND(SUM(pg_total_relation_size(c.oid)) / 1e6, 1)
                                          FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                                          WHERE n.nspname IN ('raw', 'staging', 'mart', 'meta') AND c.relkind IN ('r', 'm')
                                          GROUP BY n.nspname''')).fetchall())
    return temp, {k: float(v) for k, v in ukuran.items()}


def run_elt_pipeline(folder_sumber=SISTEM_SUMBER, db_url=DW_URL_ELT, bersih=True, file_metrik=None):
    run_id = datetime.now().strftime("ELT_%Y%m%d_%H%M%S")
    metrik = {"run_id": run_id, "pipeline": "ELT", "db": url_aman(db_url), "tahap": {}}
    t_awal = time.perf_counter()
    engine = buat_engine(db_url)
    log.info("=" * 80)
    log.info("ELT PIPELINE DIMULAI | run_id = %s | target: %s", run_id, url_aman(db_url))
    siapkan_skema(engine, bersih=bersih)
    temp_awal, _ = statistik_db(engine)

    def ukur(nama, fungsi):
        log.info("[%s] dimulai", nama.upper())
        t0 = time.perf_counter()
        with PemantauMemori() as m:
            hasil = fungsi()
        metrik["tahap"][nama] = {"durasi_detik": round(time.perf_counter() - t0, 2), "memori_puncak_mb": round(m.puncak / 1e6, 1)}
        log.info("[%s] selesai %.2f dtk | memori Python puncak %.0f MB", nama.upper(), *metrik["tahap"][nama].values())
        return hasil

    n_raw = ukur("extract_load_source1", lambda: extract_load_source1(engine, folder_sumber, run_id))
    n_cuaca = ukur("extract_load_source2", lambda: extract_load_source2(engine, run_id))
    skrip = ukur("transform", lambda: transform_elt(engine, run_id))
    hv = ukur("validasi", lambda: validasi_elt(engine, run_id))
    if (hv["status"] == "FAIL").any():
        log.error("[VALIDASI] %d aturan FAIL", int((hv["status"] == "FAIL").sum()))
        raise RuntimeError("validasi ELT gagal")
    temp_akhir, ukuran = statistik_db(engine)
    with engine.connect() as con:
        n_fact = con.execute(text("SELECT COUNT(*) FROM mart.fact_kecelakaan")).scalar()
    engine.dispose()
    metrik.update({"durasi_total_detik": round(time.perf_counter() - t_awal, 2), "status": "SUCCESS",
                   "memori_puncak_mb": max(t["memori_puncak_mb"] for t in metrik["tahap"].values()),
                   "durasi_skrip_sql": skrip, "temp_bytes_db_mb": round((temp_akhir - temp_awal) / 1e6, 1),
                   "baris_raw": {"crashes": n_raw, "weather_json_file": n_cuaca}, "baris_fact": n_fact,
                   "validasi_pass": int((hv["status"] == "PASS").sum()), "validasi_total": len(hv),
                   "ukuran_schema_mb": ukuran, "ukuran_dw_mb": round(sum(ukuran.values()), 1)})
    file_metrik = Path(file_metrik or LOG_DIR / "elt_metrics.json")
    file_metrik.write_text(json.dumps(metrik, indent=2, default=str), encoding="utf-8")
    log.info("ELT PIPELINE SELESAI | SUCCESS | %.1f dtk", metrik["durasi_total_detik"])
    return metrik, hv


def main():
    p = argparse.ArgumentParser(description="Jalankan pipeline ELT end-to-end")
    p.add_argument("--sumber", default=str(SISTEM_SUMBER), help="folder file ekspor kecelakaan")
    p.add_argument("--db", default=DW_URL_ELT, help="URL SQLAlchemy PostgreSQL")
    p.add_argument("--metrik", default=None, help="file JSON metrik")
    a = p.parse_args()
    run_elt_pipeline(a.sumber, a.db, bersih=True, file_metrik=a.metrik)


if __name__ == "__main__":
    main()
