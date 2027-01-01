"""ELT - Validasi: enam aturan kualitas data sebagai query SQL terhadap mart (sql/elt/05_validasi.sql).

Dibuat otomatis dari notebooks/02_ELT_Pipeline.ipynb (blok kode yang sama).
"""
import logging
import time

import numpy as np
import pandas as pd
from sqlalchemy import text

from config import SQL_DIR, tulis_log

log = logging.getLogger("tubes")


def validasi_elt(engine, run_id):
    t0 = time.perf_counter()
    with engine.connect() as con:
        hasil = pd.read_sql(text((SQL_DIR / "elt" / "05_validasi.sql").read_text(encoding="utf-8")), con)
    hasil["pelanggaran"] = hasil["pelanggaran"].fillna(0).astype(int)
    hasil["status"] = np.where(hasil["pelanggaran"] == 0, "PASS", "FAIL")
    hasil = hasil[["aturan", "pemeriksaan", "pelanggaran", "status", "keterangan"]]
    with engine.begin() as con:
        con.execute(text("INSERT INTO meta.validasi (run_id, aturan, pemeriksaan, pelanggaran, status, keterangan) "
                         "VALUES (:r, :a, :p, :n, :s, :k)"),
                    [{"r": run_id, "a": x.aturan, "p": x.pemeriksaan, "n": int(x.pelanggaran), "s": x.status, "k": x.keterangan}
                     for x in hasil.itertuples()])
    durasi = time.perf_counter() - t0
    tulis_log("ELT", "validate", "05_validasi.sql", "SQL", len(hasil), hasil.shape[1], 0, durasi,
              "SUCCESS" if (hasil["status"] == "PASS").all() else "FAILED",
              f"{(hasil['status'] == 'PASS').sum()}/{len(hasil)} PASS")
    log.info("[VALIDASI SQL] %d/%d pemeriksaan PASS | %.2f dtk", (hasil["status"] == "PASS").sum(), len(hasil), durasi)
    return hasil
