"""Teshis: veritabani kapaliyken baglanti denemesi ne kadar suruyor?

Sifre kodda YOK: PGPASSWORD ortam degiskeninden gelir (libpq otomatik okur).
"""
import sys
import time

import psycopg

DSN = "host=localhost port=5432 dbname=smart_energy user=energy_app"
extra = sys.argv[1] if len(sys.argv) > 1 else ""

start = time.monotonic()
try:
    psycopg.connect(DSN + " " + extra).close()
    print("BAGLANDI")
except psycopg.OperationalError as e:
    print("HATA:", str(e).strip().splitlines()[0])
print(f"Sure: {time.monotonic() - start:.1f} sn")