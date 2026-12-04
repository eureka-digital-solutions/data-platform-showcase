import os
import sys
sys.path.append("/home/sebqu/data_platform")
from src.extraction.database import get_dwh_engine
from sqlalchemy import text

e = get_dwh_engine()
with e.connect() as conn:
    rows = conn.execute(text("SELECT alerta_id, query_extraccion FROM dwh_galan.cfg_alertas")).fetchall()
    for aid, q in rows:
        print(f"=== {aid} ===")
        print(q)
        res = conn.execute(text(q)).fetchall()
        print(f"Filas resultantes en Producción: {len(res)}")
        for r in res[:5]:
            print("  ", r)
