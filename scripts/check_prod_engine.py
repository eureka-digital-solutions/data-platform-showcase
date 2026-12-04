import os
import sys
sys.path.append("/home/sebqu/data_platform")
from src.extraction.database import get_dwh_engine
from sqlalchemy import text

e = get_dwh_engine()
print("Host conectado:", e.url.host)
with e.connect() as conn:
    r = conn.execute(text("SELECT alerta_id, user_id, is_active FROM dwh_galan.cfg_suscripciones WHERE is_active = true")).fetchall()
    print("Suscripciones activas:", r)
