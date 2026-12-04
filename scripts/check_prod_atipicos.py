import os
import sys
sys.path.append("/home/sebqu/data_platform")
from src.extraction.database import get_dwh_engine
from sqlalchemy import text

e = get_dwh_engine()
with e.connect() as conn:
    r = conn.execute(text("SELECT MIN(fecha), MAX(fecha), COUNT(*) FROM dwh_galan.vw_rendimiento_diario")).fetchone()
    print("Rango vw_rendimiento_diario en Producción:", r)

    r_at = conn.execute(text("""
        SELECT COUNT(*) 
        FROM dwh_galan.vw_rendimiento_diario a
        WHERE (a.is_leche_outlier = 1 OR a.is_crema_outlier = 1)
          AND a.fecha >= '2026-10-01'::date
          AND a.maestro_id IS NOT NULL AND a.maestro_id::text <> '214'
    """)).fetchone()
    print("Atípicos en Producción (Octubre):", r_at[0])
