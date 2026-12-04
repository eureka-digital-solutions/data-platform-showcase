import os
import sys
sys.path.append("/home/sebqu/data_platform")
from src.extraction.database import get_dwh_engine
from sqlalchemy import text

e = get_dwh_engine()
with e.connect() as conn:
    r_nov = conn.execute(text("""
        SELECT a.fecha, a.maestro_id, m.nombre_display, a.consumo_real_lts, a.prod_kg_real,
               a.is_leche_outlier, a.is_crema_outlier
        FROM dwh_galan.vw_rendimiento_diario a
        LEFT JOIN dwh_galan.vw_master_produccion_sp m ON a.maestro_id::text = m.maestro_id::text
        WHERE a.fecha >= '2026-11-01'::date
          AND a.maestro_id IS NOT NULL AND a.maestro_id::text <> '214'
        ORDER BY a.fecha, m.nombre_display;
    """)).fetchall()
    print("Registros de Noviembre 2026 en Producción:", len(r_nov))
    for x in r_nov[:10]:
        print(x)
