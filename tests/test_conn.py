from src.extraction.database import get_source_engine, get_dwh_engine
from sqlalchemy import text

def probar_conexiones():
    print("🔬 Iniciando diagnóstico de conectividad...\n")

    # 1. Prueba ALPER
    try:
        print("Intentando conectar a ALPER...")
        engine_alper = get_source_engine("ALPER")
        with engine_alper.connect() as conn:
            # Ejecutamos una consulta trivial
            result = conn.execute(text("SELECT 1 as test")).scalar()
            print(f"   ✅ ALPER responde: {result}")
    except Exception as e:
        print(f"   ❌ Falló ALPER: {e}")

    # 2. Prueba DWH (Postgres)
    try:
        print("\nIntentando conectar a DWH (Postgres)...")
        engine_pg = get_dwh_engine()
        with engine_pg.connect() as conn:
            result = conn.execute(text("SELECT 1 as test")).scalar()
            print(f"   ✅ DWH responde: {result}")
    except Exception as e:
        print(f"   ❌ Falló DWH: {e}")

if __name__ == "__main__":
    probar_conexiones()