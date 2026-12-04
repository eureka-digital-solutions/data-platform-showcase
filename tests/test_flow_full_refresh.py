from src.extraction.database import get_source_engine, get_dwh_engine
from src.extraction.extractors import extract_full_load
from src.loading.loaders import upsert_data, get_target_columns
import logging

logging.basicConfig(level=logging.INFO)


def prueba_carga_total():
    print("🚀 INICIANDO PRUEBA DE FULL LOAD (Tabla Maestra)")

    # --- PARÁMETROS SEGÚN TU SOLICITUD ---
    EMPRESA = "ALPER"
    TABLA_ORIGEN = "Cliente"

    SCHEMA_DESTINO = "testing"
    TABLA_DESTINO = "cliente"  # Minúsculas en Postgres

    PK_COLUMNS = ["clienteid"]  # Para el Upsert
    # -------------------------------------

    try:
        # 1. Conexiones
        engine_source = get_source_engine(EMPRESA)
        engine_target = get_dwh_engine()

        # 2. Schema Enforcement
        print(f"\n1️⃣  Leyendo esquema de destino '{SCHEMA_DESTINO}.{TABLA_DESTINO}'...")
        cols_destino = get_target_columns(engine_target, SCHEMA_DESTINO, TABLA_DESTINO)

        if not cols_destino:
            print("❌ ERROR: La tabla destino no existe.")
            return

        # 3. Extracción Total
        print(f"\n2️⃣  Descargando TODOS los clientes...")
        # Usamos extract_full_load en lugar de extract_incremental
        generador = extract_full_load(
            engine=engine_source,
            table_name=TABLA_ORIGEN,
            batch_size=1000,  # Lotes de 1000
            columns_to_select=cols_destino,
            sorting_cols=PK_COLUMNS
        )

        # 4. Carga
        total_procesado = 0
        for i, df_lote in enumerate(generador):
            print(f"   ⚡ Insertando Lote #{i + 1} ({len(df_lote)} filas)...")

            upsert_data(
                engine=engine_target,
                df=df_lote,
                schema=SCHEMA_DESTINO,
                table_name=TABLA_DESTINO,
                conflict_columns=PK_COLUMNS
            )
            total_procesado += len(df_lote)

        print(f"\n🎉 ¡PRUEBA EXITOSA! Se sincronizaron {total_procesado} Clientes.")
        print("   Validación esperada: ~1541 registros.")

    except Exception as e:
        print(f"\n❌ FALLO: {e}")


if __name__ == "__main__":
    prueba_carga_total()