from datetime import datetime, timedelta
from src.extraction.database import get_source_engine, get_dwh_engine
from src.extraction.extractors import extract_incremental
from src.loading.loaders import upsert_data, get_target_columns
import logging

logging.basicConfig(level=logging.INFO)


def prueba_incremental_compleja():
    print("🚀 INICIANDO PRUEBA INCREMENTAL (Detalle con Join)")

    # --- 1. CONFIGURACIÓN DEL METADATO ---
    EMPRESA = "ALPER"
    TABLA_ORIGEN = "NotaCredDetalle"

    SCHEMA_DESTINO = "testing"
    TABLA_DESTINO = "notacreddetalle"

    # Configuración del JOIN (Maestro-Detalle)
    TABLA_MAESTRA = "NotaCred"
    JOIN_KEY = "NotaCredId"
    COL_FECHA = "notacredinshr"

    # PK Compuesta para el Upsert (Evita duplicados)
    PK_COLUMNS = ["notacredid", "notacreddetalleid"]

    # --- 2. DEFINICIÓN DEL RANGO INCREMENTAL (WINDOW) ---

    # A) Límite Inferior (start_date):
    # Simula el valor 'last_run' almacenado en tu tabla de control.
    # INSTRUCCIÓN: Para la PRIMERA ejecución, usamos hoy al mediodía.
    start_date_str = "2026-01-08 14:27:17"
    start_date = datetime.strptime(start_date_str, "%Y-%m-%d %H:%M:%S")

    # B) Límite Superior (end_date):
    # Es el momento actual. Cerramos la ventana aquí.
    end_date = datetime.now()

    # ----------------------------------------------------

    try:
        # 1. Obtener Motores
        engine_source = get_source_engine(EMPRESA)
        engine_target = get_dwh_engine()

        # 2. Schema Enforcement
        print(f"\n1️⃣  Leyendo esquema destino '{SCHEMA_DESTINO}.{TABLA_DESTINO}'...")
        cols_destino = get_target_columns(engine_target, SCHEMA_DESTINO, TABLA_DESTINO)

        if not cols_destino:
            print("❌ ERROR: La tabla destino no existe en Postgres.")
            return

        # 3. Extracción Incremental (Con lógica de JOIN)
        print(f"\n2️⃣  Extrayendo Detalle (JOIN {TABLA_MAESTRA})...")
        print(f"    ⏳ Ventana de Tiempo: [{start_date}]  ->  [{end_date}]")

        generador = extract_incremental(
            engine=engine_source,
            table_name=TABLA_ORIGEN,
            date_col=COL_FECHA,
            last_date=start_date,  # Desde...
            upper_bound=end_date,  # Hasta...
            batch_size=1000,
            columns_to_select=cols_destino,
            sorting_cols=PK_COLUMNS,
            join_table=TABLA_MAESTRA,
            join_on_col=JOIN_KEY
        )

        # 4. Carga (Upsert)
        total_procesado = 0
        for i, df_lote in enumerate(generador):
            print(f"   ⚡ Insertando Lote #{i + 1} ({len(df_lote)} filas)...")

            # Validación visual rápida del primer registro
            if i == 0:
                print(
                    f"      🔎 Muestra: ID {df_lote.iloc[0]['notacredid']} - Item {df_lote.iloc[0]['notacreddetalleid']}")

            upsert_data(
                engine=engine_target,
                df=df_lote,
                schema=SCHEMA_DESTINO,
                table_name=TABLA_DESTINO,
                conflict_columns=PK_COLUMNS
            )
            total_procesado += len(df_lote)

        if total_procesado > 0:
            print(f"\n🎉 ¡PRUEBA EXITOSA! Se sincronizaron {total_procesado} registros.")
        else:
            print(f"\n⚠️  Sin datos nuevos en el rango: {start_date} -> {end_date}")

        # --- SALIDA PARA LA SIGUIENTE PRUEBA ---
        # El 'end_date' de hoy se convierte en el 'start_date' del futuro.
        proxima_marca = end_date.strftime("%Y-%m-%d %H:%M:%S")

        print("\n" + "=" * 70)
        print("📌 INSTRUCCIONES PARA LA PRUEBA DE CAMBIOS (En un par de horas):")
        print("   1. Espera a que se generen nuevos datos o inserta uno manual.")
        print("   2. Modifica la línea 29 de este script con el siguiente valor:")
        print(f"\n   start_date_str = \"{proxima_marca}\"")
        print("\n   Así verificaremos que el ETL solo traiga lo NUEVO desde este momento.")
        print("=" * 70 + "\n")

    except Exception as e:
        print(f"\n❌ FALLO CRÍTICO: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    prueba_incremental_compleja()