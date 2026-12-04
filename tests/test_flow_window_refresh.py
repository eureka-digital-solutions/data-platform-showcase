from datetime import datetime, timedelta
from src.extraction.database import get_source_engine, get_dwh_engine
from src.extraction.extractors import extract_incremental
from src.loading.loaders import upsert_data, get_target_columns
import logging

logging.basicConfig(level=logging.INFO)


def prueba_integracion_completa():
    print("🚀 INICIANDO PRUEBA DE INTEGRACIÓN REALISTA (Clon de Producción)")

    # --- CONFIGURACIÓN DE PRUEBA (Datos Reales) ---
    EMPRESA = "ALPER"
    TABLA_ORIGEN = "Factura"  # Nombre en SQL Server

    # Apuntamos al esquema de pruebas que acabamos de clonar
    SCHEMA_DESTINO = "testing"
    TABLA_DESTINO = "factura"  # Debe ser igual a arcoerp_alpererp.factura

    COL_FECHA = "facturainshr"
    PK_COLUMNS = ["facturaid"]

    # Ventana de 14 días (según tu metadata window_refresh_days = 14)
    # pero usamos 2 días para el test para que sea rápido.
    hoy = datetime.now()
    ayer = hoy - timedelta(days=2)
    # -------------------------------

    try:
        # 1. Conexiones
        print("\n1️⃣  Conectando a motores...")
        engine_source = get_source_engine(EMPRESA)
        engine_target = get_dwh_engine()

        # 2. Leer columnas del Clon
        print(f"\n2️⃣  Leyendo esquema de '{SCHEMA_DESTINO}.{TABLA_DESTINO}'...")
        cols_destino = get_target_columns(engine_target, SCHEMA_DESTINO, TABLA_DESTINO)

        if not cols_destino:
            print("❌ ERROR: La tabla destino no existe. Ejecuta el script SQL primero.")
            return

        print(f"   ℹ️  Se solicitarán {len(cols_destino)} columnas a SQL Server.")
        print(f"   ℹ️  Primeras 5 columnas: {cols_destino[:5]}...")

        # 3. Extracción
        print(f"\n3️⃣  Extrayendo datos ({ayer.date()} -> {hoy.date()})...")
        generador = extract_incremental(
            engine=engine_source,
            table_name=TABLA_ORIGEN,
            date_col=COL_FECHA,
            last_date=ayer,
            upper_bound=hoy,
            batch_size=100,
            columns_to_select=cols_destino,  # Aquí usamos la estructura real
            sorting_cols=PK_COLUMNS
        )

        # 4. Carga (Upsert)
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

            # Frenamos tras el primer lote para no cargar todo
            if i == 0:
                print("   ✋ Test: Stop tras el primer lote.")
                break

        if total_procesado > 0:
            print(f"\n🎉 ¡PRUEBA EXITOSA! Se replicaron {total_procesado} filas reales.")
            print(f"   Verifica los datos en Postgres: SELECT * FROM {SCHEMA_DESTINO}.{TABLA_DESTINO} LIMIT 10;")
        else:
            print("\n⚠️  No se encontraron datos en las fechas seleccionadas.")

    except Exception as e:
        error_msg = str(e)
        print(f"\n❌ FALLO CRÍTICO: {error_msg}")

        # Diagnóstico inteligente de errores comunes
        if "Invalid column name" in error_msg:
            print("\n💡 PISTA: Postgres tiene una columna que SQL Server NO tiene.")
            print("   Solución: Borra esa columna de 'testing.factura' (ej: columnas de auditoría dwh_*)")
        elif "Login failed" in error_msg:
            print("\n💡 PISTA: Revisa tus credenciales en el archivo .env")


if __name__ == "__main__":
    prueba_integracion_completa()