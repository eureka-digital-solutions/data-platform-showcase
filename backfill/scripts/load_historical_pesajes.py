import pandas as pd
import sys
import traceback
from pathlib import Path

# 1. Configurar rutas
script_path = Path(__file__).resolve()
project_root = script_path.parents[2]  # Sube a la raíz: data_platform/
csv_path = script_path.parents[1] / 'data' / 'clean_pesajes_historicos.csv'

# Añadir la raíz del proyecto al sys.path para que Python encuentre la carpeta 'src'
if str(project_root) not in sys.path:
    sys.path.append(str(project_root))

# 2. IMPORTAR EL MOTOR OFICIAL DE TU ARQUITECTURA
from src.extraction.database import get_dwh_engine


def run_load():
    print("--- INICIANDO CARGA DE DATOS HISTÓRICOS ---")

    if not csv_path.exists():
        print(f"❌ ERROR: No se encontró el archivo CSV en {csv_path}")
        return

    try:
        # 3. Obtener conexión usando tu Bloque de Prefect
        engine = get_dwh_engine()
        print("🔗 Conectado exitosamente al Data Warehouse (vía Prefect Block).")

        # 4. Leer todo como texto para evitar fallos de lectura de Pandas
        df = pd.read_csv(csv_path, dtype=str)
        print(f"📖 CSV leído en memoria. Total de filas: {len(df)}")

        # 5. Limpieza y Casteo Exacto
        # sp_id seguro como entero (-1 para históricos)
        df['sp_id'] = pd.to_numeric(df['sp_id'], errors='coerce').fillna(-1).astype(int)

        # EL CAMBIO VITAL: dayfirst=True para que lea bien DD/MM/YYYY (ej. 25/08/2025)
        df['fecha_registro'] = pd.to_datetime(df['fecha_registro'], dayfirst=True, errors='coerce')

        # Validación de seguridad para asegurarnos de que ninguna fecha quedó Nula
        fechas_nulas = df['fecha_registro'].isna().sum()
        if fechas_nulas > 0:
            print(f"⚠️ ADVERTENCIA: Hay {fechas_nulas} fechas que no se pudieron interpretar.")

        # Pesajes seguros como decimales
        pesaje_cols = [c for c in df.columns if 'pesaje_' in c]
        for col in pesaje_cols:
            df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0.0)

        # Textos sin la palabra 'None'
        text_cols = ['correo', 'sede', 'productoid', 'lote', 'campesino']
        for col in text_cols:
            df[col] = df[col].replace(['None', 'nan', 'NaN'], '')

        print(f"🚀 Insertando {len(df)} registros en PostgreSQL...")

        # 6. Insertar en BD
        with engine.begin() as connection:
            df.to_sql(
                name='fact_rendimiento_pesaje',
                con=connection,
                schema='dwh_galan',
                if_exists='append',
                index=False,
                method='multi'
            )

        print("✅ ¡LOGRADO! El historial se cargó correctamente en el DWH.")

    except Exception as e:
        print(f"❌ ERROR CRÍTICO: {e}")
        print("\n--- DETALLE TÉCNICO DEL ERROR (Traceback) ---")
        traceback.print_exc()


if __name__ == "__main__":
    run_load()