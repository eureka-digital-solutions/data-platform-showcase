import os
import pandas as pd
from sqlalchemy import create_engine
from dotenv import load_dotenv

# 1. Cargamos el archivo .env desde la raíz
load_dotenv()

# 2. Obtenemos la contraseña usando la misma variable que usan los flujos de Prefect
PG_PASSWORD = os.environ.get("PG_PASSWORD")

if not PG_PASSWORD:
    raise ValueError("❌ No se encontró PG_PASSWORD en el archivo .env")

# 3. Nos conectamos a la base de datos correcta: dwh_galanalper
engine = create_engine(f"postgresql+psycopg2://postgres:{PG_PASSWORD}@localhost:5432/dwh_galanalper")

PARQUET_PATH = r"C:\Users\USUARIO\PycharmProjects\data_platform\data\backups\kronos\parquet\movimientos_20260923_080408.parquet"


def cargar_backfill():
    print(f"Leyendo archivo Parquet: {PARQUET_PATH}")
    df = pd.read_parquet(PARQUET_PATH)

    # Normalización de Columnas
    df.columns = [
        'motivo', 'documento_inventario', 'tercero', 'vehiculo',
        'fecha_documento', 'pedido', 'bodega', 'cod_bar_contenedor',
        'codigo_auxiliar_sku', 'cod_bar_sku', 'descripcion_sku',
        'lote', 'fecha_lote', 'cantidad', 'operacion'
    ]

    # Limpieza de espacios
    for col in df.select_dtypes(include=['object']):
        df[col] = df[col].str.strip()

    df.fillna(value={'codigo_auxiliar_sku': '', 'lote': ''}, inplace=True)

    print(f"Iniciando subida de {len(df):,} registros a la tabla dwh_galan.fact_movimientos_inventario...")

    # Inserción masiva
    try:
        df.to_sql(
            name='fact_movimientos_inventario',
            schema='dwh_galan',
            con=engine,
            if_exists='append',
            index=False,
            chunksize=10000,
            method='multi'
        )
        print("✅ ¡Carga histórica finalizada con éxito!")
    except Exception as e:
        print(f"❌ Error durante la inserción: {e}")


if __name__ == '__main__':
    cargar_backfill()