import pandas as pd
import numpy as np
from datetime import datetime
from sqlalchemy import text
from prefect import flow, task, get_run_logger

# Importación de módulos del repositorio existente
from src.extraction.database import get_dwh_engine

# --- CONFIGURACIÓN CONSTANTE ---
TARGET_SCHEMA = "dwh_galan"
TARGET_TABLE = "fact_balance_abastecimiento_sma"


@task(name="Extraer y Alinear Series de Tiempo")
def fetch_and_align_data():
    """Lee las vistas de ventas y compras, y unifica el índice temporal."""
    logger = get_run_logger()
    engine = get_dwh_engine()

    query_sales = """
        SELECT ds AS fecha, y_ventas
        FROM dwh_galan.vw_ventas_leche_diaria
    """
    query_purchases = """
        SELECT ds AS fecha, y_compras
        FROM dwh_galan.vw_compras_leche_diaria
    """

    logger.info("📡 Extrayendo datos crudos desde dwh_galan...")
    with engine.connect() as conn:
        df_ventas_raw = pd.read_sql(query_sales, conn)
        df_compras_raw = pd.read_sql(query_purchases, conn)

    # Convertir a datetime y fijar índice
    df_ventas_raw['fecha'] = pd.to_datetime(df_ventas_raw['fecha'])
    df_compras_raw['fecha'] = pd.to_datetime(df_compras_raw['fecha'])

    df_ventas_raw.set_index('fecha', inplace=True)
    df_compras_raw.set_index('fecha', inplace=True)

    # 1. Alineación Temporal y Relleno de Fechas Faltantes (asfreq)
    logger.info("🔄 Aplicando remuestreo diario continuo...")
    fecha_min = min(df_ventas_raw.index.min(), df_compras_raw.index.min())
    fecha_max = max(df_ventas_raw.index.max(), df_compras_raw.index.max())

    idx_completo = pd.date_range(start=fecha_min, end=fecha_max, freq='D')

    df_ventas = df_ventas_raw.reindex(idx_completo)
    df_compras = df_compras_raw.reindex(idx_completo)

    # 2. Imputación básica de ceros para días sin movimiento
    df_ventas['y_ventas'] = df_ventas['y_ventas'].fillna(0)
    df_compras['y_compras'] = df_compras['y_compras'].fillna(0)

    # Unir en un solo DataFrame
    df_crossover = pd.DataFrame({
        'venta_real': df_ventas['y_ventas'],
        'compra_real': df_compras['y_compras']
    })

    # --- FIX: Amputar el día actual (incompleto) para proteger el Edge Effect ---
    fecha_actual = pd.Timestamp(datetime.now().date())
    if fecha_actual in df_crossover.index:
        logger.info(f"🔪 Eliminando el día actual incompleto ({fecha_actual.strftime('%Y-%m-%d')}) para proteger el Trailing SMA...")
        df_crossover = df_crossover[df_crossover.index < fecha_actual]

    return df_crossover


@task(name="Calcular SMA-14 Empalmada")
def calculate_sma_trends(df_crossover: pd.DataFrame):
    """Aplica suavizado SMA-14 con empalme de Trailing (Opción B) para el Edge Effect."""
    logger = get_run_logger()

    logger.info("📈 Calculando SMA-14 con estrategia de Empalme Trailing...")

    for col in ['venta_real', 'compra_real']:
        target_col = 'sma_14_ventas' if col == 'venta_real' else 'sma_14_compras'

        # 1. Centrada Pura (Deja NaNs al final)
        sma_centrado = df_crossover[col].rolling(window=14, center=True).mean()

        # 2. Trailing Pura (Mira hacia atrás, sin NaNs al final si hay datos suficientes)
        sma_trailing = df_crossover[col].rolling(window=14, center=False).mean()

        # 3. Empalme (combine_first rellena los NaNs del centrado con el trailing)
        df_crossover[target_col] = sma_centrado.combine_first(sma_trailing)

    # Restablecer el índice para la carga a BD
    df_crossover.reset_index(inplace=True)
    df_crossover.rename(columns={'index': 'fecha'}, inplace=True)

    # Redondear numéricos a 2 decimales
    df_crossover = df_crossover.round(2)

    return df_crossover


@task(name="Persistir SMA en Data Warehouse")
def save_sma_results(df_final: pd.DataFrame):
    """Truncate & Insert completo de la tabla SMA."""
    logger = get_run_logger()
    engine = get_dwh_engine()

    logger.info(f"💾 Persistiendo {len(df_final)} registros en {TARGET_SCHEMA}.{TARGET_TABLE}...")

    with engine.begin() as conn:
        conn.execute(text(f'TRUNCATE TABLE "{TARGET_SCHEMA}"."{TARGET_TABLE}"'))

        df_final.columns = [c.lower() for c in df_final.columns]

        df_final.to_sql(
            name=TARGET_TABLE,
            schema=TARGET_SCHEMA,
            con=conn,
            if_exists="append",
            index=False,
        )

    logger.info("✅ Pipeline SMA completado exitosamente.")


@flow(name="GALAN: Cálculo de Tendencias Tácticas SMA-14")
def flow_galan_balance_sma():
    """
    Orquesta la extracción, el cálculo táctico SMA-14 (Empalme Trailing)
    y la persistencia en el DWH para alimentar Power BI.
    """
    df_base = fetch_and_align_data()
    df_sma = calculate_sma_trends(df_base)
    save_sma_results(df_sma)


if __name__ == "__main__":
    flow_galan_balance_sma()
