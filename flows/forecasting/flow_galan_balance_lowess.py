import pandas as pd
import numpy as np
from datetime import datetime
from sqlalchemy import text
from statsmodels.nonparametric.smoothers_lowess import lowess
from prefect import flow, task, get_run_logger

# Importación de módulos del repositorio existente
from src.extraction.database import get_dwh_engine

# --- CONFIGURACIÓN CONSTANTE ---
TARGET_SCHEMA = "dwh_galan"
TARGET_TABLE = "fact_balance_abastecimiento_lowess"

# Periodos a pre-calcular para Power BI (Slicer)
PERIODOS_PBI = [7, 15, 30, 60, 90, 180, 365]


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
    # Dependiendo de tu lógica de negocio final, aquí podrías aplicar interpolate() en lugar de fillna(0)
    df_ventas['y_ventas'] = df_ventas['y_ventas'].fillna(0)
    df_compras['y_compras'] = df_compras['y_compras'].fillna(0)

    # Unir en un solo DataFrame
    df_crossover = pd.DataFrame({
        'venta_real': df_ventas['y_ventas'],
        'compra_real': df_compras['y_compras']
    })

    return df_crossover


@task(name="Calcular LOWESS Multiescala")
def calculate_lowess_trends(df_crossover: pd.DataFrame):
    """Aplica suavizado LOWESS para cada periodo y lo consolida en el DF."""
    logger = get_run_logger()

    total_dias = len(df_crossover)
    x_calc = np.arange(total_dias)

    logger.info(f"🧠 Iniciando regresión local LOWESS sobre {total_dias} días para múltiples escalas...")

    for dias in PERIODOS_PBI:
        frac = dias / total_dias
        # Statsmodels limita el frac máximo a 1.0
        frac = min(frac, 1.0)

        # Calcular LOWESS Ventas
        y_lowess_v = lowess(df_crossover['venta_real'], x_calc, frac=frac, return_sorted=False)
        df_crossover[f'lowess_ventas_{dias}D'] = y_lowess_v

        # Calcular LOWESS Compras
        y_lowess_c = lowess(df_crossover['compra_real'], x_calc, frac=frac, return_sorted=False)
        df_crossover[f'lowess_compras_{dias}D'] = y_lowess_c

    # Restablecer el índice para la carga a BD
    df_crossover.reset_index(inplace=True)
    df_crossover.rename(columns={'index': 'fecha'}, inplace=True)

    # Redondear numéricos a 2 decimales para evitar saturar la base de datos con flotantes extensos
    df_crossover = df_crossover.round(2)

    return df_crossover


@task(name="Persistir en Data Warehouse")
def save_lowess_results(df_final: pd.DataFrame):
    """Truncate & Insert completo de la tabla."""
    logger = get_run_logger()
    engine = get_dwh_engine()

    logger.info(f"💾 Persistiendo {len(df_final)} registros en {TARGET_SCHEMA}.{TARGET_TABLE}...")

    with engine.begin() as conn:
        # LOWESS requiere recalcular la inercia completa de la serie histórica
        conn.execute(text(f'TRUNCATE TABLE "{TARGET_SCHEMA}"."{TARGET_TABLE}"'))

        # Asegurar que todas las columnas estén en minúsculas (PostgreSQL fold to lower case)
        df_final.columns = [c.lower() for c in df_final.columns]

        df_final.to_sql(
            name=TARGET_TABLE,
            schema=TARGET_SCHEMA,
            con=conn,
            if_exists="append",
            index=False,
        )

    logger.info("✅ Pipeline LOWESS completado exitosamente.")


@flow(name="GALAN: Cálculo de Tendencias LOWESS")
def flow_galan_balance_lowess():
    """
    Orquesta la extracción, el cálculo tensorial multiescala LOWESS
    y la persistencia en el DWH para alimentar Power BI.
    """
    df_base = fetch_and_align_data()
    df_lowess = calculate_lowess_trends(df_base)
    save_lowess_results(df_lowess)


if __name__ == "__main__":
    flow_galan_balance_lowess()
