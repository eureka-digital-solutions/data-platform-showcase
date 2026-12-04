import os
import numpy as np
import pandas as pd
import gspread
from gspread_dataframe import get_as_dataframe
from prefect import task, flow, get_run_logger
from dotenv import load_dotenv, find_dotenv
from datetime import datetime
from sqlalchemy import text

# --- IMPORTACIONES DEL NÚCLEO LOCAL ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data

# Búsqueda automática del .env en la raíz
env_path = find_dotenv()
load_dotenv(env_path)
PROJECT_ROOT = os.path.dirname(env_path)

GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE"))
SPREADSHEET_ID = "1hBk50G5qowaGP41s9xSJCsdHVvwyY9Xp-iQBRNY-7vk"
WORKSHEET_NAME = "Respuestas de formulario 1"


@task(name="Extraer Pesajes desde Google Sheets")
def extract_pesajes() -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("📡 Extrayendo datos crudos desde Google Sheets...")

    gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
    sh = gc.open_by_key(SPREADSHEET_ID)
    worksheet = sh.worksheet(WORKSHEET_NAME)

    df = get_as_dataframe(worksheet, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')
    return df


@task(name="Transformar y Limpiar Datos")
def transform_pesajes(df: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔄 Transformando esquema a DDL del DWH...")

    # 1. Renombrado estricto a snake_case
    rename_map = {
        'Marca temporal': 'marca_temporal',
        'Dirección de correo electrónico': 'correo_electronico',
        'Semana': 'semana',
        'Sede': 'sede',
        'Column 19': 'producto_nombre',
        'Código de Barras/Código Interno': 'codigo_barras',
        'Campesino': 'campesino',
        'Lote': 'lote',
        'Pesaje 1': 'pesaje_1',
        'Pesaje 2': 'pesaje_2',
        'Pesaje 3': 'pesaje_3',
        'Pesaje 4': 'pesaje_4',
        'Pesaje 5': 'pesaje_5',
        'Pesaje 6': 'pesaje_6',
        'Pesaje 7': 'pesaje_7',
        'Pesaje 8': 'pesaje_8',
        'Pesaje 9': 'pesaje_9',
        'Pesaje 10': 'pesaje_10',
        'Promedio': 'promedio'
    }
    df = df.rename(columns=rename_map)

    # 2. Casteo de Tiempos
    df['marca_temporal'] = pd.to_datetime(df['marca_temporal'], format='%m/%d/%Y %H:%M:%S', errors='coerce')
    df['fecha_sincronizacion'] = datetime.now()

    # 3. Limpieza de Cadenas (String)
    str_cols = ['correo_electronico', 'semana', 'sede', 'producto_nombre', 'codigo_barras', 'campesino', 'lote']
    for col in str_cols:
        # Reemplaza explícitamente artefactos generados por Pandas
        df[col] = df[col].astype(str).str.strip().replace({'nan': None, 'None': None, '': None})

    # 4. Casteo Numérico
    num_cols = [f'pesaje_{i}' for i in range(1, 11)] + ['promedio']
    for col in num_cols:
        df[col] = pd.to_numeric(df[col], errors='coerce')

    # 5. Mapeo final NaN a None para SQLAlchemy
    df = df.replace({np.nan: None})

    return df


@task(name="Cargar Pesajes al DWH (Full Refresh)")
def load_pesajes_to_dwh(df: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    if df is not None and not df.empty:
        logger.info(f"📤 Ejecutando Full Refresh ({len(df)} registros) en dwh_galan.ext_pesajes_produccion...")
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh_galan",
            table_name="ext_pesajes_produccion"
        )
        logger.info("✅ Sincronización completada exitosamente.")
    else:
        logger.warning("💤 Dataframe vacío. Se omite la carga.")


@task(name="Refrescar Vista Materializada ELT")
def refresh_materialized_view():
    logger = get_run_logger()
    logger.info("🔄 Refrescando dwh_galan.mv_fact_rendimiento_pesaje...")
    engine = get_dwh_engine()
    with engine.begin() as conn:
        conn.execute(text("REFRESH MATERIALIZED VIEW dwh_galan.mv_fact_rendimiento_pesaje;"))
    logger.info("✅ Vista materializada actualizada exitosamente.")


@flow(name="Galan: Sync Pesajes Producción (Google Sheets)")
def flow_sync_pesajes_produccion():
    df_raw = extract_pesajes()
    df_clean = transform_pesajes(df_raw)
    load_pesajes_to_dwh(df_clean)
    refresh_materialized_view()

if __name__ == "__main__":
    flow_sync_pesajes_produccion()