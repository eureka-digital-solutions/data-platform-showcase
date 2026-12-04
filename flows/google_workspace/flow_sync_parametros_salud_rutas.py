import os
import pandas as pd
import gspread
from gspread_dataframe import get_as_dataframe
from prefect import task, flow, get_run_logger
from dotenv import load_dotenv, find_dotenv

# --- IMPORTACIONES LOCALES ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data

# ConfiguraciA3n de variables de entorno
env_path = find_dotenv()
load_dotenv(env_path)
PROJECT_ROOT = os.path.dirname(env_path)

GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE", ""))
# Este ID corresponde al GSheet compartido por el usuario
SPREADSHEET_ID = os.getenv("GSHEET_PARAMETROS_SALUD_ID", "1E3SwXWylO2VXDJLDrPF4fyKyzsOFedqanJLZikSG1AI")


@task(name="Extraer Parametros y Escala (GSheets)")
def extract_sheets(sh: gspread.Spreadsheet):
    logger = get_run_logger()

    # 1. Extraer Pilares
    logger.info("?? Procesando hoja 'Parametros_Pilares'...")
    ws_pilares = sh.worksheet("Parametros_Pilares")
    df_pilares = get_as_dataframe(ws_pilares, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')
    df_pilares.columns = df_pilares.columns.str.lower()

    # 2. Extraer Escala Global
    logger.info("?? Procesando hoja 'Escala_Global'...")
    ws_escala = sh.worksheet("Escala_Global")
    df_escala = get_as_dataframe(ws_escala, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')
    df_escala.columns = df_escala.columns.str.lower()

    return df_pilares, df_escala


@flow(name="Alper: Sync Parametros Salud Rutas (Google Sheets)")
def flow_sync_parametros_salud_rutas(spreadsheet_id: str = SPREADSHEET_ID):
    logger = get_run_logger()
    logger.info("Iniciando sincronizaciA3n de Parametros y Escala de Salud de Rutas...")

    try:
        logger.info("?? Autenticando con Google Sheets API...")
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
    except Exception as e:
        logger.error(f"? Falla de conexiA3n a Google Sheets: {e}")
        raise e

    # Conectar al Google Sheet
    logger.info(f"Descargando Google Sheet ID: {spreadsheet_id}")
    sh = gc.open_by_key(spreadsheet_id)

    # 1. ExtracciA3n
    df_pilares, df_escala = extract_sheets(sh)

    # 2. Carga (Overwrite en el DWH)
    engine = get_dwh_engine()

    if not df_pilares.empty:
        logger.info("aA Cargando parAmetros a PostgreSQL (dwh.dim_parametros_salud_rutas)...")
        overwrite_data(engine, df_pilares, "dwh", "dim_parametros_salud_rutas")

    if not df_escala.empty:
        logger.info("aA Cargando escala global a PostgreSQL (dwh.dim_escala_salud_rutas)...")
        overwrite_data(engine, df_escala, "dwh", "dim_escala_salud_rutas")

    logger.info("a~S SincronizaciA3n completada con A(c)xito.")


if __name__ == "__main__":
    flow_sync_parametros_salud_rutas()
