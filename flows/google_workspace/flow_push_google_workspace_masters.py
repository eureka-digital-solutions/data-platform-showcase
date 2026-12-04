import os
import pandas as pd
import gspread
from gspread_dataframe import set_with_dataframe
from prefect import task, flow, get_run_logger
from dotenv import load_dotenv, find_dotenv

# --- IMPORTACIONES DEL NÚCLEO LOCAL ---
from src.extraction.database import get_dwh_engine

# Búsqueda automática del .env en la raíz
env_path = find_dotenv()
load_dotenv(env_path)
PROJECT_ROOT = os.path.dirname(env_path)

GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE"))
SPREADSHEET_ID_MAESTROS = "1CoFQ_wW08SUOM6wwUxitREIO7iTCv03ycP9B0os-B4M"


@task(name="Extraer Maestros desde DWH")
def extract_masters_from_dwh():
    logger = get_run_logger()
    logger.info("📡 Extrayendo tablas maestras desde PostgreSQL...")
    engine = get_dwh_engine()

    with engine.connect() as conn:
        # Renombramos para hacer match exacto con lo que esperan en las hojas
        df_sublineas = pd.read_sql(
            "SELECT maestro_id as sublinea_id, nombre_display as sublinea_nombre FROM dwh_galan.vw_master_produccion_sp",
            conn
        )

        df_productos = pd.read_sql("""
            SELECT 
                productoid, 
                productonombre, 
                productocodbar, 
                CONCAT_WS(' | ', NULLIF(TRIM(productoid), ''), NULLIF(TRIM(productocodbar), ''), NULLIF(TRIM(productonombre), '')) as productobusqueda 
            FROM dwh_galan.vw_dim_producto
        """, conn)

        df_componentes = pd.read_sql(
            "SELECT componente_id, componente_nombre as Nombre_Componente FROM dwh_galan.vw_dim_componentes",
            conn
        )

    logger.info(
        f"✅ Extraídos: {len(df_sublineas)} Sublíneas, {len(df_productos)} Productos, {len(df_componentes)} Componentes.")
    return df_sublineas, df_productos, df_componentes


@task(name="Cargar Maestros a Google Sheets (ELT Inverso)")
def load_masters_to_gsheets(df_sublineas, df_productos, df_componentes):
    logger = get_run_logger()
    logger.info("📤 Cargando maestras hacia Google Sheets (Overwriting)...")

    gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
    sh = gc.open_by_key(SPREADSHEET_ID_MAESTROS)

    # Mapeo de DataFrame a nombre de pestaña
    sheets_map = {
        "Sublineas": df_sublineas,
        "Productos": df_productos,
        "Componentes": df_componentes
    }

    for sheet_name, df in sheets_map.items():
        try:
            worksheet = sh.worksheet(sheet_name)
        except gspread.exceptions.WorksheetNotFound:
            logger.info(f"Pestaña '{sheet_name}' no encontrada. Creándola...")
            worksheet = sh.add_worksheet(title=sheet_name, rows="2000", cols="20")

        worksheet.clear()

        # Forzar a Google Sheets a tratar TODAS las celdas como Texto Plano ANTES de inyectar datos.
        # Esto evita que convierta "0102" a 102 de forma nativa, sin requerir comillas simples.
        try:
            worksheet.format("A1:Z2000", {
                "numberFormat": {
                    "type": "TEXT"
                }
            })
        except Exception as e:
            logger.warning(f"No se pudo formatear a texto la hoja {sheet_name}: {e}")

        set_with_dataframe(worksheet, df)
        logger.info(f"✅ Pestaña '{sheet_name}' actualizada con {len(df)} registros.")


@flow(name="Galan: Push Maestros to Google Workspace")
def flow_push_google_workspace_masters():
    df_sublineas, df_productos, df_componentes = extract_masters_from_dwh()
    load_masters_to_gsheets(df_sublineas, df_productos, df_componentes)


if __name__ == "__main__":
    flow_push_google_workspace_masters()
