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

GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE", ""))
SPREADSHEET_ID_COMISIONES = "1NzJqup69feNdN0nAHq394jdwxCxenPR_nWFJrlU0TRk"


@task(name="Extraer Catálogos de Comisiones desde DWH")
def extract_catalogs_from_dwh():
    logger = get_run_logger()
    logger.info("📡 Extrayendo catálogos desde PostgreSQL...")
    engine = get_dwh_engine()

    with engine.connect() as conn:
        df_sublineas = pd.read_sql(
            "SELECT sublinea_id, sublinea_nombre FROM dwh_galan.vw_dim_sublineas",
            conn
        )

        df_marcas = pd.read_sql(
            "SELECT marcaid as marca_id, marcadescripcion as marca_nombre FROM dwh_galan.vw_dim_marcas",
            conn
        )

    logger.info(f"✅ Extraídos: {len(df_sublineas)} Sublíneas, {len(df_marcas)} Marcas.")
    return df_sublineas, df_marcas


@task(name="Cargar Catálogos a Google Sheets (Push)")
def load_catalogs_to_gsheets(df_sublineas, df_marcas):
    logger = get_run_logger()
    logger.info("📤 Cargando catálogos hacia Google Sheets (Overwriting)...")

    gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
    sh = gc.open_by_key(SPREADSHEET_ID_COMISIONES)

    # Mapeo de DataFrame a nombre de pestaña
    sheets_map = {
        "Catalogo_Sublineas": df_sublineas,
        "Catalogo_Marcas": df_marcas
    }

    for sheet_name, df in sheets_map.items():
        try:
            worksheet = sh.worksheet(sheet_name)
        except gspread.exceptions.WorksheetNotFound:
            logger.info(f"Pestaña '{sheet_name}' no encontrada. Creándola...")
            worksheet = sh.add_worksheet(title=sheet_name, rows="1000", cols="5")

        worksheet.clear()

        # Forzar texto plano
        try:
            worksheet.format("A1:E1000", {
                "numberFormat": {
                    "type": "TEXT"
                }
            })
        except Exception as e:
            logger.warning(f"No se pudo formatear a texto la hoja {sheet_name}: {e}")

        set_with_dataframe(worksheet, df)
        logger.info(f"✅ Pestaña '{sheet_name}' actualizada con {len(df)} registros.")


@flow(name="Galan: Push Catalogos Comisiones (Google Sheets)")
def flow_push_catalogos_comisiones():
    df_sublineas, df_marcas = extract_catalogs_from_dwh()
    load_catalogs_to_gsheets(df_sublineas, df_marcas)


if __name__ == "__main__":
    flow_push_catalogos_comisiones()
