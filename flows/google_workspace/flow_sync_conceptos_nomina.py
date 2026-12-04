import pandas as pd
import os
from prefect import flow, task, get_run_logger
from datetime import datetime
import gspread
from google.oauth2.service_account import Credentials
from sqlalchemy import text

# Importaciones locales
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data
from dotenv import load_dotenv, find_dotenv

load_dotenv(find_dotenv())

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT,
                                        os.getenv("GCP_SERVICE_ACCOUNT_FILE", "config/gcp-credentials.json"))

SPREADSHEET_ID = "1TCsmbHjZrJAO7Lzi1MHCjMXFsrxfKEz_DWbhkVRKuyY"
SHEET_NAME = "DimConceptos"


def get_gsheets_client():
    credentials = Credentials.from_service_account_file(
        GCP_SERVICE_ACCOUNT_FILE,
        scopes=["https://www.googleapis.com/auth/spreadsheets", "https://www.googleapis.com/auth/drive"]
    )
    return gspread.authorize(credentials)


@task(name="Extraer DimConceptosNómina")
def extract_and_load_conceptos_nomina(gc):
    logger = get_run_logger()
    logger.info(f"📦 Extrayendo {SHEET_NAME} desde Google Workspace...")

    sheet = gc.open_by_key(SPREADSHEET_ID).worksheet(SHEET_NAME)
    data = sheet.get_all_values()
    if len(data) <= 1:
        logger.warning(f"La pestaña {SHEET_NAME} está vacía.")
        return

    df = pd.DataFrame(data[1:], columns=data[0])

    # Remover columnas vacías
    df = df.loc[:, df.columns.astype(str).str.strip() != '']

    # Conservar y renombrar sólo las columnas necesarias según el requerimiento de Power BI
    cols_to_keep = {
        "ConceptoNormalizado": "concepto_normalizado",
        "ConceptoOriginal": "concepto_original",
        "UnidadMedida": "unidad_medida",
        "TipoCategoria": "tipo_categoria",
        "SubCategoria": "sub_categoria"
    }

    # Filtrar columnas que existan en el excel
    df = df[[c for c in cols_to_keep.keys() if c in df.columns]]
    df = df.rename(columns=cols_to_keep)

    # Filtrar filas donde 'concepto_original' no sea nulo ni vacío
    if 'concepto_original' in df.columns:
        df = df[df['concepto_original'].notna() & (df['concepto_original'].str.strip() != "")]

    # Añadir fecha de sincronización
    df['fecha_sync'] = datetime.now()

    # Cargar al DWH
    engine = get_dwh_engine()
    overwrite_data(engine, df, "dwh_galan", "dim_conceptos_nomina", 2000)
    logger.info("✅ dim_conceptos_nomina cargada exitosamente.")


@flow(name="Sync DimConceptosNómina (GSheets)")
def flow_sync_conceptos_nomina():
    """Flujo para extraer DimConceptosNómina desde GSheets."""
    gc = get_gsheets_client()
    extract_and_load_conceptos_nomina(gc)


if __name__ == "__main__":
    flow_sync_conceptos_nomina()
