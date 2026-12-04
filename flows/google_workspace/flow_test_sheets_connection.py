import os
import gspread
import pandas as pd
from gspread_dataframe import get_as_dataframe
from prefect import task, flow, get_run_logger
from dotenv import load_dotenv, find_dotenv

# 1. Localizar dinámicamente el .env en la raíz del proyecto
env_path = find_dotenv()
load_dotenv(env_path)

# 2. Construir la ruta absoluta concatenando la raíz con la variable de entorno
PROJECT_ROOT = os.path.dirname(env_path)
GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE"))

SPREADSHEET_ID = "1hBk50G5qowaGP41s9xSJCsdHVvwyY9Xp-iQBRNY-7vk"
WORKSHEET_NAME = "Respuestas de formulario 1"


@task(name="Extraer Datos de Google Sheets")
def test_sheets_connection() -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("📡 Autenticando con Google Sheets API...")

    # Verificación de control (Opcional, previene fallos opacos de la librería)
    if not os.path.exists(GCP_SERVICE_ACCOUNT_FILE):
        raise FileNotFoundError(f"Archivo de credenciales no encontrado en ruta absoluta: {GCP_SERVICE_ACCOUNT_FILE}")

    gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
    sh = gc.open_by_key(SPREADSHEET_ID)
    worksheet = sh.worksheet(WORKSHEET_NAME)

    logger.info(f"✅ Conexión exitosa a: {sh.title} - Pestaña: {worksheet.title}")

    # Extracción a Pandas evaluando fórmulas y limpiando nulos perimetrales
    df = get_as_dataframe(worksheet, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')

    logger.info(f"📊 Dimensiones extraídas: {df.shape[0]} filas, {df.shape[1]} columnas.")
    logger.info(f"📋 Columnas: {list(df.columns)}")

    return df


@flow(name="Test: Sheets to DWH Connection")
def flow_test_sheets_connection():
    df = test_sheets_connection()
    if not df.empty:
        print(df.head(5))
    return df


if __name__ == "__main__":
    flow_test_sheets_connection()