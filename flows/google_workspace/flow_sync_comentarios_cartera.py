import os
import pandas as pd
import gspread
from gspread_dataframe import get_as_dataframe
from prefect import task, flow, get_run_logger
from dotenv import load_dotenv, find_dotenv
from datetime import datetime

# --- IMPORTACIONES LOCALES ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data

# Configuracion de variables de entorno
env_path = find_dotenv()
load_dotenv(env_path)
PROJECT_ROOT = os.path.dirname(env_path)

GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE", ""))
SPREADSHEET_ID = "1RqCMsj2w1rLI3_JvUP7O6srqk5gpTh9Vv4olxakQ0iE"


@task(name="Extraer Comentarios Cartera (GSheets)")
def extract_comentarios_cartera(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("Procesando hoja Comentarios...")
    try:
        ws = sh.get_worksheet(0)
        df = get_as_dataframe(ws, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')

        if df.empty:
            logger.warning("La hoja esta vacia.")
            return None

        # Renombrado estandar de columnas
        rename_map = {}
        for col in df.columns:
            c_clean = str(col).strip().lower()
            if 'factura' in c_clean or 'documento' in c_clean:
                rename_map[col] = 'documento_factura'
            elif 'cliente' in c_clean:
                rename_map[col] = 'cliente'
            elif 'comentario' in c_clean:
                rename_map[col] = 'comentario'

        df = df.rename(columns=rename_map)

        if 'documento_factura' not in df.columns:
            logger.warning("No se encontro la columna documento_factura.")
            return None

        df['documento_factura'] = df['documento_factura'].astype(str).str.strip()
        df = df[df['documento_factura'] != 'nan']
        df = df[df['documento_factura'] != '']
        df = df.dropna(subset=['documento_factura'])

        if 'cliente' not in df.columns:
            df['cliente'] = ''
        else:
            df['cliente'] = df['cliente'].fillna('').astype(str).str.strip()

        if 'comentario' not in df.columns:
            df['comentario'] = ''
        else:
            df['comentario'] = df['comentario'].fillna('').astype(str).str.strip()

        df['fecha_sync'] = datetime.now()

        df_final = df[['documento_factura', 'cliente', 'comentario', 'fecha_sync']].drop_duplicates(subset=['documento_factura'])
        logger.info(f"Registros validos: {len(df_final)}")
        return df_final

    except Exception as e:
        logger.error(f"Error extrayendo comentarios: {e}")
        return None


@task(name="Cargar Comentarios Cartera (DWH)")
def load_comentarios_cartera(df: pd.DataFrame):
    if df is None or df.empty:
        return

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh_galan",
            table_name="comentarios_cartera",
            batch_size=2000
        )
        logger.info("Tabla 'dwh_galan.comentarios_cartera' sincronizada (Overwrite).")
    except Exception as e:
        logger.error(f"Error cargando en Postgres: {e}")
        raise e


@flow(name="Galan: Sync Comentarios Cartera (Google Sheets)")
def flow_sync_comentarios_cartera():
    logger = get_run_logger()

    try:
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
        sh = gc.open_by_key(SPREADSHEET_ID)
    except Exception as e:
        logger.error(f"Falla de conexion a Google Sheets: {e}")
        return

    df = extract_comentarios_cartera(sh)
    load_comentarios_cartera(df)


if __name__ == "__main__":
    flow_sync_comentarios_cartera()
