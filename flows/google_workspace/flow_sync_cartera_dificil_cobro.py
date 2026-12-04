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
SPREADSHEET_ID = "1Ebmm3p5DVJCx0nkrmvo5NFAGO8hH5u2GT8hhtuEXzao"


@task(name="Extraer Cartera Dificil Cobro (GSheets)")
def extract_cartera_dificil_cobro(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("Procesando hoja...")
    try:
        ws = sh.get_worksheet(0)  # Primera hoja
        df = get_as_dataframe(ws, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')

        if df.empty:
            logger.warning("La hoja esta vacia.")
            return None

        col_names = df.columns.tolist()
        rename_map = {}
        found_factura = False

        for col in col_names:
            col_upper = str(col).upper()
            if not found_factura and ("FACTURA" in col_upper or "ID" in col_upper):
                rename_map[col] = "facturaid2"
                found_factura = True

        df = df.rename(columns=rename_map)

        # Eliminar cualquier columna duplicada
        df = df.loc[:, ~df.columns.duplicated()]

        if 'facturaid2' not in df.columns:
            logger.warning("No se encontro la columna facturaid2.")
            return None

        df['facturaid2'] = df['facturaid2'].astype(str).str.strip()
        df = df[df['facturaid2'] != 'nan']
        df = df[df['facturaid2'] != '']

        if df.empty:
            logger.warning("No se encontraron registros validos.")
            return None

        df['fecha_sync'] = datetime.now()

        df_final = df[["facturaid2", "fecha_sync"]]
        logger.info(f"Registros validos: {len(df_final)}")
        return df_final

    except Exception as e:
        logger.error(f"Error en la hoja: {e}")
        return None


@task(name="Cargar Cartera Dificil Cobro (Full Refresh)")
def load_cartera_dificil_cobro(df: pd.DataFrame):
    if df is None or df.empty:
        return

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh",  # ACTUALIZADO A DWH
            table_name="cartera_dificil_cobro",
            batch_size=2000
        )
        logger.info("Tabla 'cartera_dificil_cobro' sincronizada (Overwrite).")
    except Exception as e:
        logger.error(f"Error cargando en Postgres: {e}")
        raise e


@flow(name="Galan: Sync Cartera Dificil Cobro (Google Sheets)")
def flow_sync_cartera_dificil_cobro():
    logger = get_run_logger()

    try:
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
        sh = gc.open_by_key(SPREADSHEET_ID)
    except Exception as e:
        logger.error(f"Falla de conexion a Google Sheets: {e}")
        return

    df = extract_cartera_dificil_cobro(sh)
    load_cartera_dificil_cobro(df)


if __name__ == "__main__":
    flow_sync_cartera_dificil_cobro()
