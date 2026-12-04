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

# Configuración de variables de entorno
env_path = find_dotenv()
load_dotenv(env_path)
PROJECT_ROOT = os.path.dirname(env_path)

GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE", ""))
SPREADSHEET_ID = "169peXIdng-VegKLaBf6F5KLurb67RpDUZtvnMFhMwhg"


@task(name="Extraer Distribuidores (GSheets)")
def extract_distribuidores(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Procesando hoja 'Vendedores'...")
    try:
        ws = sh.worksheet("Vendedores")
        # Leemos la data, ignorando filas y columnas vacías
        df = get_as_dataframe(ws, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')

        if df.empty:
            logger.warning("⚠️ La hoja Vendedores está vacía.")
            return None

        # Identificar y renombrar las columnas (soportando posibles problemas de encoding en 'Código')
        col_names = df.columns.tolist()
        rename_map = {}
        for col in col_names:
            if "ID" in col.upper(): rename_map[col] = "id"
            if "NOMBRE" in col.upper(): rename_map[col] = "nombre"
            if "DIGO" in col.upper(): rename_map[col] = "clienteid"  # Atrapa 'Código'
            if "LIQUIDABLE" in col.upper(): rename_map[col] = "liquidable"

        df = df.rename(columns=rename_map)

        # Casteos y Limpieza
        df['clienteid'] = pd.to_numeric(df['clienteid'], errors='coerce')
        df = df.dropna(subset=['clienteid'])

        if df.empty:
            logger.warning("⚠️ No se encontraron registros con código de cliente válido.")
            return None

        df['clienteid'] = df['clienteid'].astype(int)
        df['id'] = pd.to_numeric(df['id'], errors='coerce').fillna(0).astype(int)
        df['nombre'] = df['nombre'].astype(str).str.strip()

        if 'liquidable' in df.columns:
            df['liquidable'] = df['liquidable'].map(lambda x: True if pd.isna(x) else bool(x))
        else:
            df['liquidable'] = True

        df['fecha_sync'] = datetime.now()

        df_final = df[["id", "nombre", "clienteid", "liquidable", "fecha_sync"]]
        logger.info(f"📦 Registros válidos (Distribuidores): {len(df_final)}")
        return df_final

    except Exception as e:
        logger.error(f"❌ Error en la hoja Vendedores: {e}")
        return None


@task(name="Cargar Distribuidores (Full Refresh)")
def load_distribuidores(df: pd.DataFrame):
    if df is None or df.empty:
        return

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh_galan",
            table_name="distribuidores",
            batch_size=2000
        )
        logger.info("✅ Tabla 'distribuidores' sincronizada (Overwrite).")
    except Exception as e:
        logger.error(f"❌ Error cargando en Postgres: {e}")
        raise e


@flow(name="Galan: Sync Distribuidores (Google Sheets)")
def flow_sync_distribuidores_gsheets():
    logger = get_run_logger()

    try:
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
        sh = gc.open_by_key(SPREADSHEET_ID)
    except Exception as e:
        logger.error(f"❌ Falla de conexión a Google Sheets: {e}")
        return

    df = extract_distribuidores(sh)
    load_distribuidores(df)


if __name__ == "__main__":
    flow_sync_distribuidores_gsheets()
