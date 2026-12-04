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


@task(name="Extraer Maestro Vendedores (GSheets)")
def extract_vendedores_maestro(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Procesando hoja 'Vendedores' (Modo Auditoría)...")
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

        # 2. PROCESAMIENTO DE 'CLIENTEID' (Modo Auditoría)
        # Se asigna -1 a los valores nulos para no perder registros durante la auditoría
        df['clienteid'] = pd.to_numeric(df['clienteid'], errors='coerce').fillna(-1).astype(int)

        # Casteos y Limpieza
        df['id'] = pd.to_numeric(df['id'], errors='coerce').fillna(0).astype(int)
        df['nombre'] = df['nombre'].astype(str).str.strip()

        # Parseo seguro del booleano evadiendo Downcasting warning
        if 'liquidable' in df.columns:
            df['liquidable'] = df['liquidable'].map(lambda x: True if pd.isna(x) else bool(x))
        else:
            df['liquidable'] = True

        df['fecha_sync'] = datetime.now()

        df_final = df[["id", "nombre", "clienteid", "liquidable", "fecha_sync"]]
        logger.info(f"📦 Maestro de vendedores listo (GSheets): {len(df_final)} registros.")
        return df_final

    except Exception as e:
        logger.error(f"❌ Error en la hoja Vendedores (Auditoría): {e}")
        return None


@task(name="Cargar Maestro Vendedores (Full Refresh)")
def load_vendedores_maestro(df: pd.DataFrame):
    if df is None or df.empty:
        return

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        # Full Refresh en tabla independiente para no tocar producción
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh_galan",
            table_name="vendedores_maestro_sp",
            batch_size=2000
        )
        logger.info("✅ Tabla 'vendedores_maestro_sp' sincronizada (Overwrite).")
    except Exception as e:
        logger.error(f"❌ Error cargando maestro en Postgres: {e}")
        raise e


@flow(name="Galan: Sync Maestro Vendedores Auditoria (Google Sheets)")
def flow_sync_vendedores_maestro_gsheets():
    logger = get_run_logger()

    try:
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
        sh = gc.open_by_key(SPREADSHEET_ID)
    except Exception as e:
        logger.error(f"❌ Falla de conexión a Google Sheets: {e}")
        return

    df = extract_vendedores_maestro(sh)
    load_vendedores_maestro(df)


if __name__ == "__main__":
    flow_sync_vendedores_maestro_gsheets()
