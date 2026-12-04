import os
import pandas as pd
import gspread
from gspread_dataframe import get_as_dataframe
from prefect import task, flow, get_run_logger
from dotenv import load_dotenv, find_dotenv

# --- IMPORTACIONES LOCALES ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data

# Configuración de variables de entorno
env_path = find_dotenv()
load_dotenv(env_path)
PROJECT_ROOT = os.path.dirname(env_path)
GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE", ""))

# ID del Google Sheets recién proporcionado
SPREADSHEET_ID = "10FumsJi-oQ_ra9qmYKtdgAhZJFm0WW0O45CWsHT5W_s"


@task(name="Extraer Configuración de Alertas (GSheets)")
def extract_sheets(sh: gspread.Spreadsheet):
    logger = get_run_logger()
    dataframes = {}

    sheets_to_extract = {
        "Bots": "cfg_bots",
        "Destinatarios": "cfg_destinatarios",
        "Alertas_Config": "cfg_alertas",
        "Suscripciones": "cfg_suscripciones"
    }

    for sheet_name, table_name in sheets_to_extract.items():
        logger.info(f"🔌 Procesando hoja '{sheet_name}'...")
        try:
            ws = sh.worksheet(sheet_name)
            df = get_as_dataframe(ws, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')

            if df.empty:
                logger.warning(f"⚠️ La hoja {sheet_name} está vacía.")
                continue

            # Limpieza básica
            df.columns = [c.lower().strip() for c in df.columns]

            # Casteo de is_active a booleano (Evitando FutureWarning de Pandas y espacios extra)
            if 'is_active' in df.columns:
                df['is_active'] = ~df['is_active'].astype(str).str.strip().str.upper().isin(
                    ['FALSE', '0', '0.0', 'F', 'NO'])

            # Para Destinatarios, chat_id debe ser string
            if 'chat_id' in df.columns:
                df['chat_id'] = df['chat_id'].astype(str).str.replace(r'\.0$', '', regex=True)

            dataframes[table_name] = df
            logger.info(f"📦 Extraídos {len(df)} registros para {table_name}")

        except Exception as e:
            logger.error(f"❌ Error en la hoja {sheet_name}: {e}")

    # --- UX Mapping (Low-Code) ---
    # Si el usuario escribió el nombre en Suscripciones en vez del ID, hacemos la traducción dinámica.
    if 'cfg_destinatarios' in dataframes and 'cfg_suscripciones' in dataframes:
        df_dest = dataframes['cfg_destinatarios']
        df_susc = dataframes['cfg_suscripciones']

        if 'nombre' in df_dest.columns and 'user_id' in df_dest.columns:
            name_to_id = dict(zip(df_dest['nombre'].astype(str).str.lower().str.strip(), df_dest['user_id']))

            def resolve_user_id(val):
                val_clean = str(val).lower().strip()
                return name_to_id.get(val_clean, val)

            df_susc['user_id'] = df_susc['user_id'].apply(resolve_user_id)
            dataframes['cfg_suscripciones'] = df_susc
            logger.info("🧠 Mapeo inteligente aplicado: Nombres convertidos a user_id en Suscripciones.")

    return dataframes


@task(name="Cargar Configuración al DWH (Full Refresh)")
def load_config(dataframes: dict):
    if not dataframes:
        return

    logger = get_run_logger()
    engine = get_dwh_engine()

    # El orden importa por las llaves foráneas (FKs)
    load_order = ["cfg_bots", "cfg_destinatarios", "cfg_alertas", "cfg_suscripciones"]

    for table_name in load_order:
        if table_name in dataframes:
            df = dataframes[table_name]
            try:
                overwrite_data(
                    engine=engine,
                    df=df,
                    schema="dwh_galan",
                    table_name=table_name,
                    batch_size=1000
                )
                logger.info(f"✅ Tabla '{table_name}' sincronizada (Overwrite).")
            except Exception as e:
                logger.error(f"❌ Error cargando {table_name} en Postgres: {e}")
                raise e


@flow(name="Galan: Sync Configuración Alertas CEP (Google Sheets)")
def flow_sync_config_alertas():
    logger = get_run_logger()

    try:
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
        sh = gc.open_by_key(SPREADSHEET_ID)
    except Exception as e:
        logger.error(f"❌ Falla de conexión a Google Sheets: {e}")
        return

    dfs = extract_sheets(sh)
    load_config(dfs)


if __name__ == "__main__":
    flow_sync_config_alertas()
