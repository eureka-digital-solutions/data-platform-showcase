import os
import pandas as pd
import numpy as np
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
SPREADSHEET_ID = os.getenv("GSHEET_ALPER_PUC_CLASES_ID", "1BqIStDexewfClEzOIqbAJNccIp1c353i1128ztFJzHQ")


def extract_sheet_to_df(worksheet) -> pd.DataFrame:
    df = get_as_dataframe(worksheet, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')
    return df


@task(name="Extraer y Procesar Dimensión PUC Clases Alper")
def process_alper_dim_puc_clases(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Procesando MaestroCuentas para dwh.dim_puc_clases (Alper)...")
    try:
        ws = sh.worksheet("MaestroCuentas")
        df = extract_sheet_to_df(ws)
        if df.empty:
            logger.warning("⚠️ La hoja MaestroCuentas está vacía.")
            return None

        rename_map = {}
        for col in df.columns:
            c_clean = str(col).strip().lower()
            if c_clean == "pucid":
                rename_map[col] = "pucid"
            elif c_clean in ["pucnombre", "nombre_cuenta", "nombre cuenta", "nombre"]:
                rename_map[col] = "pucnombre"
            elif c_clean in ["pucnivel", "nivel"]:
                rename_map[col] = "pucnivel"
            elif c_clean == "clase":
                rename_map[col] = "clase"
            elif c_clean == "subclase":
                rename_map[col] = "subclase"
            elif c_clean in ["detalle puc", "detalle_puc"]:
                rename_map[col] = "detalle_puc"
            elif c_clean in ["categoria seguimiento", "categoria_seguimiento"]:
                rename_map[col] = "categoria_seguimiento"
            elif c_clean == "responsable":
                rename_map[col] = "responsable"
            elif c_clean == "naturaleza":
                rename_map[col] = "naturaleza"
            elif c_clean in ["se usa en balance?", "se_usa_en_balance"]:
                rename_map[col] = "se_usa_en_balance"
            elif c_clean in ["se usa en pyg?", "se_usa_en_pyg"]:
                rename_map[col] = "se_usa_en_pyg"
            elif c_clean in ["se usa para seguimiento saldo cuentas?", "se_usa_para_seguimiento_saldo_cuentas"]:
                rename_map[col] = "se_usa_para_seguimiento_saldo_cuentas"
            elif c_clean in ["auditoria_periodicidad", "periodicidad"]:
                rename_map[col] = "auditoria_periodicidad"
            elif c_clean in ["auditoria_mes_inicio", "mes_inicio"]:
                rename_map[col] = "auditoria_mes_inicio"

        df = df.rename(columns=rename_map)

        if "pucid" not in df.columns:
            logger.error("❌ No se encontró la columna 'pucid' en MaestroCuentas.")
            return None

        df["pucid"] = df["pucid"].astype(str).str.strip().str.replace(".0", "", regex=False)
        df = df[df["pucid"] != ""]
        df = df[df["pucid"] != "nan"]
        df = df.dropna(subset=["pucid"])

        cols_text = [
            "pucid", "pucnombre", "clase", "subclase",
            "detalle_puc", "categoria_seguimiento", "responsable", "naturaleza",
            "se_usa_en_balance", "se_usa_en_pyg", "se_usa_para_seguimiento_saldo_cuentas"
        ]
        cols_numeric = ["pucnivel", "auditoria_periodicidad", "auditoria_mes_inicio"]

        for col in cols_text:
            if col not in df.columns:
                df[col] = None
            else:
                df[col] = df[col].fillna("").astype(str).str.strip()

        for col in cols_numeric:
            if col not in df.columns:
                df[col] = None
            else:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        df["fecha_sync"] = datetime.now()
        cols_final = cols_text + cols_numeric + ["fecha_sync"]
        df_final = df[cols_final].drop_duplicates(subset=["pucid"])
        logger.info(f"📦 Registros válidos (dim_puc_clases Alper): {len(df_final)} cuentas.")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en process_alper_dim_puc_clases: {e}")
        return None


@task(name="Cargar DIM PUC Clases Alper a DWH")
def load_alper_dim_puc_clases_to_dwh(df_dim: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    if df_dim is not None and not df_dim.empty:
        try:
            overwrite_data(
                engine=engine,
                df=df_dim,
                schema="dwh",
                table_name="dim_puc_clases",
                batch_size=2000
            )
            logger.info("✅ Tabla 'dwh.dim_puc_clases' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando dwh.dim_puc_clases: {e}")
            raise e


@flow(name="Alper: Sync PUC Clases (Google Sheets)")
def flow_sync_alper_puc_clases(spreadsheet_id: str = SPREADSHEET_ID):
    logger = get_run_logger()
    logger.info("Iniciando sincronización de PUC Clases Alper...")

    try:
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
        sh = gc.open_by_key(spreadsheet_id)
    except Exception as e:
        logger.error(f"❌ Falla de conexión a Google Sheets: {e}")
        raise e

    df_dim = process_alper_dim_puc_clases(sh)
    load_alper_dim_puc_clases_to_dwh(df_dim)
    logger.info("🏁 Sincronización PUC Clases Alper finalizada con éxito.")


if __name__ == "__main__":
    flow_sync_alper_puc_clases()