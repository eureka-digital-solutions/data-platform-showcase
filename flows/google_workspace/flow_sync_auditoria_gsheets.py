import os
import numpy as np
import pandas as pd
import gspread
from gspread_dataframe import get_as_dataframe
from prefect import task, flow, get_run_logger
from dotenv import load_dotenv, find_dotenv
from datetime import datetime

# --- IMPORTACIONES LOCALES ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data
from flows.custom_logic.accounting_tasks import refresh_accounting_view

# Configuración de variables de entorno
env_path = find_dotenv()
load_dotenv(env_path)
PROJECT_ROOT = os.path.dirname(env_path)

GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE", ""))
SPREADSHEET_ID = "1CN7W3IUbf36yTn3-B29aj0U-GsStOnJVyLwCxW9O3T8"


def extract_sheet_to_df(worksheet) -> pd.DataFrame:
    df = get_as_dataframe(worksheet, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')
    return df


@task(name="Extraer y Procesar Dimensión PUC Clases")
def process_dim_puc_clases(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Procesando MaestroCuentas para dim_puc_clases...")
    try:
        ws = sh.worksheet("MaestroCuentas")
        df = extract_sheet_to_df(ws)
        if df.empty:
            logger.warning("⚠️ La hoja MaestroCuentas está vacía.")
            return None

        # Mapeo flexible de columnas para cubrir variaciones en headers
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

        # Conversión de tipos numéricos
        if "pucnivel" in df.columns:
            df["pucnivel"] = pd.to_numeric(df["pucnivel"], errors="coerce")
        else:
            df["pucnivel"] = None

        if "auditoria_periodicidad" in df.columns:
            df["auditoria_periodicidad"] = pd.to_numeric(df["auditoria_periodicidad"], errors="coerce")
        else:
            df["auditoria_periodicidad"] = None

        if "auditoria_mes_inicio" in df.columns:
            df["auditoria_mes_inicio"] = pd.to_numeric(df["auditoria_mes_inicio"], errors="coerce")
        else:
            df["auditoria_mes_inicio"] = None

        cols_expected = [
            "pucid", "pucnombre", "pucnivel", "clase", "subclase",
            "detalle_puc", "categoria_seguimiento", "responsable", "naturaleza",
            "se_usa_en_balance", "se_usa_en_pyg", "se_usa_para_seguimiento_saldo_cuentas",
            "auditoria_periodicidad", "auditoria_mes_inicio"
        ]

        for col in cols_expected:
            if col not in df.columns:
                df[col] = None
            elif df[col].dtype == object:
                df[col] = df[col].fillna("").astype(str).str.strip()

        df["fecha_sync"] = datetime.now()
        df_final = df[cols_expected + ["fecha_sync"]].drop_duplicates(subset=["pucid"])
        logger.info(f"📦 Registros válidos (dim_puc_clases): {len(df_final)} cuentas.")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en process_dim_puc_clases: {e}")
        return None


@task(name="Cargar DIM PUC Clases a DWH")
def load_dim_puc_clases_to_dwh(df_dim: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    if df_dim is not None and not df_dim.empty:
        try:
            overwrite_data(
                engine=engine,
                df=df_dim,
                schema="dwh_galan",
                table_name="dim_puc_clases",
                batch_size=2000
            )
            logger.info("✅ Tabla 'dwh_galan.dim_puc_clases' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando dim_puc_clases: {e}")
            raise e


@task(name="Extraer y Procesar Maestro de Cuentas")
def process_maestro_cuentas(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Procesando MaestroCuentas (Filtro Auditoría Activa)...")
    try:
        ws = sh.worksheet("MaestroCuentas")
        df = extract_sheet_to_df(ws)
        if df.empty:
            logger.warning("⚠️ La hoja MaestroCuentas está vacía.")
            return None

        # Renombrado estándar de las columnas conocidas
        rename_map = {
            "pucid": "pucid",
            "pucnombre": "nombre_cuenta",
            "Responsable": "responsable",
            "Auditoria_Periodicidad": "auditoria_periodicidad",
            "Auditoria_Mes_Inicio": "auditoria_mes_inicio",
            "Observaciones": "observaciones"
        }
        df = df.rename(columns=rename_map)

        df['pucid'] = df['pucid'].astype(str).str.strip()
        df = df[df['pucid'] != '']
        df['pucid'] = df['pucid'].str.replace('.0', '', regex=False)

        df['auditoria_periodicidad'] = pd.to_numeric(df['auditoria_periodicidad'], errors='coerce')
        df['auditoria_mes_inicio'] = pd.to_numeric(df['auditoria_mes_inicio'], errors='coerce')

        # Filtro de seguridad (solo cuentas con auditoría programada)
        df = df[df['auditoria_periodicidad'] > 0]

        df['auditoria_activa'] = True
        df['responsable'] = df['responsable'].fillna("Sin Asignar")
        df['observaciones'] = df['observaciones'].fillna("")
        df['fecha_sync'] = datetime.now()

        cols_to_keep = ["pucid", "nombre_cuenta", "responsable", "auditoria_periodicidad",
                        "auditoria_mes_inicio", "auditoria_activa", "observaciones", "fecha_sync"]

        for col in cols_to_keep:
            if col not in df.columns:
                df[col] = None

        df_final = df[cols_to_keep]
        logger.info(f"📦 Registros válidos (Maestro Auditoría): {len(df_final)}")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en MaestroCuentas: {e}")
        return None


@task(name="Extraer y Procesar Registros de Auditoría")
def process_registros_auditorias(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Procesando Registros_Auditorias...")
    try:
        ws = sh.worksheet("Registros_Auditorias")
        df = extract_sheet_to_df(ws)
        if df.empty:
            logger.warning("⚠️ La hoja Registros_Auditorias está vacía.")
            return None

        col_names = df.columns.tolist()
        rename_map = {}
        for col in col_names:
            c_low = col.lower()
            if "cuenta" in c_low: rename_map[col] = "cuenta_raw"
            if "valor" in c_low and "auditado" in c_low: rename_map[col] = "valor_auditado_manual"
            if "justificaci" in c_low: rename_map[col] = "justificacion"
            if "fecha" in c_low or "periodo" in c_low: rename_map[col] = "periodo_objetivo"
            if "inconsistencia" in c_low: rename_map[col] = "auditoria_con_inconsistencia"

        df = df.rename(columns=rename_map)

        def extract_pucid(val):
            if pd.isna(val): return None
            return str(val).split('-')[0].strip()

        df['pucid'] = df['cuenta_raw'].apply(extract_pucid)
        df = df.dropna(subset=['pucid'])
        df['pucid'] = df['pucid'].replace({'None': '', 'nan': ''})
        df = df[df['pucid'] != '']

        df['periodo_objetivo'] = pd.to_datetime(df['periodo_objetivo'], errors='coerce')
        df = df.dropna(subset=['periodo_objetivo'])
        df['periodo_objetivo'] = df['periodo_objetivo'].dt.strftime('%Y%m')

        def clean_numeric(val):
            if pd.isna(val) or val == '': return 0.0
            if isinstance(val, (int, float)): return float(val)
            val = str(val).strip()
            if ',' in val and '.' in val:
                last_comma = val.rfind(',')
                last_dot = val.rfind('.')
                if last_comma > last_dot:
                    val = val.replace('.', '').replace(',', '.')
                else:
                    val = val.replace(',', '')
            else:
                val = val.replace(',', '.')
            try:
                return float(val)
            except:
                return 0.0

        df['valor_auditado_manual'] = df['valor_auditado_manual'].apply(clean_numeric)

        if 'auditoria_con_inconsistencia' in df.columns:
            inconsistencia_str = df['auditoria_con_inconsistencia'].astype(str).str.strip().str.lower()
            df['auditoria_con_inconsistencia'] = inconsistencia_str.isin(['true', 'si', 'sí', 'yes', '1', 't', 'y'])
        else:
            df['auditoria_con_inconsistencia'] = False

        if 'justificacion' not in df.columns:
            df['justificacion'] = "Sin justificación"
        else:
            df['justificacion'] = df['justificacion'].fillna("Sin justificación")

        df = df.reset_index(drop=True)
        df['id_sharepoint'] = df.index + 1
        df['fecha_registro'] = datetime.now()
        df['fecha_sync'] = datetime.now()

        cols_to_keep = ["id_sharepoint", "pucid", "periodo_objetivo", "valor_auditado_manual",
                        "justificacion", "fecha_registro", "auditoria_con_inconsistencia", "fecha_sync"]

        df_final = df[cols_to_keep]
        logger.info(f"📦 Registros válidos (Logs Auditoría): {len(df_final)}")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en Registros_Auditorias: {e}")
        return None


@task(name="Cargar Maestro a DWH")
def load_maestro_to_dwh(df_maestro: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    if df_maestro is not None and not df_maestro.empty:
        try:
            overwrite_data(engine=engine, df=df_maestro, schema="dwh_galan", table_name="maestro_cuentas_auditadas",
                           batch_size=2000)
            logger.info("✅ Tabla 'maestro_cuentas_auditadas' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando maestro_cuentas_auditadas: {e}")


@task(name="Cargar Logs a DWH")
def load_logs_to_dwh(df_logs: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    if df_logs is not None and not df_logs.empty:
        try:
            overwrite_data(engine=engine, df=df_logs, schema="dwh_galan", table_name="audit_log_entries",
                           batch_size=2000)
            logger.info("✅ Tabla 'audit_log_entries' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando audit_log_entries: {e}")


@flow(name="Galan: Sync Maestro Cuentas (Google Sheets)")
def flow_sync_maestro_gsheets():
    logger = get_run_logger()

    try:
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
        sh = gc.open_by_key(SPREADSHEET_ID)
    except Exception as e:
        logger.error(f"❌ Falla de conexión a Google Sheets: {e}")
        return

    # 1. Sincronización de la dimensión completa para Power BI
    df_dim = process_dim_puc_clases(sh)
    load_dim_puc_clases_to_dwh(df_dim)

    # 2. Sincronización del maestro de auditoría (41 cuentas)
    df_maestro = process_maestro_cuentas(sh)
    load_maestro_to_dwh(df_maestro)

    if df_maestro is not None and not df_maestro.empty:
        refresh_accounting_view()
    else:
        logger.info("💤 Sin datos nuevos de maestro. Se omite el refresh.")


@flow(name="Galan: Sync Audit Logs (Google Sheets)")
def flow_sync_audit_logs_gsheets():
    logger = get_run_logger()

    try:
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
        sh = gc.open_by_key(SPREADSHEET_ID)
    except Exception as e:
        logger.error(f"❌ Falla de conexión a Google Sheets: {e}")
        return

    df_logs = process_registros_auditorias(sh)
    load_logs_to_dwh(df_logs)

    if df_logs is not None and not df_logs.empty:
        refresh_accounting_view()
    else:
        logger.info("💤 Sin datos nuevos de auditoría. Se omite el refresh.")


if __name__ == "__main__":
    flow_sync_maestro_gsheets()
    flow_sync_audit_logs_gsheets()
