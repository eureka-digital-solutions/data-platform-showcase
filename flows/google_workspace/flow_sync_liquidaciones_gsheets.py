import os
import numpy as np
import pandas as pd
import gspread
from gspread_dataframe import get_as_dataframe
from prefect import task, flow, get_run_logger
from dotenv import load_dotenv, find_dotenv
from datetime import datetime
from sqlalchemy import text

# --- IMPORTACIONES DEL NÚCLEO LOCAL ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data
from flows.custom_logic.financial_tasks import refresh_financial_mvs

# Búsqueda automática del .env en la raíz
env_path = find_dotenv()
load_dotenv(env_path)
PROJECT_ROOT = os.path.dirname(env_path)

GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE", ""))
SPREADSHEET_ID = "169peXIdng-VegKLaBf6F5KLurb67RpDUZtvnMFhMwhg"


@task(name="Extraer Diccionario de Distribuidores")
def extract_distribuidores_dict() -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("📡 Obteniendo distribuidores desde DWH para lookup en memoria...")
    engine = get_dwh_engine()
    df_dist = pd.read_sql("SELECT id AS distribuidor_id, nombre FROM dwh_galan.distribuidores", engine)
    # Limpieza estándar para el merge
    df_dist['nombre_clean'] = df_dist['nombre'].astype(str).str.strip().str.upper()
    return df_dist


def extract_sheet_to_df(worksheet) -> pd.DataFrame:
    df = get_as_dataframe(worksheet, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')
    return df


@task(name="Extraer y Limpiar Liquidaciones_Cabecera")
def process_cabecera(sh: gspread.Spreadsheet, df_dist: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Procesando Liquidaciones_Cabecera...")
    try:
        ws = sh.worksheet("Liquidaciones_Cabecera")
        df = extract_sheet_to_df(ws)
        if df.empty:
            logger.warning("⚠️ La hoja Liquidaciones_Cabecera está vacía.")
            return None

        # Renombrado
        df = df.rename(columns={
            "Consecutivo Liquidacion": "consecutivo_liquidacion",
            "Distribuidor": "distribuidor_nombre"
        })

        df['consecutivo_liquidacion'] = pd.to_numeric(df['consecutivo_liquidacion'], errors='coerce')
        df = df.dropna(subset=['consecutivo_liquidacion'])
        df['consecutivo_liquidacion'] = df['consecutivo_liquidacion'].astype(int)

        # Lookup
        df['nombre_clean'] = df['distribuidor_nombre'].astype(str).str.strip().str.upper()
        df = pd.merge(df, df_dist[['nombre_clean', 'distribuidor_id']], on='nombre_clean', how='left')

        # Nulos a -1
        df['distribuidor_id'] = df['distribuidor_id'].fillna(-1).astype(int)
        df['fecha_sync'] = datetime.now()

        df_final = df[["consecutivo_liquidacion", "distribuidor_id", "fecha_sync"]]
        logger.info(f"📦 Registros válidos listos (Cabecera): {len(df_final)}")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en Cabecera: {e}")
        return None


@task(name="Extraer y Limpiar Liquidaciones_Detalle_Interno")
def process_detalle_interno(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Procesando Liquidaciones_Detalle_Interno...")
    try:
        ws = sh.worksheet("Liquidaciones_Detalle_Interno")
        df = extract_sheet_to_df(ws)
        if df.empty:
            logger.warning("⚠️ La hoja Liquidaciones_Detalle_Interno está vacía.")
            return None

        df = df.rename(columns={
            "Consecutivo Liquidacion": "consecutivo_liquidacion",
            "Factura": "factura_codigo"
        })

        df['consecutivo_liquidacion'] = pd.to_numeric(df['consecutivo_liquidacion'], errors='coerce')
        df = df.dropna(subset=['consecutivo_liquidacion', 'factura_codigo'])
        df['consecutivo_liquidacion'] = df['consecutivo_liquidacion'].astype(int)
        df['factura_codigo'] = df['factura_codigo'].astype(str).str.strip()
        df['fecha_sync'] = datetime.now()

        # Escudo duplicados
        df = df.drop_duplicates(subset=['consecutivo_liquidacion', 'factura_codigo'], keep='first')

        df_final = df[["consecutivo_liquidacion", "factura_codigo", "fecha_sync"]]
        logger.info(f"📦 Registros válidos listos (Interno): {len(df_final)}")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en Detalle Interno: {e}")
        return None


@task(name="Extraer y Limpiar Liquidaciones_Cobros")
def process_cobros(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Procesando Liquidaciones_Cobros...")
    try:
        ws = sh.worksheet("Liquidaciones_Cobros")
        df = extract_sheet_to_df(ws)
        if df.empty:
            logger.warning("⚠️ La hoja Liquidaciones_Cobros está vacía.")
            return None

        df = df.rename(columns={
            "Consecutivo Liquidacion": "consecutivo_liquidacion",
            "Tipo Documento": "tipo_documento",
            "Documento": "documento_codigo",
            "Valor Manual": "valor_manual"
        })

        df['consecutivo_liquidacion'] = pd.to_numeric(df['consecutivo_liquidacion'], errors='coerce')
        df = df.dropna(subset=['consecutivo_liquidacion'])
        df['consecutivo_liquidacion'] = df['consecutivo_liquidacion'].astype(int)

        # Regla de Negocio: Autogenerar Ajustes sin código
        # Manejamos los strings de pandas con .astype(str) asegurándonos de los null/nan
        df['documento_codigo'] = df['documento_codigo'].replace({'nan': None, 'None': None, '': None})

        mask_ajuste = (df['tipo_documento'].str.strip().str.upper() == 'AJUSTE') & (
                    df['documento_codigo'].isna() | (df['documento_codigo'] == ''))
        df.loc[mask_ajuste, 'documento_codigo'] = 'AJUSTE-SP-' + df['consecutivo_liquidacion'].astype(str)

        df = df.dropna(subset=['documento_codigo'])

        df['documento_codigo'] = df['documento_codigo'].astype(str).str.strip()
        df['tipo_documento'] = df['tipo_documento'].astype(str).str.strip()
        df['valor_manual'] = pd.to_numeric(df['valor_manual'], errors='coerce').fillna(0.0)
        df['fecha_sync'] = datetime.now()

        df_final = df[["consecutivo_liquidacion", "tipo_documento", "documento_codigo", "valor_manual", "fecha_sync"]]
        logger.info(f"📦 Registros válidos listos (Cobros): {len(df_final)}")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en Cobros: {e}")
        return None


@task(name="Extraer y Limpiar AsignaciónFacturaDistribuidor")
def process_asignacion(sh: gspread.Spreadsheet, df_dist: pd.DataFrame) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Procesando AsignaciónFacturaDistribuidor...")
    try:
        ws = sh.worksheet("AsignaciónFacturaDistribuidor")
        df = extract_sheet_to_df(ws)
        if df.empty:
            logger.warning("⚠️ La hoja AsignaciónFacturaDistribuidor está vacía.")
            return None

        df = df.rename(columns={
            "Documento": "documento",
            "Distribuidor": "distribuidor_nombre"
        })

        df = df.dropna(subset=['documento'])

        # Lookup
        df['nombre_clean'] = df['distribuidor_nombre'].astype(str).str.strip().str.upper()
        df = pd.merge(df, df_dist[['nombre_clean', 'distribuidor_id']], on='nombre_clean', how='left')

        df['distribuidor_id'] = df['distribuidor_id'].fillna(-1).astype(int)
        df['documento'] = df['documento'].astype(str).str.strip()
        df['fecha_sync'] = datetime.now()

        df_final = df[["documento", "distribuidor_id", "fecha_sync"]]
        logger.info(f"📦 Registros válidos listos (Asignación): {len(df_final)}")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en AsignaciónFacturaDistribuidor: {e}")
        return None


@task(name="Cargar Tablas a DWH")
def load_to_dwh(df_cabecera: pd.DataFrame, df_interno: pd.DataFrame, df_cobros: pd.DataFrame,
                df_asignacion: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    if df_cabecera is not None and not df_cabecera.empty:
        try:
            overwrite_data(engine=engine, df=df_cabecera, schema="dwh_galan", table_name="liquidaciones_cabecera",
                           batch_size=2000)
            logger.info("✅ Tabla 'liquidaciones_cabecera' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando liquidaciones_cabecera: {e}")

    if df_interno is not None and not df_interno.empty:
        try:
            overwrite_data(engine=engine, df=df_interno, schema="dwh_galan", table_name="liquidaciones_detalle_interno",
                           batch_size=2000)
            logger.info("✅ Tabla 'liquidaciones_detalle_interno' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando liquidaciones_detalle_interno: {e}")

    if df_cobros is not None and not df_cobros.empty:
        try:
            overwrite_data(engine=engine, df=df_cobros, schema="dwh_galan", table_name="liquidaciones_cobros",
                           batch_size=2000)
            logger.info("✅ Tabla 'liquidaciones_cobros' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando liquidaciones_cobros: {e}")

    if df_asignacion is not None and not df_asignacion.empty:
        try:
            overwrite_data(engine=engine, df=df_asignacion, schema="dwh_galan",
                           table_name="asignacion_factura_distribuidor", batch_size=2000)
            logger.info("✅ Tabla 'asignacion_factura_distribuidor' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando asignacion_factura_distribuidor: {e}")


@flow(name="Galan: Sync Liquidaciones (Google Sheets)")
def flow_sync_liquidaciones_gsheets():
    logger = get_run_logger()

    try:
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
        sh = gc.open_by_key(SPREADSHEET_ID)
    except Exception as e:
        logger.error(f"❌ Falla de conexión a Google Sheets: {e}")
        return

    # 1. Obtener Master de Distribuidores para Lookups
    df_dist = extract_distribuidores_dict()

    # 2. Procesar Hojas
    df_cabecera = process_cabecera(sh, df_dist)
    df_interno = process_detalle_interno(sh)
    df_cobros = process_cobros(sh)
    df_asignacion = process_asignacion(sh, df_dist)

    # 3. Cargar al DWH
    load_to_dwh(df_cabecera, df_interno, df_cobros, df_asignacion)

    # 4. Refrescar Vistas Materializadas si hubo cambios
    if any(df is not None and not df.empty for df in [df_cabecera, df_interno, df_cobros, df_asignacion]):
        refresh_financial_mvs()
    else:
        logger.info("💤 Sin cambios en las hojas de liquidaciones. Se omite el refresh de las vistas financieras.")


if __name__ == "__main__":
    flow_sync_liquidaciones_gsheets()
