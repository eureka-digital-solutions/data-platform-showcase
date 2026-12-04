import pandas as pd
import os
from prefect import flow, task, get_run_logger
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential
from datetime import datetime, timedelta
from sqlalchemy import text

# --- IMPORTACIONES DE TU ARQUITECTURA ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data, upsert_data
from dotenv import load_dotenv
from flows.custom_logic.financial_tasks import refresh_financial_mvs

load_dotenv()

# --- CONFIGURACIÓN ---
CLIENT_ID = os.getenv("SP_CLIENT_ID")
CLIENT_SECRET = os.getenv("SP_CLIENT_SECRET")
SITE_URL = os.getenv("SP_SITE_URL")

LISTA_CABECERA = "Liquidaciones_Cabecera"
LISTA_INTERNO = "Liquidaciones_Detalle_Interno"
LISTA_COBROS = "Liquidaciones_Cobros"
LISTA_ASIGNACION = "AsignaciónFacturaDistribuidor"


def extract_lookup_value(val):
    """
    Desempaqueta el diccionario de un campo Lookup de SharePoint.
    Busca el campo de interés (Consecutivo_Liquidacion) o su fallback (Title).
    """
    if isinstance(val, dict):
        res = val.get("Consecutivo_Liquidacion") or val.get("Title")
        return res
    return val


def extract_lookup_title(val):
    """Extrae explícitamente el campo Title de un objeto expandido de SharePoint."""
    if isinstance(val, dict):
        return val.get("Title")
    return val


@task(name="Extraer Liquidaciones Cabecera")
def extract_cabecera(ctx: ClientContext):
    logger = get_run_logger()
    logger.info(f"🔌 Extrayendo SP: {LISTA_CABECERA} ...")

    try:
        sp_list = ctx.web.lists.get_by_title(LISTA_CABECERA)

        lookup_col = "Distribuidor"

        fields = [
            "Consecutivo_Liquidacion",
            f"{lookup_col}/Title"
        ]

        items = sp_list.get_items().select(fields).expand([lookup_col]).top(5000)
        ctx.load(items)
        ctx.execute_query()

        data = [item.properties for item in items]
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning(f"⚠️ La lista {LISTA_CABECERA} está vacía.")
            return None

        if lookup_col in df.columns:
            df[lookup_col] = df[lookup_col].apply(extract_lookup_title)

        df = df.rename(columns={
            "Consecutivo_Liquidacion": "consecutivo_liquidacion",
            "Distribuidor": "distribuidor_id"
        })

        df['consecutivo_liquidacion'] = pd.to_numeric(df['consecutivo_liquidacion'], errors='coerce')
        df['distribuidor_id'] = pd.to_numeric(df['distribuidor_id'], errors='coerce')
        df = df.dropna(subset=['consecutivo_liquidacion'])

        df['consecutivo_liquidacion'] = df['consecutivo_liquidacion'].astype(int)
        df['distribuidor_id'] = df['distribuidor_id'].fillna(-1).astype(int)
        df['fecha_sync'] = datetime.now()

        df_final = df[["consecutivo_liquidacion", "distribuidor_id", "fecha_sync"]]
        logger.info(f"📦 Registros válidos listos (Cabecera): {len(df_final)}")
        return df_final

    except Exception as e:
        logger.error(f"❌ Error en {LISTA_CABECERA}: {e}")
        return None


@task(name="Extraer Liquidaciones Detalle Interno")
def extract_detalle_interno(ctx: ClientContext):
    logger = get_run_logger()
    logger.info(f"🔌 Extrayendo SP: {LISTA_INTERNO} ...")

    try:
        sp_list = ctx.web.lists.get_by_title(LISTA_INTERNO)

        lookup_col = "Consecutivo_Liquidacion"
        fields = [
            "Title",
            f"{lookup_col}/Consecutivo_Liquidacion",
            f"{lookup_col}/Title"
        ]

        items = sp_list.get_items().select(fields).expand([lookup_col]).top(5000)
        ctx.load(items)
        ctx.execute_query()

        data = [item.properties for item in items]
        df = pd.DataFrame(data)

        if df.empty:
            logger.info(f"✅ No hay registros nuevos en {LISTA_INTERNO}.")
            return None

        if lookup_col in df.columns:
            df[lookup_col] = df[lookup_col].apply(extract_lookup_value)

        df = df.rename(columns={
            "Title": "factura_codigo",
            "Consecutivo_Liquidacion": "consecutivo_liquidacion"
        })

        df['consecutivo_liquidacion'] = pd.to_numeric(df['consecutivo_liquidacion'], errors='coerce')
        df = df.dropna(subset=['consecutivo_liquidacion', 'factura_codigo'])

        df['consecutivo_liquidacion'] = df['consecutivo_liquidacion'].astype(int)
        df['factura_codigo'] = df['factura_codigo'].astype(str).str.strip()
        df['fecha_sync'] = datetime.now()

        # --- ESCUDO CONTRA DUPLICADOS DE SHAREPOINT ---
        df = df.drop_duplicates(subset=['consecutivo_liquidacion', 'factura_codigo'], keep='first')

        df_final = df[["consecutivo_liquidacion", "factura_codigo", "fecha_sync"]]
        logger.info(f"📦 Registros válidos listos (Interno): {len(df_final)}")
        return df_final

    except Exception as e:
        logger.error(f"❌ Error en {LISTA_INTERNO}: {e}")
        return None


@task(name="Extraer Liquidaciones Cobros")
def extract_cobros(ctx: ClientContext):
    logger = get_run_logger()
    logger.info(f"🔌 Extrayendo SP: {LISTA_COBROS} ...")

    try:
        sp_list = ctx.web.lists.get_by_title(LISTA_COBROS)

        lookup_col = "Consecutivo_Liquidacion"
        fields = [
            "Title",
            "Tipo_Documento",
            "Valor_Manual",
            f"{lookup_col}/Consecutivo_Liquidacion",
            f"{lookup_col}/Title"
        ]

        items = sp_list.get_items().select(fields).expand([lookup_col]).top(5000)
        ctx.load(items)
        ctx.execute_query()

        data = [item.properties for item in items]
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning(f"⚠️ La lista {LISTA_COBROS} está vacía.")
            return None

        if lookup_col in df.columns:
            df[lookup_col] = df[lookup_col].apply(extract_lookup_value)

        df = df.rename(columns={
            "Title": "documento_codigo",
            "Tipo_Documento": "tipo_documento",
            "Valor_Manual": "valor_manual",
            "Consecutivo_Liquidacion": "consecutivo_liquidacion"
        })

        df['consecutivo_liquidacion'] = pd.to_numeric(df['consecutivo_liquidacion'], errors='coerce')
        df = df.dropna(subset=['consecutivo_liquidacion'])

        df.loc[(df['tipo_documento'] == 'Ajuste') & (df['documento_codigo'].isna() | (
                df['documento_codigo'] == '')), 'documento_codigo'] = 'AJUSTE-SP-' + df[
            'consecutivo_liquidacion'].astype(str)

        df = df.dropna(subset=['documento_codigo'])

        df['consecutivo_liquidacion'] = df['consecutivo_liquidacion'].astype(int)
        df['documento_codigo'] = df['documento_codigo'].astype(str).str.strip()
        df['tipo_documento'] = df['tipo_documento'].astype(str).str.strip()
        df['valor_manual'] = pd.to_numeric(df['valor_manual'], errors='coerce').fillna(0.0)
        df['fecha_sync'] = datetime.now()

        df_final = df[["consecutivo_liquidacion", "tipo_documento", "documento_codigo", "valor_manual", "fecha_sync"]]
        logger.info(f"📦 Registros válidos listos (Cobros): {len(df_final)}")
        return df_final

    except Exception as e:
        logger.error(f"❌ Error en {LISTA_COBROS}: {e}")
        return None


@task(name="Extraer Asignacion Facturas")
def extract_asignacion(ctx: ClientContext):
    logger = get_run_logger()
    logger.info(f"🔌 Extrayendo SP: {LISTA_ASIGNACION} ...")

    try:
        sp_list = ctx.web.lists.get_by_title(LISTA_ASIGNACION)

        lookup_col = "Distribuidor"
        fields = [
            "Documento",
            f"{lookup_col}/Title"
        ]

        items = sp_list.get_items().select(fields).expand([lookup_col]).top(5000)
        ctx.load(items)
        ctx.execute_query()

        data = [item.properties for item in items]
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning(f"⚠️ La lista {LISTA_ASIGNACION} está vacía.")
            return None

        if lookup_col in df.columns:
            df[lookup_col] = df[lookup_col].apply(extract_lookup_title)

        df = df.rename(columns={
            "Documento": "documento",
            "Distribuidor": "distribuidor_id"
        })

        df['distribuidor_id'] = pd.to_numeric(df['distribuidor_id'], errors='coerce')
        df = df.dropna(subset=['documento'])

        df['distribuidor_id'] = df['distribuidor_id'].fillna(-1).astype(int)
        df['documento'] = df['documento'].astype(str).str.strip()
        df['fecha_sync'] = datetime.now()

        df_final = df[["documento", "distribuidor_id", "fecha_sync"]]
        logger.info(f"📦 Registros válidos listos (Asignación): {len(df_final)}")
        return df_final

    except Exception as e:
        logger.error(f"❌ Error en {LISTA_ASIGNACION}: {e}")
        return None


@task(name="Cargar Tablas a DWH")
def load_to_dwh(df_cabecera: pd.DataFrame, df_interno: pd.DataFrame, df_cobros: pd.DataFrame,
                df_asignacion: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    if df_cabecera is not None and not df_cabecera.empty:
        try:
            overwrite_data(
                engine=engine,
                df=df_cabecera,
                schema="dwh_galan",
                table_name="liquidaciones_cabecera",
                batch_size=2000
            )
            logger.info("✅ Tabla 'liquidaciones_cabecera' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando liquidaciones_cabecera: {e}")
            raise e

    if df_interno is not None and not df_interno.empty:
        try:
            overwrite_data(
                engine=engine,
                df=df_interno,
                schema="dwh_galan",
                table_name="liquidaciones_detalle_interno",
                batch_size=2000
            )
            logger.info("✅ Tabla 'liquidaciones_detalle_interno' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando liquidaciones_detalle_interno: {e}")
            raise e

    if df_cobros is not None and not df_cobros.empty:
        try:
            overwrite_data(
                engine=engine,
                df=df_cobros,
                schema="dwh_galan",
                table_name="liquidaciones_cobros",
                batch_size=2000
            )
            logger.info("✅ Tabla 'liquidaciones_cobros' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando liquidaciones_cobros: {e}")
            raise e

    if df_asignacion is not None and not df_asignacion.empty:
        try:
            overwrite_data(
                engine=engine,
                df=df_asignacion,
                schema="dwh_galan",
                table_name="asignacion_factura_distribuidor",
                batch_size=2000
            )
            logger.info("✅ Tabla 'asignacion_factura_distribuidor' sincronizada (Overwrite).")
        except Exception as e:
            logger.error(f"❌ Error cargando asignacion_factura_distribuidor: {e}")
            raise e


@flow(name="Sync SharePoint: Liquidaciones")
def flow_sync_liquidaciones():
    logger = get_run_logger()

    try:
        ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))
    except Exception as e:
        logger.error(f"❌ Falla de autenticación con SharePoint: {e}")
        return

    df_cabecera = extract_cabecera(ctx)
    df_interno = extract_detalle_interno(ctx)
    df_cobros = extract_cobros(ctx)
    df_asignacion = extract_asignacion(ctx)

    load_to_dwh(df_cabecera, df_interno, df_cobros, df_asignacion)

    if any(df is not None and not df.empty for df in [df_cabecera, df_interno, df_cobros, df_asignacion]):
        refresh_financial_mvs()
    else:
        logger.info("💤 Sin cambios manuales. Se omite el refresh de las vistas.")


if __name__ == "__main__":
    flow_sync_liquidaciones()