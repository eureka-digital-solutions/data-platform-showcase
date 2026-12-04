import pandas as pd
import os
from prefect import flow, task, get_run_logger
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential
from datetime import datetime

# Importaciones de la infraestructura de la plataforma de datos
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data
from dotenv import load_dotenv, find_dotenv

load_dotenv(find_dotenv())

# --- CONFIGURACIÓN DE CONEXIONES ---
CLIENT_ID = os.getenv("SP_CLIENT_ID")
CLIENT_SECRET = os.getenv("SP_CLIENT_SECRET")
SITE_URL = os.getenv("SP_SITE_URL_RC")


def get_sp_context():
    """Retorna el contexto autenticado de SharePoint."""
    return ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))


def extract_lookup_title(val):
    """Extrae el 'Title' (Código de negocio) de un objeto Lookup expandido."""
    if isinstance(val, dict):
        return val.get('Title')
    return val


def extract_lookup_id(val):
    """Extrae el ID numérico interno de un objeto Lookup estándar."""
    if isinstance(val, dict):
        return val.get('LookupId') or val.get('Id')
    return val


@task(name="Extraer Categorías MDO")
def extract_categorias_mdo():
    logger = get_run_logger()
    logger.info("🔌 Extrayendo SharePoint: Categorias_MDO ...")

    ctx = get_sp_context()
    sp_list = ctx.web.lists.get_by_title("Categorias_MDO")

    items = sp_list.get_items().select(["ID", "Title"]).top(5000)
    ctx.load(items)
    ctx.execute_query()

    df = pd.DataFrame([item.properties for item in items])
    if df.empty:
        logger.warning("⚠️ La lista Categorias_MDO está vacía.")
        return None

    df = df.rename(columns={"ID": "id", "Title": "nombre_categoria"})
    df['id'] = pd.to_numeric(df['id'], errors='coerce').fillna(0).astype(int)
    df['fecha_sync'] = datetime.now()

    return df[["id", "nombre_categoria", "fecha_sync"]]


@task(name="Extraer Áreas de Producción")
def extract_produccion_areas():
    logger = get_run_logger()
    logger.info("🔌 Extrayendo SharePoint: Produccion_Areas ...")

    ctx = get_sp_context()
    sp_list = ctx.web.lists.get_by_title("Produccion_Areas")

    items = sp_list.get_items().select(["ID", "Title", "No_Empleados", "Categoria_MDO0Id"]).top(5000)
    ctx.load(items)
    ctx.execute_query()

    df = pd.DataFrame([item.properties for item in items])
    if df.empty:
        logger.warning("⚠️ La lista Produccion_Areas está vacía.")
        return None

    df = df.rename(columns={
        "ID": "id",
        "Title": "nombre_area",
        "No_Empleados": "no_empleados",
        "Categoria_MDO0Id": "categoria_mdo_id"
    })

    df['categoria_mdo_id'] = df['categoria_mdo_id'].apply(extract_lookup_id)

    df['id'] = pd.to_numeric(df['id'], errors='coerce').fillna(0).astype(int)
    df['no_empleados'] = pd.to_numeric(df['no_empleados'], errors='coerce').fillna(0).astype(int)
    df['categoria_mdo_id'] = pd.to_numeric(df['categoria_mdo_id'], errors='coerce').fillna(0).astype(int)
    df['fecha_sync'] = datetime.now()

    return df[["id", "nombre_area", "no_empleados", "categoria_mdo_id", "fecha_sync"]]


@task(name="Extraer Relación Categorías y Sublíneas")
def extract_categorias_mdo_sublineas():
    logger = get_run_logger()
    logger.info("🔌 Extrayendo SharePoint: Categorias_MDO_Sublineas ...")

    ctx = get_sp_context()
    sp_list = ctx.web.lists.get_by_title("Categorias_MDO_Sublineas")

    # Preparamos el expand para acceder al Maestro_Sublineas directamente
    lookup_sub = "Sublinea"
    fields = ["ID", f"{lookup_sub}/Title", "Categoria_MDOId"]

    items = sp_list.get_items().select(fields).expand([lookup_sub]).top(5000)
    ctx.load(items)
    ctx.execute_query()

    df = pd.DataFrame([item.properties for item in items])
    if df.empty:
        logger.warning("⚠️ La lista Categorias_MDO_Sublineas está vacía.")
        return None

    df = df.rename(columns={
        "ID": "id",
        "Categoria_MDOId": "categoria_mdo_id"
    })

    # Unpack usando .expand() para sublinea (extrae el Title, ej. '203')
    df['sublinea_id'] = df[lookup_sub].apply(extract_lookup_title)

    # Unpack del ID numérico para Categoria_MDO
    df['categoria_mdo_id'] = df['categoria_mdo_id'].apply(extract_lookup_id)

    # Casteos finales
    df['id'] = pd.to_numeric(df['id'], errors='coerce').fillna(0).astype(int)
    df['sublinea_id'] = df['sublinea_id'].astype(str).str.strip()
    df['categoria_mdo_id'] = pd.to_numeric(df['categoria_mdo_id'], errors='coerce').fillna(0).astype(int)
    df['fecha_sync'] = datetime.now()

    return df[["id", "sublinea_id", "categoria_mdo_id", "fecha_sync"]]


@task(name="Cargar Tabla DWH (Full Refresh)")
def load_full_refresh(df: pd.DataFrame, table_name: str):
    if df is None or df.empty:
        return

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh_galan",
            table_name=table_name,
            batch_size=2000
        )
        logger.info(f"✅ Tabla '{table_name}' sincronizada exitosamente en modo Truncate/Insert.")
    except Exception as e:
        logger.error(f"❌ Error durante la carga full refresh de '{table_name}': {e}")
        raise e


@flow(name="Sync SharePoint: Maestros MDO y Prorrateo")
def flow_sync_prorrateo_costos():
    """
    Flujo para integrar las listas de SharePoint utilizando .expand() para cruces nativos.
    """
    # 1. Sincronizar Categorías MDO
    df_cat = extract_categorias_mdo()
    load_full_refresh(df_cat, "categorias_mdo")

    # 2. Sincronizar Áreas de Producción
    df_areas = extract_produccion_areas()
    load_full_refresh(df_areas, "produccion_areas")

    # 3. Sincronizar Relación Categorías y Sublíneas
    df_rel = extract_categorias_mdo_sublineas()
    load_full_refresh(df_rel, "categorias_mdo_sublineas")


if __name__ == "__main__":
    flow_sync_prorrateo_costos()