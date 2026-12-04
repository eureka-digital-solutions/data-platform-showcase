# flows/sharepoint/flow_sync_rendimientos_material_empaque.py
import os
import pandas as pd
from datetime import datetime
from prefect import flow, task, get_run_logger
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential
from dotenv import load_dotenv, find_dotenv

# --- IMPORTACIONES DEL NÚCLEO LOCAL ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data

# Búsqueda automática del .env
load_dotenv(find_dotenv())

CLIENT_ID = os.getenv("SP_CLIENT_ID")
CLIENT_SECRET = os.getenv("SP_CLIENT_SECRET")
SITE_URL = os.getenv("SP_SITE_URL_RC")


@task(name="Extraer Maestro Componentes para Mapeo")
def get_component_mapping() -> dict:
    """Extrae Maestro_Componentes para mapear el 'Id' interno hacia el 'Title' (Código de negocio)."""
    logger = get_run_logger()
    ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))

    logger.info("📡 Obteniendo Maestro_Componentes para mapeo...")
    list_comp = ctx.web.lists.get_by_title("Maestro_Componentes")
    items_comp = list_comp.get_items().select(["Id", "Title"]).top(5000)
    ctx.load(items_comp)
    ctx.execute_query()

    df_comp = pd.DataFrame([item.properties for item in items_comp])
    if df_comp.empty:
        return {}
    return dict(zip(df_comp['Id'], df_comp['Title']))


@task(name="Pull: Extraer y Transformar Rendimientos Material Empaque")
def extract_and_transform_rendimientos(comp_map: dict):
    """Extrae la lista Rendimientos_Material_Empaque y realiza el Unpack de Material_EmpaqueId."""
    logger = get_run_logger()
    ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))

    list_name = "Rendimientos_Material_Empaque"
    logger.info(f"🔌 Extrayendo {list_name}...")

    fields = ["Material_EmpaqueId", "Unidades"]
    sp_list = ctx.web.lists.get_by_title(list_name)
    items = sp_list.get_items().select(fields).top(5000)

    ctx.load(items)
    ctx.execute_query()

    df = pd.DataFrame([item.properties for item in items])

    if df.empty:
        logger.warning(f"⚠️ La lista {list_name} no devolvió registros.")
        return None

    for col in fields:
        if col not in df.columns:
            df[col] = None

    # --- UNPACK LOOKUPS (MAPEO LOCAL) ---
    logger.info("🔄 Aplicando mapeo (Unpack) a componente_id...")
    df['componente_id'] = df['Material_EmpaqueId'].map(comp_map)

    # Limpieza de Nulos en la PK
    registros_iniciales = len(df)
    df = df.dropna(subset=['componente_id'])

    if len(df) < registros_iniciales:
        logger.warning(f"⚠️ Se descartaron {registros_iniciales - len(df)} registros por cruce fallido con Maestro_Componentes.")

    # Casteo de tipos según DDL (VARCHAR para PK, NUMERIC/float para unidades)
    df['componente_id'] = df['componente_id'].astype(str).str.strip()
    df['unidades'] = pd.to_numeric(df['Unidades'], errors='coerce').fillna(0).astype(float)
    df['fecha_sincronizacion'] = datetime.now()

    # Deduplicación estricta por PK (componente_id)
    registros_antes = len(df)
    df = df.drop_duplicates(subset=['componente_id'], keep='first')
    registros_despues = len(df)

    if registros_antes > registros_despues:
        logger.warning(f"🧹 Se eliminaron {registros_antes - registros_despues} registros duplicados de componente_id.")

    return df[["componente_id", "unidades", "fecha_sincronizacion"]]


@flow(name="Galan: Sync Rendimientos Material Empaque")
def flow_sync_rendimientos_material_empaque():
    """Flujo principal para sincronizar Rendimientos_Material_Empaque de SharePoint a DWH."""
    logger = get_run_logger()
    engine = get_dwh_engine()

    comp_map = get_component_mapping()

    if not comp_map:
        logger.error("❌ No se pudo construir el mapa de componentes. Se aborta la ejecución.")
        return

    df_rendimientos = extract_and_transform_rendimientos(comp_map)

    if df_rendimientos is not None and not df_rendimientos.empty:
        logger.info(f"📤 Cargando {len(df_rendimientos)} registros al Data Warehouse...")
        overwrite_data(
            engine=engine,
            df=df_rendimientos,
            schema="dwh_galan",
            table_name="dim_rendimientos_material_empaque"
        )
        logger.info("✅ Sincronización completada exitosamente.")
    else:
        logger.warning("💤 No se encontraron datos válidos para procesar. Se omite la carga.")


if __name__ == "__main__":
    state = flow_sync_rendimientos_material_empaque()

    if hasattr(state, 'is_failed') and state.is_failed():
        print(f"❌ EL FLUJO FALLÓ: {state.message}")
        raise Exception("Fallo en la ejecución del flujo de Prefect")