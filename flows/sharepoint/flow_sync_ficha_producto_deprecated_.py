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


@task(name="Extraer Maestros para Mapeo")
def get_sp_mappings() -> tuple:
    """
    Extrae Maestro_Productos y Maestro_Componentes para crear diccionarios de traducción.
    Mapea el 'Id' interno de SharePoint hacia el 'Title' (Código de negocio).
    """
    logger = get_run_logger()
    ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))

    # 1. Mapeo de Productos
    logger.info("📡 Obteniendo Maestro_Productos para mapeo...")
    list_prod = ctx.web.lists.get_by_title("Maestro_Productos")
    items_prod = list_prod.get_items().select(["Id", "Title"]).top(5000)
    ctx.load(items_prod)
    ctx.execute_query()

    df_prod = pd.DataFrame([item.properties for item in items_prod])
    prod_map = dict(zip(df_prod['Id'], df_prod['Title']))

    # 2. Mapeo de Componentes
    logger.info("📡 Obteniendo Maestro_Componentes para mapeo...")
    list_comp = ctx.web.lists.get_by_title("Maestro_Componentes")
    items_comp = list_comp.get_items().select(["Id", "Title"]).top(5000)
    ctx.load(items_comp)
    ctx.execute_query()

    df_comp = pd.DataFrame([item.properties for item in items_comp])
    comp_map = dict(zip(df_comp['Id'], df_comp['Title']))

    return prod_map, comp_map


@task(name="Pull: Extraer y Transformar Ficha Producto")
def extract_and_transform_ficha_producto(prod_map: dict, comp_map: dict):
    """
    Extrae la lista principal y usa los diccionarios locales para hacer el Unpack
    de los campos ProductoId, Material_EmpaqueId, Unidad y SubproductoId.
    """
    logger = get_run_logger()
    ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))

    list_name = "Ficha_Tecnica_Producto"
    logger.info(f"🔌 Extrayendo {list_name}...")

    # Se incluyen los nuevos campos en la solicitud a SP
    fields = [
        "ProductoId", "Material_EmpaqueId", "Cantidad", "Unidad",
        "SubproductoId", "Categor_x00ed_a", "Subproducto_Cantidad"
    ]
    sp_list = ctx.web.lists.get_by_title(list_name)
    items = sp_list.get_items().select(fields).top(5000)

    ctx.load(items)
    ctx.execute_query()

    df = pd.DataFrame([item.properties for item in items])

    if df.empty:
        logger.warning(f"⚠️ La lista {list_name} no devolvió registros.")
        return None

    # Control de seguridad: Si la columna es enteramente NULL en SP, la API omite la llave en el JSON.
    # Esto inicializa las columnas ausentes como nulas para evitar KeyError.
    for col in fields:
        if col not in df.columns:
            df[col] = None

    # --- UNPACK LOOKUPS (MAPEO LOCAL) ---
    logger.info("🔄 Aplicando mapeo (Unpack) a los códigos de negocio...")
    df['producto_id'] = df['ProductoId'].map(prod_map)
    df['componente_id'] = df['Material_EmpaqueId'].map(comp_map)
    df['subproducto_id'] = df['SubproductoId'].map(prod_map)

    # Limpieza de Nulos (PK: producto y componente)
    registros_iniciales = len(df)
    df = df.dropna(subset=['producto_id', 'componente_id'])

    if len(df) < registros_iniciales:
        logger.warning(
            f"⚠️ Se descartaron {registros_iniciales - len(df)} registros por cruce fallido con los maestros.")

    # Casteo de tipos según DDL
    df['producto_id'] = df['producto_id'].astype(str).str.strip()
    df['componente_id'] = df['componente_id'].astype(str).str.strip()
    df['cantidad'] = pd.to_numeric(df['Cantidad'], errors='coerce').fillna(0).astype(float)

    # Casteo de subproducto_cantidad (float sin imputación de nulos)
    df['subproducto_cantidad'] = pd.to_numeric(df['Subproducto_Cantidad'], errors='coerce').astype(float)

    # Casteo de nuevos campos con limpieza de cadenas nulas para BD
    def clean_string_col(val):
        if pd.isna(val) or str(val).strip() in ['nan', 'None', '']:
            return None
        return str(val).strip()

    df['unidad'] = df['Unidad'].apply(clean_string_col)
    df['subproducto_id'] = df['subproducto_id'].apply(clean_string_col)
    df['categoria'] = df['Categor_x00ed_a'].apply(clean_string_col)

    df['fecha_sincronizacion'] = datetime.now()

    # Deduplicación por PK
    registros_antes = len(df)
    df = df.drop_duplicates(subset=['producto_id', 'componente_id'], keep='first')
    registros_despues = len(df)

    if registros_antes > registros_despues:
        logger.warning(
            f"🧹 Se eliminaron {registros_antes - registros_despues} registros duplicados de la misma mezcla Producto-Componente.")

    # Retornar el DataFrame estructurado
    return df[[
        "producto_id", "componente_id", "cantidad", "unidad",
        "subproducto_id", "categoria", "subproducto_cantidad", "fecha_sincronizacion"
    ]]


@flow(name="Galan: Sync Ficha Técnica Producto")
def flow_sync_ficha_producto():
    """Flujo principal que extrae datos de SharePoint, los cruza localmente y los inserta."""
    logger = get_run_logger()
    engine = get_dwh_engine()

    # 1. Obtener diccionarios de traducción
    prod_map, comp_map = get_sp_mappings()

    # 2. Extracción y mapeo local
    df_ficha = extract_and_transform_ficha_producto(prod_map, comp_map)

    # 3. Carga a DWH (Estrategia: TRUNCATE + INSERT BULK)
    if df_ficha is not None and not df_ficha.empty:
        logger.info(f"📤 Cargando {len(df_ficha)} registros al Data Warehouse...")
        overwrite_data(
            engine=engine,
            df=df_ficha,
            schema="dwh_galan",
            table_name="dim_ficha_producto"
        )
        logger.info("✅ Sincronización completada exitosamente.")
    else:
        logger.warning("💤 No se encontraron datos válidos para procesar. Se omite la carga.")


if __name__ == "__main__":
    state = flow_sync_ficha_producto()

    if hasattr(state, 'is_failed') and state.is_failed():
        print(f"❌ EL FLUJO FALLÓ: {state.message}")
        raise Exception("Fallo en la ejecución del flujo de Prefect")