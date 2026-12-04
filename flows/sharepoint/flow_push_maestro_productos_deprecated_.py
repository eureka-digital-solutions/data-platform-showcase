import pandas as pd
import os
from prefect import flow, task, get_run_logger
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential
from sqlalchemy import text

from src.extraction.database import get_dwh_engine
from dotenv import load_dotenv

load_dotenv()

# --- CONFIGURACIÓN ---
CLIENT_ID = os.getenv("SP_CLIENT_ID")
CLIENT_SECRET = os.getenv("SP_CLIENT_SECRET")
SITE_URL = os.getenv("SP_SITE_URL_RC")
LIST_NAME = "Maestro_Productos"

@task(name="Extraer Maestro de Productos desde DWH")
def extract_products_from_dwh():
    logger = get_run_logger()
    engine = get_dwh_engine()

    # Consulta optimizada para la vista vw_dim_producto
    sql = text("""
        SELECT 
            productoid, 
            productonombre, 
            COALESCE(productocodbar, '') AS productocodbar
        FROM dwh_galan.vw_dim_producto 
        WHERE insumocategoriaid IS NULL 
          AND productoid NOT LIKE 'L%' 
          AND productoid ~ '^[0-9]+$' 
          AND productoid::int < 950
    """)

    with engine.connect() as conn:
        df = pd.read_sql(sql, conn)

    logger.info(f"📦 Extraídos {len(df)} productos técnicos para el índice de búsqueda.")
    return df


@task(name="Push: Upsert Maestro a SharePoint")
def push_productos_to_sp(ctx: ClientContext, df: pd.DataFrame):
    logger = get_run_logger()
    logger.info(f"🔄 Sincronizando índice en SharePoint: {LIST_NAME}")

    sp_list = ctx.web.lists.get_by_title(LIST_NAME)

    # Mapa de items existentes para decidir entre Create o Update
    # Usamos 'Title' (productoid) como llave primaria inmutable
    current_items = sp_list.get_items().select(["Id", "Title"]).execute_query()
    sp_map = {item.properties['Title']: item.properties['Id'] for item in current_items}

    ops = {"created": 0, "updated": 0}

    for _, row in df.iterrows():
        biz_id = str(row['productoid']).strip()
        biz_name = str(row['productonombre']).strip()
        biz_barcode = str(row['productocodbar']).strip()

        # CREACIÓN DE LA LLAVE DE BÚSQUEDA COMPUESTA
        # Si tiene código de barras, lo incluye; si no, arma la llave sin él.
        if biz_barcode:
            biz_busqueda = f"{biz_id} | {biz_barcode} | {biz_name}"
        else:
            biz_busqueda = f"{biz_id} | {biz_name}"

        # PAYLOAD CON LOS NOMBRES INTERNOS EXACTOS
        item_payload = {
            "Title": biz_id,
            "productonombre": biz_name,
            "productocodbar": biz_barcode,
            "productobusqueda": biz_busqueda
        }

        if biz_id in sp_map:
            # UPDATE: Actualiza metadatos y la llave compuesta si hubo cambios en el ERP
            target_item = sp_list.get_item_by_id(sp_map[biz_id])
            target_item.set_property("productonombre", biz_name)
            target_item.set_property("productocodbar", biz_barcode)
            target_item.set_property("productobusqueda", biz_busqueda)
            target_item.update()
            ops["updated"] += 1
        else:
            # INSERT: Nuevo producto en el catálogo
            sp_list.add_item(item_payload)
            ops["created"] += 1

    # Ejecuta todas las operaciones en lote
    ctx.execute_query()
    logger.info(f"✅ Sincronización finalizada. Nuevos: {ops['created']} | Actualizados: {ops['updated']}")

# 👇 EL NOMBRE HA SIDO RESTAURADO AL ORIGINAL PARA EVITAR FLUJOS FANTASMAS 👇
@flow(name="Push: ERP Productos to SharePoint")
def flow_push_maestro_productos():
    """Sincroniza el catálogo de productos del DWH con SharePoint para uso en Lookups nativos."""
    logger = get_run_logger()

    try:
        ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))
    except Exception as e:
        logger.error(f"❌ Error de conexión con SharePoint: {e}")
        return

    df_productos = extract_products_from_dwh()

    if not df_productos.empty:
        push_productos_to_sp(ctx, df_productos)
    else:
        logger.warning("⚠️ La vista del DWH no retornó productos válidos.")


if __name__ == "__main__":
    flow_push_maestro_productos()