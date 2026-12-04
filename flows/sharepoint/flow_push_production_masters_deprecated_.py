import pandas as pd
import os
from prefect import flow, task, get_run_logger
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential
from sqlalchemy import text

# --- IMPORTACIONES DEL NÚCLEO ---
from src.extraction.database import get_dwh_engine
from dotenv import load_dotenv

load_dotenv()

# --- CONFIGURACIÓN ---
CLIENT_ID = os.getenv("SP_CLIENT_ID")
CLIENT_SECRET = os.getenv("SP_CLIENT_SECRET")
SITE_URL = os.getenv("SP_SITE_URL_RC")


@task(name="Push: Sincronizar Maestro a SharePoint (Upsert)")
def push_to_sp_list(ctx: ClientContext, list_name: str, df: pd.DataFrame, id_col: str, name_col: str):
    logger = get_run_logger()
    logger.info(f"🔄 Iniciando Push hacia SharePoint: {list_name} ({len(df)} registros)")

    sp_list = ctx.web.lists.get_by_title(list_name)

    # 1. Obtener lo que ya existe en SP para evitar duplicar y solo actualizar
    # Title es nuestro ID de negocio (PK)
    current_items = sp_list.get_items().select(["Id", "Title"]).execute_query()
    sp_map = {item.properties['Title']: item.properties['Id'] for item in current_items}

    for _, row in df.iterrows():
        biz_id = str(row[id_col]).strip()
        biz_name = str(row[name_col]).strip()

        # Mapeo según validación: ID -> Title, Nombre -> field_1
        item_payload = {
            "Title": biz_id,
            "field_1": biz_name
        }

        if biz_id in sp_map:
            # Update si ya existe
            target_item = sp_list.get_item_by_id(sp_map[biz_id])
            target_item.set_property("field_1", biz_name)
            target_item.update()
        else:
            # Create si es nuevo
            sp_list.add_item(item_payload)

    ctx.execute_query()
    logger.info(f"✅ Lista '{list_name}' sincronizada.")


@flow(name="Push: ERP Masters to SharePoint")
def flow_push_production_masters():
    """Actualiza Maestro_Sublineas y Maestro_Componentes en SP desde DWH."""
    engine = get_dwh_engine()
    ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))

    with engine.connect() as conn:
        # Carga desde vw_master_produccion_sp (SUBLINEA y SUBSUBLINEA unificadas)
        df_masters = pd.read_sql("SELECT maestro_id, nombre_display FROM dwh_galan.vw_master_produccion_sp", conn)
        # Carga desde vw_dim_componentes (L% e Insumos Físicos)
        df_components = pd.read_sql("SELECT componente_id, componente_nombre FROM dwh_galan.vw_dim_componentes", conn)

    # 1. Push Sublíneas (Unificadas)
    push_to_sp_list(ctx, "Maestro_Sublineas", df_masters, "maestro_id", "nombre_display")

    # 2. Push Componentes
    push_to_sp_list(ctx, "Maestro_Componentes", df_components, "componente_id", "componente_nombre")


if __name__ == "__main__":
    flow_push_production_masters()