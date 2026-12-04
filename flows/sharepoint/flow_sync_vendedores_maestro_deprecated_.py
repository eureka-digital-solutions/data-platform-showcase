import pandas as pd
import os
from prefect import flow, task, get_run_logger
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential
from datetime import datetime

# --- IMPORTACIONES DE TU ARQUITECTURA ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data
from dotenv import load_dotenv

load_dotenv()

# --- CONFIGURACIÓN ---
CLIENT_ID = os.getenv("SP_CLIENT_ID")
CLIENT_SECRET = os.getenv("SP_CLIENT_SECRET")
SITE_URL = os.getenv("SP_SITE_URL")
LIST_NAME = "Vendedores"

@task(name="Extraer Maestro Vendedores SP")
def extract_vendedores_maestro():
    logger = get_run_logger()
    logger.info(f"🔌 Conectando a SharePoint para Maestro: {LIST_NAME} ...")

    try:
        ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))
        sp_list = ctx.web.lists.get_by_title(LIST_NAME)

        # Campos: Title (ID), nombre, C_x00f3_digo (Cliente ID), Liquidable
        fields = ["Title", "nombre", "C_x00f3_digo", "Liquidable"]

        items = sp_list.get_items().select(fields).top(5000)
        ctx.load(items)
        ctx.execute_query()

        data = [item.properties for item in items]
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning("⚠️ La lista de SharePoint está vacía.")
            return None

        # --- TRANSFORMACIONES ---

        # 1. RENOMBRAR (Alineado con Postgres)
        df = df.rename(columns={
            "Title": "id",
            "nombre": "nombre",
            "C_x00f3_digo": "clienteid",
            "Liquidable": "liquidable"
        })

        # 2. PROCESAMIENTO DE 'CLIENTEID' (Opcional en este Maestro)
        # Se asigna -1 a los valores nulos para no perder registros durante la auditoría
        df['clienteid'] = pd.to_numeric(df['clienteid'], errors='coerce').fillna(-1).astype(int)

        # 3. CASTEO DE TIPOS FINAL
        df['id'] = pd.to_numeric(df['id'], errors='coerce').fillna(0).astype(int)
        df['nombre'] = df['nombre'].astype(str).str.strip()
        df['liquidable'] = df['liquidable'].fillna(True).astype(bool)
        df['fecha_sync'] = datetime.now()

        # Selección de columnas para el DWH
        df_final = df[["id", "nombre", "clienteid", "liquidable", "fecha_sync"]]

        logger.info(f"📦 Maestro de vendedores listo: {len(df_final)} registros.")
        return df_final

    except Exception as e:
        raise RuntimeError(f"Error extrayendo Maestro desde SharePoint: {e}")

@task(name="Cargar Maestro Vendedores (Full Refresh)")
def load_vendedores_maestro(df: pd.DataFrame):
    if df is None or df.empty:
        return

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        # Full Refresh en tabla independiente para no tocar producción
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh_galan",
            table_name="vendedores_maestro_sp",
            batch_size=2000
        )
        logger.info("✅ Tabla 'vendedores_maestro_sp' sincronizada correctamente.")

    except Exception as e:
        logger.error(f"❌ Error cargando maestro en Postgres: {e}")
        raise e

@flow(name="Sync SharePoint: Maestro Vendedores (Auditoría)")
def flow_sync_vendedores_maestro():
    df = extract_vendedores_maestro()
    load_vendedores_maestro(df)

if __name__ == "__main__":
    flow_sync_vendedores_maestro()