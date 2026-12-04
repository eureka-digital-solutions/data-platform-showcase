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


@task(name="Extraer Distribuidores SP")
def extract_distribuidores():
    logger = get_run_logger()
    logger.info(f"🔌 Conectando a SharePoint: {LIST_NAME} ...")

    try:
        ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))
        sp_list = ctx.web.lists.get_by_title(LIST_NAME)

        # Fields: Title (ID), nombre, C_x00f3_digo (Cliente ID), Liquidable (NUEVO)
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

        # 2. VALIDACIÓN ESTRICTA DE TIPO INT PARA 'CLIENTEID'
        df['clienteid'] = pd.to_numeric(df['clienteid'], errors='coerce')

        # Filtramos: Solo filas donde 'clienteid' sea un número válido
        df = df.dropna(subset=['clienteid'])

        if df.empty:
            logger.warning("⚠️ No se encontraron registros con código de cliente válido.")
            return None

        # 3. CASTEO DE TIPOS FINAL
        df['clienteid'] = df['clienteid'].astype(int)
        df['id'] = pd.to_numeric(df['id'], errors='coerce').fillna(0).astype(int)
        df['nombre'] = df['nombre'].astype(str).str.strip()

        # Parseo seguro del booleano (Si es None o NaN, asumimos True por defecto)
        df['liquidable'] = df['liquidable'].fillna(True).astype(bool)

        df['fecha_sync'] = datetime.now()

        # Seleccionamos orden final
        df_final = df[["id", "nombre", "clienteid", "liquidable", "fecha_sync"]]

        logger.info(f"📦 Registros válidos listos para cargar: {len(df_final)}")
        return df_final

    except Exception as e:
        raise RuntimeError(f"Error extrayendo SharePoint: {e}")


@task(name="Cargar Distribuidores (Full Refresh)")
def load_distribuidores(df: pd.DataFrame):
    if df is None or df.empty: return

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        # Full Refresh: Truncate + Insert
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh_galan",
            table_name="distribuidores",
            batch_size=2000
        )
        logger.info("✅ Tabla 'distribuidores' sincronizada (Modo Truncate).")

    except Exception as e:
        logger.error(f"❌ Error cargando en Postgres: {e}")
        raise e


@flow(name="Sync SharePoint: Distribuidores")
def flow_sync_distribuidores():
    df = extract_distribuidores()
    load_distribuidores(df)


if __name__ == "__main__":
    flow_sync_distribuidores()