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
SITE_URL = os.getenv("SP_SITE_URL_RC")
LIST_NAME = "Parametros_Costos"


@task(name="Extraer Parametros de Costos SP")
def extract_parametros_costos():
    logger = get_run_logger()
    logger.info(f"🔌 Conectando a SharePoint: {LIST_NAME} ...")

    try:
        ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))
        sp_list = ctx.web.lists.get_by_title(LIST_NAME)

        # Nombres internos extraídos de tu inspección
        fields = ["Title", "Valor"]

        items = sp_list.get_items().select(fields).top(5000)
        ctx.load(items)
        ctx.execute_query()

        data = [item.properties for item in items]
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning("⚠️ La lista de SharePoint está vacía.")
            return None

        # --- TRANSFORMACIONES ---

        # 1. RENOMBRAR (Alineado con el DDL)
        df = df.rename(columns={
            "Title": "nombre",
            "Valor": "valor"
        })

        # 2. LIMPIEZA Y CASTEO
        # Eliminamos nulos en el nombre del parámetro (nuestra PK)
        df = df.dropna(subset=['nombre'])

        df['nombre'] = df['nombre'].astype(str).str.strip()
        df['valor'] = pd.to_numeric(df['valor'], errors='coerce').fillna(0)
        df['fecha_sync'] = datetime.now()

        # Orden final
        df_final = df[["nombre", "valor", "fecha_sync"]]

        logger.info(f"📦 Registros válidos listos para cargar: {len(df_final)}")
        return df_final

    except Exception as e:
        raise RuntimeError(f"Error extrayendo SharePoint: {e}")


@task(name="Cargar Parametros Costos (Full Refresh)")
def load_parametros_costos(df: pd.DataFrame):
    if df is None or df.empty: return

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh_galan",
            table_name="parametros_costos",
            batch_size=2000
        )
        logger.info("✅ Tabla 'parametros_costos' sincronizada (Modo Truncate).")

    except Exception as e:
        logger.error(f"❌ Error cargando en Postgres: {e}")
        raise e


@flow(name="Sync SharePoint: Parametros Costos (Producción)")
def flow_sync_parametros_costos():
    df = extract_parametros_costos()
    load_parametros_costos(df)


if __name__ == "__main__":
    flow_sync_parametros_costos()