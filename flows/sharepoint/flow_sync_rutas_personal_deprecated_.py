import pandas as pd
import os
from prefect import flow, task, get_run_logger
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential
from datetime import datetime

# --- IMPORTACIONES DE LA ARQUITECTURA ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data
from dotenv import load_dotenv

load_dotenv()

# --- CONFIGURACIÓN ---
CLIENT_ID = os.getenv("SP_CLIENT_ID")
CLIENT_SECRET = os.getenv("SP_CLIENT_SECRET")
SITE_URL = os.getenv("SP_SITE_URL")

LIST_RUTAS = "Ruta_Mercaderista"
LIST_MERCADERISTAS = "Mercaderista"
LIST_IMPULSADORAS = "Impulsadora"


def extract_lookup_title(val):
    """Desempaqueta el campo Title de un objeto expandido de SharePoint."""
    if isinstance(val, dict):
        return val.get("Title")
    return None


@task(name="Extraer Rutas SP")
def extract_rutas(ctx: ClientContext):
    logger = get_run_logger()
    logger.info(f"🔌 Extrayendo SP: {LIST_RUTAS} ...")

    try:
        sp_list = ctx.web.lists.get_by_title(LIST_RUTAS)
        # Extraemos solo el Título (Nombre de la ruta)
        fields = ["Title"]

        items = sp_list.get_items().select(fields).top(5000)
        ctx.load(items)
        ctx.execute_query()

        data = [item.properties for item in items]
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning(f"⚠️ La lista {LIST_RUTAS} está vacía.")
            return None

        df = df.rename(columns={"Title": "nombre"})
        df['nombre'] = df['nombre'].astype(str).str.strip()
        df['fecha_sync'] = datetime.now()

        # Evitar rutas duplicadas por si acaso en SP las escribieron doble
        df = df.drop_duplicates(subset=['nombre'])

        return df[["nombre", "fecha_sync"]]

    except Exception as e:
        logger.error(f"❌ Error en {LIST_RUTAS}: {e}")
        return None


@task(name="Extraer Personal SP")
def extract_personal(ctx: ClientContext, list_name: str):
    logger = get_run_logger()
    logger.info(f"🔌 Extrayendo SP: {list_name} ...")

    try:
        sp_list = ctx.web.lists.get_by_title(list_name)
        lookup_col = "Ruta"

        # Ya no pedimos el RutaId, solo el texto expandido
        fields = ["ID", "Title", f"{lookup_col}/Title"]

        items = sp_list.get_items().select(fields).expand([lookup_col]).top(5000)
        ctx.load(items)
        ctx.execute_query()

        data = [item.properties for item in items]
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning(f"⚠️ La lista {list_name} está vacía.")
            return None

        # Desempaquetar el texto de la ruta directamente
        if lookup_col in df.columns:
            df['ruta_nombre'] = df[lookup_col].apply(extract_lookup_title)
        else:
            df['ruta_nombre'] = None

        df = df.rename(columns={
            "ID": "id",
            "Title": "nombre"
        })

        df['id'] = pd.to_numeric(df['id'], errors='coerce').fillna(0).astype(int)
        df['nombre'] = df['nombre'].astype(str).str.strip()

        # Limpiamos el nombre de la ruta para que cruce exacto con la tabla maestra de rutas
        df['ruta_nombre'] = df['ruta_nombre'].astype(str).str.strip()

        df['fecha_sync'] = datetime.now()

        return df[["id", "nombre", "ruta_nombre", "fecha_sync"]]

    except Exception as e:
        logger.error(f"❌ Error en {list_name}: {e}")
        return None


@task(name="Cargar Tablas a DWH (Full Refresh)")
def load_to_dwh(df_rutas: pd.DataFrame, df_merc: pd.DataFrame, df_imp: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    datasets = [
        (df_rutas, "ruta_mercaderista"),
        (df_merc, "mercaderista"),
        (df_imp, "impulsadora")
    ]

    for df, table_name in datasets:
        if df is not None and not df.empty:
            try:
                overwrite_data(
                    engine=engine,
                    df=df,
                    schema="dwh_galan",
                    table_name=table_name,
                    batch_size=2000
                )
                logger.info(f"✅ Tabla '{table_name}' sincronizada (Full Refresh).")
            except Exception as e:
                logger.error(f"❌ Error cargando {table_name}: {e}")
                raise e


@flow(name="Sync SharePoint: Rutas y Personal")
def flow_sync_rutas_personal():
    logger = get_run_logger()

    try:
        ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))
    except Exception as e:
        logger.error(f"❌ Falla de autenticación con SharePoint: {e}")
        return

    df_rutas = extract_rutas(ctx)
    df_mercaderistas = extract_personal(ctx, LIST_MERCADERISTAS)
    df_impulsadoras = extract_personal(ctx, LIST_IMPULSADORAS)

    load_to_dwh(df_rutas, df_mercaderistas, df_impulsadoras)


if __name__ == "__main__":
    flow_sync_rutas_personal()