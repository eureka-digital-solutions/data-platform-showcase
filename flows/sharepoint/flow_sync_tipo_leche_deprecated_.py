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
LIST_NAME = "Tipo_Leche"


def extract_lookup_title(val):
    """
    Helper para desempaquetar el Title de un campo Lookup de SharePoint.
    """
    if isinstance(val, dict):
        return val.get('Title')
    return val


@task(name="Extraer Maestro Tipo Leche SP")
def extract_tipo_leche():
    logger = get_run_logger()
    logger.info(f"🔌 Conectando a SharePoint: {LIST_NAME} ...")

    try:
        ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))
        sp_list = ctx.web.lists.get_by_title(LIST_NAME)

        # 1. Definimos los campos incluyendo la expansión del Lookup 'sublinea'
        # Basado en tu diagnóstico: sublineaId existe, por lo que el nombre interno es 'sublinea'
        fields = ["Title", "productonombre", "LecheenBatche", "CremaResultante", "sublinea/Title"]

        # 2. Carga con EXPAND para poder acceder al Title de la sublínea
        items = sp_list.get_items().select(fields).expand(["sublinea"]).top(5000)
        ctx.load(items)
        ctx.execute_query()

        data = [item.properties for item in items]
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning("⚠️ La lista de SharePoint está vacía.")
            return None

        # --- TRANSFORMACIONES ---

        # 3. DESEMPAQUETADO DEL LOOKUP (Unpack)
        # Extraemos el Title (ID de negocio 203, 230, etc.) del objeto 'sublinea'
        df['sublinea_id_raw'] = df['sublinea'].apply(extract_lookup_title)

        # 4. RENOMBRAR (Alineado con el DDL de Postgres)
        df = df.rename(columns={
            "Title": "producto_id",
            "productonombre": "producto_nombre",
            "LecheenBatche": "leche_en_batch",
            "CremaResultante": "crema_resultante"
        })

        # 5. LIMPIEZA Y CASTEO
        df['producto_id'] = df['producto_id'].astype(str).str.strip()
        df['producto_nombre'] = df['producto_nombre'].astype(str).str.strip()

        # Casting seguro a numérico
        df['leche_en_batch'] = pd.to_numeric(df['leche_en_batch'], errors='coerce').fillna(0)
        df['crema_resultante'] = pd.to_numeric(df['crema_resultante'], errors='coerce').fillna(0)

        # El ID de sublinea debe ser Integer para el JOIN en Postgres
        df['sublinea_id'] = pd.to_numeric(df['sublinea_id_raw'], errors='coerce').fillna(0).astype(int)

        df['fecha_sync'] = datetime.now()

        # 6. Selección final de columnas
        df_final = df[
            ["producto_id", "producto_nombre", "leche_en_batch", "crema_resultante", "sublinea_id", "fecha_sync"]]

        logger.info(f"📦 Registros válidos listos para cargar: {len(df_final)}")
        return df_final

    except Exception as e:
        logger.error(f"❌ Error en la extracción: {e}")
        raise RuntimeError(f"Error extrayendo SharePoint: {e}")


@task(name="Cargar Tipo Leche (Full Refresh)")
def load_tipo_leche(df: pd.DataFrame):
    if df is None or df.empty: return

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        # Full Refresh: Truncate + Insert a través de la capa de loaders
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh_galan",
            table_name="tipo_leche",
            batch_size=2000
        )
        logger.info("✅ Tabla 'tipo_leche' sincronizada con sublinea_id.")

    except Exception as e:
        logger.error(f"❌ Error cargando en Postgres: {e}")
        raise e


@flow(name="Sync SharePoint: Tipo de Leche (Producción)")
def flow_sync_tipo_leche():
    df = extract_tipo_leche()
    load_tipo_leche(df)


if __name__ == "__main__":
    flow_sync_tipo_leche()