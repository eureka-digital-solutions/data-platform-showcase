import pandas as pd
import os
from prefect import flow, task, get_run_logger
from prefect.server.schemas.schedules import CronSchedule
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential
from datetime import datetime

# --- IMPORTACIONES DE TU ARQUITECTURA ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data
from dotenv import load_dotenv, find_dotenv

load_dotenv(find_dotenv())

# --- CONFIGURACIÓN ---
CLIENT_ID = os.getenv("SP_CLIENT_ID")
CLIENT_SECRET = os.getenv("SP_CLIENT_SECRET")
SITE_URL = os.getenv("SP_SITE_URL_RC")
LIST_NAME = "Maquila_Leche_Polvo"


@task(name="Extraer Maquila Leche Polvo SP")
def extract_maquila_polvo():
    logger = get_run_logger()
    logger.info(f"🔌 Conectando a SharePoint: {LIST_NAME} ...")

    try:
        # Autenticación estándar de la arquitectura
        ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))
        sp_list = ctx.web.lists.get_by_title(LIST_NAME)

        # Seleccionamos explícitamente los Internal Names de la lista, incluyendo los nuevos costos
        fields = [
            "Fecha_Periodo",
            "LitrosConsumidos",
            "KilosResultantes",
            "KilosAdicionalesComprados",
            "CostoCompraKg",
            "CostoMaquilaKg"
        ]

        items = sp_list.get_items().select(fields).top(5000)
        ctx.load(items)
        ctx.execute_query()

        data = [item.properties for item in items]
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning("⚠️ La lista de SharePoint está vacía o no retornó datos.")
            return None

        # --- TRANSFORMACIONES ---
        # Renombramos para alinear con las columnas de Postgres
        df = df.rename(columns={
            "Fecha_Periodo": "fecha_periodo",
            "LitrosConsumidos": "litros_consumidos",
            "KilosResultantes": "kilos_resultantes",
            "KilosAdicionalesComprados": "kilos_adicionales_comprados",
            "CostoCompraKg": "costo_compra_kg",
            "CostoMaquilaKg": "costo_maquila_kg"
        })

        # Limpieza y Casteo (Manejo de nulos seguro)
        df['fecha_periodo'] = pd.to_datetime(df['fecha_periodo']).dt.date
        df['litros_consumidos'] = pd.to_numeric(df['litros_consumidos'], errors='coerce').fillna(0)
        df['kilos_resultantes'] = pd.to_numeric(df['kilos_resultantes'], errors='coerce').fillna(0)
        df['kilos_adicionales_comprados'] = pd.to_numeric(df['kilos_adicionales_comprados'], errors='coerce').fillna(0)
        df['costo_compra_kg'] = pd.to_numeric(df['costo_compra_kg'], errors='coerce').fillna(0)
        df['costo_maquila_kg'] = pd.to_numeric(df['costo_maquila_kg'], errors='coerce').fillna(0)
        df['fecha_sync'] = datetime.now()

        # Selección final de columnas estructuradas para el DWH
        df_final = df[[
            "fecha_periodo",
            "litros_consumidos",
            "kilos_resultantes",
            "kilos_adicionales_comprados",
            "costo_compra_kg",
            "costo_maquila_kg",
            "fecha_sync"
        ]]

        logger.info(f"📦 Registros válidos listos para cargar: {len(df_final)}")
        return df_final

    except Exception as e:
        logger.error(f"❌ Error en la extracción: {e}")
        raise RuntimeError(f"Error extrayendo SharePoint: {e}")


@task(name="Cargar Maquila Polvo (Full Refresh)")
def load_maquila_polvo(df: pd.DataFrame):
    if df is None or df.empty:
        return

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        # Full Refresh usando el utility de la plataforma (Truncate + Insert)
        overwrite_data(
            engine=engine,
            df=df,
            schema="dwh_galan",
            table_name="maestro_maquila_polvo",
            batch_size=2000
        )
        logger.info("✅ Tabla 'maestro_maquila_polvo' sincronizada con éxito en el DWH.")

    except Exception as e:
        logger.error(f"❌ Error cargando en Postgres: {e}")
        raise e


@flow(name="Sync SharePoint: Maquila Leche Polvo")
def flow_sync_maquila_polvo():
    """Flujo principal para mover consumos de maquila de SharePoint al DWH."""
    df = extract_maquila_polvo()
    load_maquila_polvo(df)


if __name__ == "__main__":
    flow_sync_maquila_polvo()
