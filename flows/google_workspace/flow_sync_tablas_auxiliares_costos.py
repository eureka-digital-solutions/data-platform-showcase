import pandas as pd
import os
from prefect import flow, task, get_run_logger
from datetime import datetime
import gspread
from google.oauth2.service_account import Credentials
from sqlalchemy import text

# Importaciones locales
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data
from dotenv import load_dotenv, find_dotenv

load_dotenv(find_dotenv())

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT,
                                        os.getenv("GCP_SERVICE_ACCOUNT_FILE", "config/gcp-credentials.json"))
SPREADSHEET_ID_MAESTROS = os.getenv("GSHEET_MAESTROS_ID", "1CoFQ_wW08SUOM6wwUxitREIO7iTCv03ycP9B0os-B4M")
SPREADSHEET_ID_COSTOS = os.getenv("GSHEET_COSTOS_ID", "1Q1u7o3UM1xegC6LvjDMJnY5HPG_6FTbk3Jrs19LpgCI")


def get_gsheets_client():
    credentials = Credentials.from_service_account_file(
        GCP_SERVICE_ACCOUNT_FILE,
        scopes=["https://www.googleapis.com/auth/spreadsheets", "https://www.googleapis.com/auth/drive"]
    )
    return gspread.authorize(credentials)


@task(name="Extraer Maquila Leche Polvo", retries=3, retry_delay_seconds=10)
def extract_and_load_maquila(gc):
    logger = get_run_logger()
    logger.info("📦 Extrayendo Maquila_Leche_Polvo...")

    sheet = gc.open_by_key(SPREADSHEET_ID_COSTOS).worksheet("Maquila_Leche_Polvo")
    data = sheet.get_all_values()
    if len(data) <= 1:
        logger.warning("La pestaña Maquila_Leche_Polvo está vacía.")
        return

    df = pd.DataFrame(data[1:], columns=data[0])

    # Remover columnas vacías (fantasmas de GSheets)
    df = df.loc[:, df.columns.astype(str).str.strip() != '']

    # Renombrar columnas
    df = df.rename(columns={
        "Fecha": "fecha_periodo",
        "Litros Consumidos": "litros_consumidos",
        "Kilos Resultantes": "kilos_resultantes",
        "Kilos Adicionales Comprados": "kilos_adicionales_comprados",
        "Costo Compra Kg": "costo_compra_kg",
        "Costo Maquila Kg": "costo_maquila_kg"
    })

    # Limpieza de nulos y cast numérico
    df['fecha_periodo'] = pd.to_datetime(df['fecha_periodo'], format='%d/%m/%Y', errors='coerce').dt.date
    for col in ["litros_consumidos", "kilos_resultantes", "kilos_adicionales_comprados", "costo_compra_kg",
                "costo_maquila_kg"]:
        if col in df.columns:
            # Reemplazar puntos de miles por nada, y comas decimales por puntos, si aplica
            df[col] = df[col].astype(str).str.replace('.', '', regex=False).str.replace(',', '.', regex=False)
            df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0)

    df['fecha_sync'] = datetime.now()

    # Cargar
    engine = get_dwh_engine()
    overwrite_data(engine, df, "dwh_galan", "maestro_maquila_polvo", 2000)
    logger.info("✅ maestro_maquila_polvo cargada exitosamente.")


@task(name="Procesar Categorías MDO y Relaciones", retries=3, retry_delay_seconds=10)
def process_categorias_and_areas(gc):
    logger = get_run_logger()
    engine = get_dwh_engine()

    # --- 1. CATEGORÍAS MDO ---
    logger.info("📦 Extrayendo Categorias_MDO...")
    sheet_cat = gc.open_by_key(SPREADSHEET_ID_MAESTROS).worksheet("Categorias_MDO")
    data_cat = sheet_cat.get_all_values()
    df_cat = pd.DataFrame(data_cat[1:], columns=["nombre_categoria"])

    # Generar un ID numérico secuencial en memoria para mantener integridad
    df_cat['id'] = range(1, len(df_cat) + 1)
    df_cat['fecha_sync'] = datetime.now()

    # Cargar categorias_mdo
    overwrite_data(engine, df_cat[["id", "nombre_categoria", "fecha_sync"]], "dwh_galan", "categorias_mdo", 2000)
    logger.info("✅ categorias_mdo cargada exitosamente.")

    # Diccionario de mapeo en memoria para las tablas hijas
    map_categorias = dict(zip(df_cat['nombre_categoria'], df_cat['id']))

    # --- 2. CATEGORÍAS MDO SUBLÍNEAS ---
    logger.info("📦 Extrayendo Categorias_MDO_Sublineas...")
    sheet_sub = gc.open_by_key(SPREADSHEET_ID_MAESTROS).worksheet("Categorias_MDO_Sublineas")
    data_sub = sheet_sub.get_all_values()
    df_sub = pd.DataFrame(data_sub[1:], columns=data_sub[0])

    # Obtener mapeo de Sublíneas del DWH
    with engine.connect() as conn:
        df_master_sub = pd.read_sql("SELECT maestro_id, nombre_display FROM dwh_galan.vw_master_produccion_sp", conn)
        map_sublineas = dict(zip(df_master_sub['nombre_display'], df_master_sub['maestro_id']))

    df_sub['id'] = range(1, len(df_sub) + 1)
    df_sub['sublinea_id'] = df_sub['Sublinea'].map(map_sublineas)
    df_sub['categoria_mdo_id'] = df_sub['Categoria_MDO'].map(map_categorias)
    df_sub['fecha_sync'] = datetime.now()

    # Limpiar huérfanos
    df_sub = df_sub.dropna(subset=['sublinea_id', 'categoria_mdo_id'])

    overwrite_data(engine, df_sub[["id", "sublinea_id", "categoria_mdo_id", "fecha_sync"]], "dwh_galan",
                   "categorias_mdo_sublineas", 2000)
    logger.info("✅ categorias_mdo_sublineas cargada exitosamente.")

    # --- 3. PRODUCCIÓN ÁREAS ---
    logger.info("📦 Extrayendo Produccion_Areas...")
    sheet_areas = gc.open_by_key(SPREADSHEET_ID_COSTOS).worksheet("Produccion_Areas")
    data_areas = sheet_areas.get_all_values()
    df_areas = pd.DataFrame(data_areas[1:], columns=data_areas[0])

    df_areas = df_areas.rename(columns={"Nombre": "nombre_area", "No_Empleados": "no_empleados"})
    df_areas['id'] = range(1, len(df_areas) + 1)
    df_areas['categoria_mdo_id'] = df_areas['Categoria_MDO'].map(map_categorias)
    df_areas['no_empleados'] = pd.to_numeric(df_areas['no_empleados'], errors='coerce').fillna(0).astype(float)
    df_areas['fecha_sync'] = datetime.now()

    df_areas = df_areas.dropna(subset=['categoria_mdo_id'])

    overwrite_data(engine, df_areas[["id", "nombre_area", "no_empleados", "categoria_mdo_id", "fecha_sync"]],
                   "dwh_galan", "produccion_areas", 2000)
    logger.info("✅ produccion_areas cargada exitosamente.")


@flow(name="Sync Tablas Auxiliares Costos (GSheets)")
def flow_sync_tablas_auxiliares_costos():
    """Flujo unificado para extraer tablas auxiliares de Costos desde GSheets."""
    gc = get_gsheets_client()
    extract_and_load_maquila(gc)
    process_categorias_and_areas(gc)


if __name__ == "__main__":
    flow_sync_tablas_auxiliares_costos()
