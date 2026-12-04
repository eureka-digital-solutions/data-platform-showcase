import os
import pandas as pd
import gspread
from gspread_dataframe import get_as_dataframe
from prefect import task, flow, get_run_logger
from dotenv import load_dotenv, find_dotenv
from datetime import datetime

# --- IMPORTACIONES DEL NÚCLEO LOCAL ---
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data

env_path = find_dotenv()
load_dotenv(env_path)
PROJECT_ROOT = os.path.dirname(env_path)

GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE", ""))
SPREADSHEET_ID = "1NzJqup69feNdN0nAHq394jdwxCxenPR_nWFJrlU0TRk"


def extract_sheet_to_df(worksheet) -> pd.DataFrame:
    return get_as_dataframe(worksheet, evaluate_formulas=True).dropna(how='all').dropna(axis=1, how='all')


@task(name="Extraer Rutas GSheets")
def extract_rutas(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Extrayendo hoja 'Ruta_Mercaderista' ...")
    try:
        ws = sh.worksheet("Ruta_Mercaderista")
        df = extract_sheet_to_df(ws)

        if df.empty or 'Ruta' not in df.columns:
            logger.warning("⚠️ La hoja Ruta_Mercaderista está vacía o mal formateada.")
            return None

        df = df.rename(columns={"Ruta": "nombre"})
        df['nombre'] = df['nombre'].astype(str).str.strip()
        df = df.dropna(subset=['nombre'])
        df = df[df['nombre'] != 'nan']
        df = df[df['nombre'] != '']
        df['fecha_sync'] = datetime.now()

        # Escudo contra duplicados
        df = df.drop_duplicates(subset=['nombre'])

        df_final = df[["nombre", "fecha_sync"]]
        logger.info(f"📦 Rutas listas: {len(df_final)} registros.")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en Ruta_Mercaderista: {e}")
        return None


@task(name="Extraer Personal GSheets")
def extract_personal(sh: gspread.Spreadsheet, sheet_name: str) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info(f"🔌 Extrayendo hoja '{sheet_name}' ...")
    try:
        ws = sh.worksheet(sheet_name)
        df = extract_sheet_to_df(ws)

        if df.empty or 'Nombre' not in df.columns or 'Ruta' not in df.columns:
            logger.warning(f"⚠️ La hoja {sheet_name} está vacía o mal formateada.")
            return None

        df = df.rename(columns={
            "Nombre": "nombre",
            "Ruta": "ruta_nombre"
        })

        df['nombre'] = df['nombre'].astype(str).str.strip()
        df['ruta_nombre'] = df['ruta_nombre'].astype(str).str.strip()
        df = df.dropna(subset=['nombre'])
        df = df[df['nombre'] != 'nan']
        df = df[df['nombre'] != '']

        # Generar ID secuencial numérico a partir del índice
        df = df.reset_index(drop=True)
        df['id'] = df.index + 1

        df['fecha_sync'] = datetime.now()

        df_final = df[["id", "nombre", "ruta_nombre", "fecha_sync"]]
        logger.info(f"📦 Personal ({sheet_name}) listos: {len(df_final)} registros.")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en {sheet_name}: {e}")
        return None


@task(name="Extraer Parametros Tramos GSheets")
def extract_parametros_tramos(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Extrayendo hoja 'Parametros_Comision_Basica' ...")
    try:
        ws = sh.worksheet("Parametros_Comision_Basica")
        df = extract_sheet_to_df(ws)

        if df.empty:
            logger.warning("⚠️ La hoja Parametros_Comision_Basica está vacía.")
            return None

        # Casteo de columnas numéricas
        df['rango_min'] = pd.to_numeric(df['rango_min'], errors='coerce')
        df['rango_max'] = pd.to_numeric(df['rango_max'], errors='coerce')
        df['valor_comision'] = pd.to_numeric(df['valor_comision'], errors='coerce')
        df['descripcion_tramo'] = df['descripcion_tramo'].astype(str)
        df['fecha_sync'] = datetime.now()

        df_final = df[["rango_min", "rango_max", "valor_comision", "descripcion_tramo", "fecha_sync"]]
        logger.info(f"📦 Parámetros Tramos listos: {len(df_final)} registros.")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en Parametros_Comision_Basica: {e}")
        return None


@task(name="Extraer Parametros Globales GSheets")
def extract_parametros_globales(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Extrayendo hoja 'Parametros_Comisiones_Globales' ...")
    try:
        ws = sh.worksheet("Parametros_Comisiones_Globales")
        df = extract_sheet_to_df(ws)

        if df.empty:
            logger.warning("⚠️ La hoja Parametros_Comisiones_Globales está vacía.")
            return None

        df['parametro'] = df['parametro'].astype(str).str.strip()
        df['valor'] = pd.to_numeric(df['valor'], errors='coerce')
        df['descripcion'] = df['descripcion'].astype(str)
        df['fecha_sync'] = datetime.now()

        df_final = df[["parametro", "valor", "descripcion", "fecha_sync"]]
        logger.info(f"📦 Parámetros Globales listos: {len(df_final)} registros.")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en Parametros_Comisiones_Globales: {e}")
        return None


@task(name="Extraer Categorias Marcas")
def extract_categorias_marcas(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Extrayendo hoja 'Categorias_Marcas' ...")
    try:
        ws = sh.worksheet("Categorias_Marcas")
        df = extract_sheet_to_df(ws)

        if df.empty:
            logger.warning("⚠️ La hoja Categorias_Marcas está vacía.")
            return None

        df['marca_nombre'] = df['marca_nombre'].astype(str).str.strip()
        df['categoria_comision'] = df['categoria_comision'].astype(str).str.strip()
        df['fecha_sync'] = datetime.now()

        df_final = df[["marca_nombre", "categoria_comision", "fecha_sync"]]
        logger.info(f"📦 Categorias Marcas listas: {len(df_final)} registros.")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en Categorias_Marcas: {e}")
        return None


@task(name="Extraer Categorias Sublineas")
def extract_categorias_sublineas(sh: gspread.Spreadsheet) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("🔌 Extrayendo hoja 'Categorias_Sublineas' ...")
    try:
        ws = sh.worksheet("Categorias_Sublineas")
        df = extract_sheet_to_df(ws)

        if df.empty:
            logger.warning("⚠️ La hoja Categorias_Sublineas está vacía.")
            return None

        df['sublinea_nombre'] = df['sublinea_nombre'].astype(str).str.strip()
        df['categoria_comision'] = df['categoria_comision'].astype(str).str.strip()
        df['fecha_sync'] = datetime.now()

        df_final = df[["sublinea_nombre", "categoria_comision", "fecha_sync"]]
        logger.info(f"📦 Categorias Sublineas listas: {len(df_final)} registros.")
        return df_final
    except Exception as e:
        logger.error(f"❌ Error en Categorias_Sublineas: {e}")
        return None


@task(name="Cargar Tablas a DWH (Full Refresh)")
def load_to_dwh(df_rutas: pd.DataFrame, df_merc: pd.DataFrame, df_imp: pd.DataFrame, df_tramos: pd.DataFrame,
                df_globales: pd.DataFrame, df_cat_marcas: pd.DataFrame, df_cat_sublineas: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    datasets = [
        (df_rutas, "ruta_mercaderista"),
        (df_merc, "mercaderista"),
        (df_imp, "impulsadora"),
        (df_tramos, "parametros_comision_basica"),
        (df_globales, "parametros_comisiones_globales"),
        (df_cat_marcas, "categorias_marcas"),
        (df_cat_sublineas, "categorias_sublineas")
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


@flow(name="Galan: Sync Rutas y Personal (Google Sheets)")
def flow_sync_rutas_personal_gsheets():
    logger = get_run_logger()

    try:
        gc = gspread.service_account(filename=GCP_SERVICE_ACCOUNT_FILE)
        sh = gc.open_by_key(SPREADSHEET_ID)
    except Exception as e:
        logger.error(f"❌ Falla de conexión a Google Sheets: {e}")
        return

    df_rutas = extract_rutas(sh)
    df_mercaderistas = extract_personal(sh, "Mercaderista")
    df_impulsadoras = extract_personal(sh, "Impulsadora")
    df_tramos = extract_parametros_tramos(sh)
    df_globales = extract_parametros_globales(sh)
    df_cat_marcas = extract_categorias_marcas(sh)
    df_cat_sublineas = extract_categorias_sublineas(sh)

    engine = get_dwh_engine()
    with engine.connect() as conn:
        df_marcas_db = pd.read_sql(
            "SELECT marcaid as marca_id, marcadescripcion as marca_nombre FROM dwh_galan.vw_dim_marcas", conn)
        df_sublineas_db = pd.read_sql("SELECT sublinea_id, sublinea_nombre FROM dwh_galan.vw_dim_sublineas", conn)

    if df_cat_marcas is not None and not df_cat_marcas.empty:
        df_cat_marcas = pd.merge(df_cat_marcas, df_marcas_db, on='marca_nombre', how='left')
        df_cat_marcas['marca_id'] = df_cat_marcas['marca_id'].astype('Int64')
        # Reordenar columnas
        df_cat_marcas = df_cat_marcas[['marca_id', 'marca_nombre', 'categoria_comision', 'fecha_sync']]

    if df_cat_sublineas is not None and not df_cat_sublineas.empty:
        df_cat_sublineas = pd.merge(df_cat_sublineas, df_sublineas_db, on='sublinea_nombre', how='left')
        df_cat_sublineas['sublinea_id'] = df_cat_sublineas['sublinea_id'].astype('Int64')
        # Reordenar columnas
        df_cat_sublineas = df_cat_sublineas[['sublinea_id', 'sublinea_nombre', 'categoria_comision', 'fecha_sync']]

    load_to_dwh(df_rutas, df_mercaderistas, df_impulsadoras, df_tramos, df_globales, df_cat_marcas, df_cat_sublineas)


if __name__ == "__main__":
    flow_sync_rutas_personal_gsheets()
