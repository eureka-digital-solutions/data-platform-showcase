import os
import pandas as pd
from datetime import datetime
from sqlalchemy import text
from prefect import flow, task, get_run_logger
import gspread
from google.oauth2.service_account import Credentials
from dotenv import load_dotenv, find_dotenv

# --- IMPORTACIONES DEL NÚCLEO LOCAL ---
from src.extraction.database import get_dwh_engine

# Búsqueda automática del .env para evitar problemas en PyCharm
load_dotenv(find_dotenv())

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT,
                                        os.getenv("GCP_SERVICE_ACCOUNT_FILE", "config/gcp-credentials.json"))
SPREADSHEET_ID_COSTOS = os.getenv("GSHEET_COSTOS_ID", "1Q1u7o3UM1xegC6LvjDMJnY5HPG_6FTbk3Jrs19LpgCI")


@task(name="Extraer Maestros para Mapeo BOM")
def get_dwh_mappings() -> tuple:
    logger = get_run_logger()
    logger.info("📡 Obteniendo Maestros desde DWH para mapeo inverso...")

    # 🐛 FIX: Se instancia el engine por dentro de la tarea para evitar el error de Prefect HashError (no se puede serializar sqlalchemy engine).
    engine = get_dwh_engine()

    with engine.connect() as conn:
        # Sublineas (nombre -> ID)
        df_sub = pd.read_sql("SELECT maestro_id, nombre_display FROM dwh_galan.vw_master_produccion_sp", conn)
        sub_map = dict(zip(df_sub['nombre_display'], df_sub['maestro_id']))

        # Componentes (nombre -> ID)
        df_comp = pd.read_sql("SELECT componente_id, componente_nombre FROM dwh_galan.vw_dim_componentes", conn)
        comp_map = dict(zip(df_comp['componente_nombre'], df_comp['componente_id']))

    return sub_map, comp_map


@task(name="Pull: Extraer Fichas Técnicas (BOM)")
def extract_bom_from_gsheets(sub_map: dict, comp_map: dict):
    logger = get_run_logger()

    logger.info(f"🔌 Autenticando con Google Workspace y abriendo hoja de cálculo...")
    credentials = Credentials.from_service_account_file(
        GCP_SERVICE_ACCOUNT_FILE,
        scopes=["https://www.googleapis.com/auth/spreadsheets", "https://www.googleapis.com/auth/drive"]
    )
    gc = gspread.authorize(credentials)

    spreadsheet = gc.open_by_key(SPREADSHEET_ID_COSTOS)

    try:
        sheet = spreadsheet.worksheet("Ficha_Tecnica_Sublinea")
    except Exception as e:
        # 🐛 FIX: Si la hoja no se llama Ficha_Tecnica_Sublinea, vamos a listar las hojas que sí existen para mostrar en el log.
        available_sheets = [ws.title for ws in spreadsheet.worksheets()]
        logger.error(
            f"❌ No se pudo encontrar la pestaña 'Ficha_Tecnica_Sublinea'. Pestañas disponibles en tu documento: {available_sheets}")

        # Opcional: Podríamos forzar que agarre la Hoja 2, pero es más seguro que le pongas el nombre correcto a la pestaña.
        return None

    data = sheet.get_all_values()

    if not data or len(data) == 1:
        logger.warning("⚠️ La pestaña Ficha_Tecnica_Sublinea está vacía.")
        return None

    df = pd.DataFrame(data[1:], columns=data[0])

    # --- UNPACK LOOKUPS (MAPEO LOCAL) ---
    logger.info("🔄 Aplicando mapeo a los nombres para obtener los IDs internos del DWH...")
    df['sublinea_id'] = df['Sublinea'].map(sub_map)
    df['componente_id'] = df['Componente'].map(comp_map)
    df = df.rename(columns={"Cantidad": "cantidad"})

    # Limpieza de Nulos (PK)
    registros_iniciales = len(df)
    df = df.dropna(subset=['sublinea_id', 'componente_id'])

    if len(df) < registros_iniciales:
        logger.warning(
            f"⚠️ Se descartaron {registros_iniciales - len(df)} registros por cruce fallido con los maestros (Asegúrate de que los nombres coincidan exactamente)."
        )

    df['sublinea_id'] = df['sublinea_id'].astype(str).str.strip()
    df['componente_id'] = df['componente_id'].astype(str).str.strip()

    # Manejar las comas europeas/latinas si existen
    df['cantidad'] = df['cantidad'].astype(str).str.replace(',', '.')
    df['cantidad'] = pd.to_numeric(df['cantidad'], errors='coerce').fillna(0).astype(float)

    return df[["sublinea_id", "componente_id", "cantidad"]]


@task(name="Aplicar CDC Histórico a Ficha Técnica")
def apply_cdc_ficha_tecnica(df_gs_current: pd.DataFrame):
    """
    Motor de Control de Cambios (CDC) para gestionar el SCD Tipo 2 en PostgreSQL.
    """
    logger = get_run_logger()

    # 🐛 FIX: Instanciamos el motor acá adentro.
    engine = get_dwh_engine()

    query_activos = """
        SELECT id_version, sublinea_id, componente_id, cantidad 
        FROM dwh_galan.dim_ficha_tecnica_historica 
        WHERE is_active = TRUE;
    """
    try:
        df_activos = pd.read_sql(query_activos, engine)
    except Exception:
        df_activos = pd.DataFrame(columns=['id_version', 'sublinea_id', 'componente_id', 'cantidad'])

    df_gs_current['cantidad'] = df_gs_current['cantidad'].astype(float)
    if not df_activos.empty:
        df_activos['cantidad'] = df_activos['cantidad'].astype(float)

    merge_cols = ['sublinea_id', 'componente_id']
    df_merge = pd.merge(
        df_gs_current,
        df_activos,
        on=merge_cols,
        how='outer',
        suffixes=('_nuevo', '_viejo'),
        indicator=True
    )

    registros_a_cerrar = []
    registros_a_insertar = []
    ahora = datetime.now()

    for _, row in df_merge.iterrows():
        if row['_merge'] == 'left_only':
            registros_a_insertar.append({
                'sublinea_id': row['sublinea_id'],
                'componente_id': row['componente_id'],
                'cantidad': row['cantidad_nuevo']
            })
        elif row['_merge'] == 'right_only':
            registros_a_cerrar.append(int(row['id_version']))
        elif row['_merge'] == 'both':
            if round(row['cantidad_nuevo'], 4) != round(row['cantidad_viejo'], 4):
                registros_a_cerrar.append(int(row['id_version']))
                registros_a_insertar.append({
                    'sublinea_id': row['sublinea_id'],
                    'componente_id': row['componente_id'],
                    'cantidad': row['cantidad_nuevo']
                })

    if not registros_a_cerrar and not registros_a_insertar:
        logger.info("✅ No hay cambios en la lista de Google Sheets respecto al DWH. Historial intacto.")
        return

    with engine.begin() as conn:
        if registros_a_cerrar:
            ids_str = ', '.join(map(str, registros_a_cerrar))
            update_stmt = text(f"""
                UPDATE dwh_galan.dim_ficha_tecnica_historica
                SET is_active = FALSE, fecha_fin_vigencia = :ahora
                WHERE id_version IN ({ids_str})
            """)
            conn.execute(update_stmt, {"ahora": ahora})
            logger.info(f"📉 Se cerraron {len(registros_a_cerrar)} versiones obsoletas.")

        if registros_a_insertar:
            df_insert = pd.DataFrame(registros_a_insertar)

            # 🔥 FIX: Si la base de activos está vacía, es la carga inicial. Asignamos fecha histórica profunda.
            if df_activos.empty:
                df_insert['fecha_inicio_vigencia'] = '2000-01-01 00:00:00'
            else:
                df_insert['fecha_inicio_vigencia'] = ahora

            # 🔥 FIX: Se envía como string puro para evitar que Pandas colapse por el año 9999
            df_insert['fecha_fin_vigencia'] = '9999-12-31 23:59:59'
            df_insert['is_active'] = True

            df_insert.to_sql(
                name='dim_ficha_tecnica_historica',
                con=conn,
                schema='dwh_galan',
                if_exists='append',
                index=False
            )
            logger.info(
                f"📈 Se insertaron {len(registros_a_insertar)} nuevas versiones de componentes en la matriz SCD2.")


@flow(name="Pull: BOM from Google Sheets to DWH")
def flow_pull_production_bom():
    """Trae la Ficha Técnica (BOM) desde Google Sheets y gestiona el historial SCD2."""
    logger = get_run_logger()

    # 1. Obtener mapeos del DWH
    sub_map, comp_map = get_dwh_mappings()

    # 2. Extraer desde Google Sheets usando los mapeos para convertir nombres a IDs
    df_bom = extract_bom_from_gsheets(sub_map, comp_map)

    # 3. Aplicar SCD Tipo 2
    if df_bom is not None:
        apply_cdc_ficha_tecnica(df_bom)
        logger.info("✅ Proceso de consolidación histórica finalizado.")
    else:
        logger.error("❌ Falló la extracción o la lista está vacía.")


if __name__ == "__main__":
    flow_pull_production_bom()