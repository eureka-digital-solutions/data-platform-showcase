import os
import pandas as pd
from datetime import datetime
from prefect import flow, task, get_run_logger
import gspread
from google.oauth2.service_account import Credentials
from dotenv import load_dotenv, find_dotenv

# --- IMPORTACIONES DEL NÚCLEO LOCAL ---
from src.extraction.database import get_dwh_engine
from sqlalchemy import text

# Búsqueda automática del .env
load_dotenv(find_dotenv())

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT,
                                        os.getenv("GCP_SERVICE_ACCOUNT_FILE", "config/gcp-credentials.json"))
SPREADSHEET_ID_COSTOS = os.getenv("GSHEET_COSTOS_ID", "1Q1u7o3UM1xegC6LvjDMJnY5HPG_6FTbk3Jrs19LpgCI")


@task(name="Extraer Maestros para Mapeo Ficha Producto")
def get_dwh_mappings() -> tuple:
    """
    Extrae los catálogos del DWH para reconstruir las llaves de negocio exactas
    que se muestran en los menús desplegables de Google Sheets.
    """
    logger = get_run_logger()
    logger.info("📡 Obteniendo Maestros desde DWH para mapeo inverso...")
    engine = get_dwh_engine()

    with engine.connect() as conn:
        # 1. Mapeo de Productos (Soporta 'productobusqueda' y 'productonombre' por temas de histórico)
        df_prod = pd.read_sql("""
            SELECT 
                productoid, 
                productonombre, 
                CONCAT_WS(' | ', NULLIF(TRIM(productoid), ''), NULLIF(TRIM(productocodbar), ''), NULLIF(TRIM(productonombre), '')) as productobusqueda 
            FROM dwh_galan.vw_dim_producto
        """, conn)

        prod_map_busqueda = dict(zip(df_prod['productobusqueda'], df_prod['productoid']))
        prod_map_nombre = dict(zip(df_prod['productonombre'], df_prod['productoid']))

        # Consolidamos ambos en un solo diccionario (Si viene "Arequipe 1000 Grs" o si viene "0630 | ...")
        prod_map = {**prod_map_nombre, **prod_map_busqueda}

        # 2. Mapeo de Componentes (La tabla maestra exporta componente_id y componente_nombre)
        # La ficha histórica tiene el nombre directo ej: "BOLSA DOY PACK AREQUIPE"
        df_comp = pd.read_sql("SELECT componente_id, componente_nombre FROM dwh_galan.vw_dim_componentes", conn)
        comp_map = dict(zip(df_comp['componente_nombre'], df_comp['componente_id']))

    return prod_map, comp_map


@task(name="Pull: Extraer y Transformar Ficha Producto (GSheets)")
def extract_and_transform_ficha_producto(prod_map: dict, comp_map: dict):
    logger = get_run_logger()

    logger.info("🔌 Autenticando con Google Workspace y abriendo hoja de cálculo...")
    credentials = Credentials.from_service_account_file(
        GCP_SERVICE_ACCOUNT_FILE,
        scopes=["https://www.googleapis.com/auth/spreadsheets", "https://www.googleapis.com/auth/drive"]
    )
    gc = gspread.authorize(credentials)
    spreadsheet = gc.open_by_key(SPREADSHEET_ID_COSTOS)

    try:
        sheet = spreadsheet.worksheet("Ficha_Tecnica_Producto")
    except Exception as e:
        available_sheets = [ws.title for ws in spreadsheet.worksheets()]
        logger.error(
            f"❌ No se pudo encontrar la pestaña 'Ficha_Tecnica_Producto'. Pestañas disponibles: {available_sheets}")
        return None

    data = sheet.get_all_values()

    if not data or len(data) == 1:
        logger.warning("⚠️ La pestaña Ficha_Tecnica_Producto está vacía.")
        return None

    df = pd.DataFrame(data[1:], columns=data[0])

    # Estandarizar nombre de columna Categoría -> Categoria (ya que viene con tilde desde Sheets)
    df = df.rename(columns={'Categoría': 'Categoria'})

    # Asegurar que todas las columnas esperadas existan aunque estén vacías
    expected_cols = ["Producto", "Material_Empaque", "Cantidad", "Unidad", "Subproducto", "Categoria",
                     "Subproducto_Cantidad"]
    for col in expected_cols:
        if col not in df.columns:
            df[col] = None

    # --- UNPACK LOOKUPS (MAPEO LOCAL) ---
    logger.info("🔄 Aplicando mapeo (Unpack) a los códigos de negocio...")
    df['producto_id'] = df['Producto'].map(prod_map)
    df['componente_id'] = df['Material_Empaque'].map(comp_map)
    df['subproducto_id'] = df['Subproducto'].map(prod_map)

    # Limpieza de Nulos (PK: producto y componente)
    registros_iniciales = len(df)
    df = df.dropna(subset=['producto_id', 'componente_id'])

    if len(df) < registros_iniciales:
        logger.warning(
            f"⚠️ Se descartaron {registros_iniciales - len(df)} registros por cruce fallido con los maestros (Asegúrate de que los valores coincidan exactamente)."
        )

    # Casteo de tipos según DDL
    df['producto_id'] = df['producto_id'].astype(str).str.strip()
    df['componente_id'] = df['componente_id'].astype(str).str.strip()

    # Manejo de números con posibles comas (formato latino)
    df['cantidad'] = df['Cantidad'].astype(str).str.replace(',', '.')
    df['cantidad'] = pd.to_numeric(df['cantidad'], errors='coerce').fillna(0).astype(float)

    df['subproducto_cantidad'] = df['Subproducto_Cantidad'].astype(str).str.replace(',', '.')
    df['subproducto_cantidad'] = pd.to_numeric(df['subproducto_cantidad'], errors='coerce').astype(float)

    # Casteo de nuevos campos con limpieza de cadenas nulas para BD
    def clean_string_col(val):
        if pd.isna(val) or str(val).strip() in ['nan', 'None', '']:
            return None
        return str(val).strip()

    df['unidad'] = df['Unidad'].apply(clean_string_col)

    # Si Subproducto quedó vacío después del mapeo, lo volvemos None
    df['subproducto_id'] = df['subproducto_id'].apply(lambda x: None if pd.isna(x) else clean_string_col(x))

    df['categoria'] = df['Categoria'].apply(clean_string_col)
    df['fecha_sincronizacion'] = datetime.now()

    # Deduplicación por PK
    registros_antes = len(df)
    df = df.drop_duplicates(subset=['producto_id', 'componente_id'], keep='first')
    registros_despues = len(df)

    if registros_antes > registros_despues:
        logger.warning(
            f"🧹 Se eliminaron {registros_antes - registros_despues} registros duplicados de la misma mezcla Producto-Componente."
        )

    return df[[
        "producto_id", "componente_id", "cantidad", "unidad",
        "subproducto_id", "fecha_sincronizacion", "categoria", "subproducto_cantidad"
    ]]


@task(name="Aplicar CDC Histórico a Ficha Producto")
def apply_cdc_ficha_producto(df_gs_current: pd.DataFrame):
    """
    Motor de Control de Cambios (CDC) para gestionar el SCD Tipo 2 en PostgreSQL.
    """
    logger = get_run_logger()
    engine = get_dwh_engine()

    query_activos = """
        SELECT id_version, producto_id, componente_id, cantidad, unidad, subproducto_id, categoria, subproducto_cantidad
        FROM dwh_galan.dim_ficha_producto_historica 
        WHERE is_active = TRUE;
    """
    try:
        df_activos = pd.read_sql(query_activos, engine)
    except Exception:
        df_activos = pd.DataFrame(
            columns=['id_version', 'producto_id', 'componente_id', 'cantidad', 'unidad', 'subproducto_id', 'categoria',
                     'subproducto_cantidad'])

    df_gs_current['cantidad'] = df_gs_current['cantidad'].astype(float)
    df_gs_current['subproducto_cantidad'] = df_gs_current['subproducto_cantidad'].astype(float)

    if not df_activos.empty:
        df_activos['cantidad'] = df_activos['cantidad'].astype(float)
        df_activos['subproducto_cantidad'] = df_activos['subproducto_cantidad'].astype(float)

    merge_cols = ['producto_id', 'componente_id']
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

    def changed(val1, val2, is_numeric=False):
        if is_numeric:
            v1 = 0.0 if pd.isna(val1) else round(float(val1), 4)
            v2 = 0.0 if pd.isna(val2) else round(float(val2), 4)
            return v1 != v2
        else:
            v1 = None if pd.isna(val1) else str(val1).strip()
            v2 = None if pd.isna(val2) else str(val2).strip()
            return v1 != v2

    for _, row in df_merge.iterrows():
        if row['_merge'] == 'left_only':
            registros_a_insertar.append({
                'producto_id': row['producto_id'],
                'componente_id': row['componente_id'],
                'cantidad': row['cantidad_nuevo'],
                'unidad': row['unidad_nuevo'],
                'subproducto_id': row['subproducto_id_nuevo'],
                'categoria': row['categoria_nuevo'],
                'subproducto_cantidad': row['subproducto_cantidad_nuevo'],
                'fecha_sincronizacion': row['fecha_sincronizacion']
            })
        elif row['_merge'] == 'right_only':
            registros_a_cerrar.append(int(row['id_version']))
        elif row['_merge'] == 'both':
            if (changed(row['cantidad_nuevo'], row['cantidad_viejo'], True) or
                    changed(row['unidad_nuevo'], row['unidad_viejo']) or
                    changed(row['subproducto_id_nuevo'], row['subproducto_id_viejo']) or
                    changed(row['categoria_nuevo'], row['categoria_viejo']) or
                    changed(row['subproducto_cantidad_nuevo'], row['subproducto_cantidad_viejo'], True)):
                registros_a_cerrar.append(int(row['id_version']))
                registros_a_insertar.append({
                    'producto_id': row['producto_id'],
                    'componente_id': row['componente_id'],
                    'cantidad': row['cantidad_nuevo'],
                    'unidad': row['unidad_nuevo'],
                    'subproducto_id': row['subproducto_id_nuevo'],
                    'categoria': row['categoria_nuevo'],
                    'subproducto_cantidad': row['subproducto_cantidad_nuevo'],
                    'fecha_sincronizacion': row['fecha_sincronizacion']
                })

    if not registros_a_cerrar and not registros_a_insertar:
        logger.info("✅ No hay cambios en la lista de Google Sheets respecto al DWH. Historial intacto.")
        return

    with engine.begin() as conn:
        if registros_a_cerrar:
            ids_str = ', '.join(map(str, registros_a_cerrar))
            update_stmt = text(f"""
                UPDATE dwh_galan.dim_ficha_producto_historica
                SET is_active = FALSE, fecha_fin_vigencia = :ahora
                WHERE id_version IN ({ids_str})
            """)
            conn.execute(update_stmt, {"ahora": ahora})
            logger.info(f"📉 Se cerraron {len(registros_a_cerrar)} versiones obsoletas.")

        if registros_a_insertar:
            df_insert = pd.DataFrame(registros_a_insertar)
            df_insert['fecha_inicio_vigencia'] = ahora
            df_insert['fecha_fin_vigencia'] = '9999-12-31 23:59:59'
            df_insert['is_active'] = True

            df_insert.to_sql(
                name='dim_ficha_producto_historica',
                con=conn,
                schema='dwh_galan',
                if_exists='append',
                index=False
            )
            logger.info(f"📈 Se insertaron {len(registros_a_insertar)} nuevas versiones en la matriz SCD2.")


@flow(name="Galan: Sync Ficha Técnica Producto")
def flow_sync_ficha_producto():
    """Flujo principal que extrae datos de Google Sheets (Costos), mapea internamente e inserta en DWH."""
    logger = get_run_logger()

    # 1. Obtener diccionarios de traducción (desde DWH)
    prod_map, comp_map = get_dwh_mappings()

    # 2. Extracción y mapeo local
    df_ficha = extract_and_transform_ficha_producto(prod_map, comp_map)

    # 3. Aplicar SCD Tipo 2
    if df_ficha is not None and not df_ficha.empty:
        apply_cdc_ficha_producto(df_ficha)
        logger.info("✅ Proceso de consolidación histórica finalizado.")
    else:
        logger.warning("💤 No se encontraron datos válidos para procesar. Extracción vacía.")


if __name__ == "__main__":
    state = flow_sync_ficha_producto()
    if hasattr(state, 'is_failed') and state.is_failed():
        print(f"❌ EL FLUJO FALLÓ: {state.message}")
        raise Exception("Fallo en la ejecución del flujo de Prefect")