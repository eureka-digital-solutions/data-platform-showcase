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


# =====================================================================
# 1. PARAMETROS GENERALES
# =====================================================================

@task(name="Extraer Parametros Generales GSheets")
def extract_and_transform_parametros_generales():
    logger = get_run_logger()
    sheet_name = "Parametros_Generales"
    logger.info(f"🔌 Autenticando con Google Workspace y abriendo hoja: {sheet_name}...")

    scopes = [
        'https://www.googleapis.com/auth/spreadsheets.readonly',
        'https://www.googleapis.com/auth/drive.readonly'
    ]

    try:
        credentials = Credentials.from_service_account_file(GCP_SERVICE_ACCOUNT_FILE, scopes=scopes)
        gc = gspread.authorize(credentials)
        worksheet = gc.open_by_key(SPREADSHEET_ID_COSTOS).worksheet(sheet_name)

        data = worksheet.get_all_records()
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning(f"⚠️ La lista de Google Sheets {sheet_name} está vacía.")
            return None

        # Renombrar columnas para estandarizar
        df = df.rename(columns={
            "Nombre": "nombre",
            "Valor": "valor"
        })

        # Limpieza
        df = df.dropna(subset=['nombre'])
        df = df[df['nombre'].str.strip() != '']

        df['nombre'] = df['nombre'].astype(str).str.strip()

        # Limpieza de valores numéricos (reemplazo de coma por punto)
        df['valor'] = df['valor'].astype(str).str.replace(',', '.')
        df['valor'] = pd.to_numeric(df['valor'], errors='coerce').fillna(0)

        df['fecha_sync'] = datetime.now()

        # Deduplicar por si acaso (llave nombre)
        df = df.drop_duplicates(subset=['nombre'], keep='first')

        logger.info(f"📦 Registros válidos listos para cargar ({sheet_name}): {len(df)}")
        return df[['nombre', 'valor', 'fecha_sync']]

    except Exception as e:
        logger.error(f"❌ Error en la extracción de {sheet_name}: {e}")
        raise RuntimeError(f"Error extrayendo GSheets: {e}")


@task(name="Aplicar CDC Histórico a Parametros Costos")
def apply_cdc_parametros_costos(df_gs_current: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    query_activos = """
        SELECT id_version, nombre, valor
        FROM dwh_galan.parametros_costos_historica 
        WHERE is_active = TRUE;
    """
    try:
        df_activos = pd.read_sql(query_activos, engine)
    except Exception:
        df_activos = pd.DataFrame(columns=['id_version', 'nombre', 'valor'])

    df_gs_current['valor'] = df_gs_current['valor'].astype(float)
    if not df_activos.empty:
        df_activos['valor'] = df_activos['valor'].astype(float)

    merge_cols = ['nombre']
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

    def changed(val1, val2):
        v1 = 0.0 if pd.isna(val1) else round(float(val1), 4)
        v2 = 0.0 if pd.isna(val2) else round(float(val2), 4)
        return v1 != v2

    for _, row in df_merge.iterrows():
        if row['_merge'] == 'left_only':
            registros_a_insertar.append({
                'nombre': row['nombre'],
                'valor': row['valor_nuevo'],
                'fecha_sync': row['fecha_sync']
            })
        elif row['_merge'] == 'right_only':
            registros_a_cerrar.append(int(row['id_version']))
        elif row['_merge'] == 'both':
            if changed(row['valor_nuevo'], row['valor_viejo']):
                registros_a_cerrar.append(int(row['id_version']))
                registros_a_insertar.append({
                    'nombre': row['nombre'],
                    'valor': row['valor_nuevo'],
                    'fecha_sync': row['fecha_sync']
                })

    if not registros_a_cerrar and not registros_a_insertar:
        logger.info("🛡️ No hay cambios en Parametros Generales. Historial intacto.")
        return

    with engine.begin() as conn:
        if registros_a_cerrar:
            ids_str = ', '.join(map(str, registros_a_cerrar))
            update_stmt = text(f"""
                UPDATE dwh_galan.parametros_costos_historica
                SET is_active = FALSE, fecha_fin_vigencia = :ahora
                WHERE id_version IN ({ids_str})
            """)
            conn.execute(update_stmt, {"ahora": ahora})
            logger.info(f"🔄 Se cerraron {len(registros_a_cerrar)} versiones obsoletas de parámetros.")

        if registros_a_insertar:
            df_insert = pd.DataFrame(registros_a_insertar)
            df_insert['fecha_inicio_vigencia'] = '2000-01-01 00:00:00' if df_activos.empty else ahora
            df_insert['fecha_fin_vigencia'] = '9999-12-31 23:59:59'
            df_insert['is_active'] = True

            df_insert.to_sql(
                name='parametros_costos_historica',
                con=conn,
                schema='dwh_galan',
                if_exists='append',
                index=False
            )
            logger.info(f"🚀 Se insertaron {len(registros_a_insertar)} nuevas versiones de parámetros.")


# =====================================================================
# 2. PARAMETROS ESTANDARIZACIÓN (TIPO_LECHE)
# =====================================================================

@task(name="Extraer Parametros Estandarización GSheets")
def extract_and_transform_tipo_leche():
    logger = get_run_logger()
    sheet_name = "Parametros_Estandarizacion_Leche"
    logger.info(f"🔌 Autenticando con Google Workspace y abriendo hoja: {sheet_name}...")

    scopes = [
        'https://www.googleapis.com/auth/spreadsheets.readonly',
        'https://www.googleapis.com/auth/drive.readonly'
    ]

    try:
        credentials = Credentials.from_service_account_file(GCP_SERVICE_ACCOUNT_FILE, scopes=scopes)
        gc = gspread.authorize(credentials)
        worksheet = gc.open_by_key(SPREADSHEET_ID_COSTOS).worksheet(sheet_name)

        data = worksheet.get_all_records()
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning(f"⚠️ La lista de Google Sheets {sheet_name} está vacía.")
            return None

        # Estandarizar nombres de columnas a minúsculas y sin espacios para evitar KeyErrors
        df.columns = df.columns.str.lower().str.strip()

        df = df.rename(columns={
            "id producto": "producto_id",
            "tipo de leche": "producto_nombre",
            "leche en batche": "leche_en_batch",
            "% grasa objetivo": "grasa_objetivo_porcentaje",
            "crema extraida por batche": "crema_extraida_por_batch_kg",
            "crema extraida (kg)": "crema_extraida_por_batch_kg",
            "sublinea": "sublinea_nombre",
            "sublínea": "sublinea_nombre"
        })

        df = df.dropna(subset=['producto_id'])
        df = df[df['producto_id'].str.strip() != '']

        df['producto_id'] = df['producto_id'].astype(str).str.strip()
        df['producto_nombre'] = df['producto_nombre'].astype(str).str.strip()

        df['leche_en_batch'] = df['leche_en_batch'].astype(str).str.replace(',', '.')
        df['leche_en_batch'] = pd.to_numeric(df['leche_en_batch'], errors='coerce').fillna(0)

        df['grasa_objetivo_porcentaje'] = df['grasa_objetivo_porcentaje'].astype(str).str.replace(',', '.')
        df['grasa_objetivo_porcentaje'] = pd.to_numeric(df['grasa_objetivo_porcentaje'], errors='coerce')

        # Control de existencia de la columna para evitar KeyError si la GSheet aún no se ha actualizado
        if 'crema_extraida_por_batch_kg' not in df.columns:
            df['crema_extraida_por_batch_kg'] = pd.NA

        df['crema_extraida_por_batch_kg'] = df['crema_extraida_por_batch_kg'].astype(str).str.replace(',', '.')
        df['crema_extraida_por_batch_kg'] = pd.to_numeric(df['crema_extraida_por_batch_kg'], errors='coerce')

        df['fecha_sync'] = datetime.now()

        df = df.drop_duplicates(subset=['producto_id'], keep='first')

        # Mapeo dinámico de sublinea_nombre a sublinea_id
        engine = get_dwh_engine()
        try:
            query = "SELECT sublinea_id, sublinea_nombre FROM dwh_galan.vw_dim_sublineas"
            df_sublineas = pd.read_sql(query, engine)
            map_sublineas = dict(
                zip(df_sublineas['sublinea_nombre'].str.strip().str.upper(), df_sublineas['sublinea_id']))

            # Map sublinea_id and force errors to NaNs, then convert to Int64 to allow nullable ints
            if 'sublinea_nombre' not in df.columns:
                logger.error(
                    f"❌ La columna 'sublinea_nombre' no se encontró después del renombre. Columnas actuales: {df.columns.tolist()}")
            else:
                logger.info(f"🔎 Mapeando sublineas... Muestra GSheet: {df['sublinea_nombre'].dropna().head().tolist()}")

            df['sublinea_id'] = df.get('sublinea_nombre', pd.Series(dtype=str)).astype(str).str.strip().str.upper().map(
                map_sublineas)
            logger.info(f"🔎 Muestra Mapeada IDs: {df['sublinea_id'].dropna().head().tolist()}")

            df['sublinea_id'] = pd.to_numeric(df['sublinea_id'], errors='coerce').astype('Int64')
        except Exception as e:
            logger.error(f"⚠️ Error CRÍTICO obteniendo el mapeo de sublíneas desde DWH: {e}")
            raise

        logger.info(f"📦 Registros válidos listos para cargar ({sheet_name}): {len(df)}")
        return df[['producto_id', 'producto_nombre', 'leche_en_batch', 'grasa_objetivo_porcentaje',
                   'crema_extraida_por_batch_kg', 'fecha_sync',
                   'sublinea_id']]

    except Exception as e:
        logger.error(f"❌ Error en la extracción de {sheet_name}: {e}")
        raise RuntimeError(f"Error extrayendo GSheets: {e}")


@task(name="Aplicar CDC Histórico a Tipo Leche")
def apply_cdc_tipo_leche(df_gs_current: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    query_activos = """
        SELECT id_version, producto_id, producto_nombre, leche_en_batch, grasa_objetivo_porcentaje, crema_extraida_por_batch_kg, sublinea_id
        FROM dwh_galan.tipo_leche_historica 
        WHERE is_active = TRUE;
    """
    try:
        df_activos = pd.read_sql(query_activos, engine)
    except Exception:
        df_activos = pd.DataFrame(
            columns=['id_version', 'producto_id', 'producto_nombre', 'leche_en_batch', 'grasa_objetivo_porcentaje',
                     'crema_extraida_por_batch_kg',
                     'sublinea_id'])

    df_gs_current['leche_en_batch'] = df_gs_current['leche_en_batch'].astype(float)
    df_gs_current['grasa_objetivo_porcentaje'] = df_gs_current['grasa_objetivo_porcentaje'].astype(float)
    df_gs_current['crema_extraida_por_batch_kg'] = df_gs_current['crema_extraida_por_batch_kg'].astype(float)

    if not df_activos.empty:
        df_activos['leche_en_batch'] = df_activos['leche_en_batch'].astype(float)
        df_activos['grasa_objetivo_porcentaje'] = df_activos['grasa_objetivo_porcentaje'].astype(float)
        df_activos['crema_extraida_por_batch_kg'] = df_activos['crema_extraida_por_batch_kg'].astype(float)

    merge_cols = ['producto_id']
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
                'producto_nombre': row['producto_nombre_nuevo'],
                'leche_en_batch': row['leche_en_batch_nuevo'],
                'grasa_objetivo_porcentaje': row['grasa_objetivo_porcentaje_nuevo'] if pd.notna(
                    row['grasa_objetivo_porcentaje_nuevo']) else None,
                'crema_extraida_por_batch_kg': row['crema_extraida_por_batch_kg_nuevo'] if pd.notna(
                    row['crema_extraida_por_batch_kg_nuevo']) else None,
                'sublinea_id': int(row['sublinea_id_nuevo']) if pd.notna(row['sublinea_id_nuevo']) else None,
                'fecha_sync': row['fecha_sync']
            })
        elif row['_merge'] == 'right_only':
            registros_a_cerrar.append(int(row['id_version']))
        elif row['_merge'] == 'both':
            if (changed(row['producto_nombre_nuevo'], row['producto_nombre_viejo']) or
                    changed(row['leche_en_batch_nuevo'], row['leche_en_batch_viejo'], True) or
                    changed(row['grasa_objetivo_porcentaje_nuevo'], row['grasa_objetivo_porcentaje_viejo'], True) or
                    changed(row['crema_extraida_por_batch_kg_nuevo'], row['crema_extraida_por_batch_kg_viejo'], True) or
                    changed(row['sublinea_id_nuevo'], row['sublinea_id_viejo'], True)):
                registros_a_cerrar.append(int(row['id_version']))
                registros_a_insertar.append({
                    'producto_id': row['producto_id'],
                    'producto_nombre': row['producto_nombre_nuevo'],
                    'leche_en_batch': row['leche_en_batch_nuevo'],
                    'grasa_objetivo_porcentaje': row['grasa_objetivo_porcentaje_nuevo'] if pd.notna(
                        row['grasa_objetivo_porcentaje_nuevo']) else None,
                    'crema_extraida_por_batch_kg': row['crema_extraida_por_batch_kg_nuevo'] if pd.notna(
                        row['crema_extraida_por_batch_kg_nuevo']) else None,
                    'sublinea_id': int(row['sublinea_id_nuevo']) if pd.notna(row['sublinea_id_nuevo']) else None,
                    'fecha_sync': row['fecha_sync']
                })

    if not registros_a_cerrar and not registros_a_insertar:
        logger.info("🛡️ No hay cambios en Parametros Estandarización. Historial intacto.")
        return

    with engine.begin() as conn:
        if registros_a_cerrar:
            ids_str = ', '.join(map(str, registros_a_cerrar))
            update_stmt = text(f"""
                UPDATE dwh_galan.tipo_leche_historica
                SET is_active = FALSE, fecha_fin_vigencia = :ahora
                WHERE id_version IN ({ids_str})
            """)
            conn.execute(update_stmt, {"ahora": ahora})
            logger.info(f"🔄 Se cerraron {len(registros_a_cerrar)} versiones obsoletas de estandarización.")

        if registros_a_insertar:
            df_insert = pd.DataFrame(registros_a_insertar)
            df_insert['fecha_inicio_vigencia'] = '2000-01-01 00:00:00' if df_activos.empty else ahora
            df_insert['fecha_fin_vigencia'] = '9999-12-31 23:59:59'
            df_insert['is_active'] = True

            df_insert.to_sql(
                name='tipo_leche_historica',
                con=conn,
                schema='dwh_galan',
                if_exists='append',
                index=False
            )
            logger.info(f"🚀 Se insertaron {len(registros_a_insertar)} nuevas versiones de estandarización.")


# =====================================================================
# 3. PARAMETROS DE CREMA (TIPO_CREMA)
# =====================================================================

@task(name="Extraer Parametros Crema GSheets")
def extract_and_transform_tipo_crema():
    logger = get_run_logger()
    sheet_name = "Parametros_Crema"
    logger.info(f"🔌 Autenticando con Google Workspace y abriendo hoja: {sheet_name}...")

    scopes = [
        'https://www.googleapis.com/auth/spreadsheets.readonly',
        'https://www.googleapis.com/auth/drive.readonly'
    ]

    try:
        credentials = Credentials.from_service_account_file(GCP_SERVICE_ACCOUNT_FILE, scopes=scopes)
        gc = gspread.authorize(credentials)
        worksheet = gc.open_by_key(SPREADSHEET_ID_COSTOS).worksheet(sheet_name)

        data = worksheet.get_all_records()
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning(f"⚠️ La lista de Google Sheets {sheet_name} está vacía.")
            return None

        # Estandarizar
        df.columns = df.columns.str.lower().str.strip()
        df = df.rename(columns={
            "tipo de crema": "tipo_crema",
            "sublinea": "sublinea_nombre",
            "sublínea": "sublinea_nombre"
        })

        if 'tipo_crema' not in df.columns:
            logger.error(f"❌ La columna 'tipo de crema' no se encontró. Columnas actuales: {df.columns.tolist()}")
            return None

        df = df.dropna(subset=['tipo_crema'])
        df = df[df['tipo_crema'].str.strip() != '']
        df['tipo_crema'] = df['tipo_crema'].astype(str).str.strip()

        df['fecha_sync'] = datetime.now()
        df = df.drop_duplicates(subset=['tipo_crema'], keep='first')

        # Mapeo dinámico de sublinea_nombre a sublinea_id
        engine = get_dwh_engine()
        try:
            query = "SELECT sublinea_id, sublinea_nombre FROM dwh_galan.vw_dim_sublineas"
            df_sublineas = pd.read_sql(query, engine)
            map_sublineas = dict(
                zip(df_sublineas['sublinea_nombre'].str.strip().str.upper(), df_sublineas['sublinea_id']))

            df['sublinea_id'] = df.get('sublinea_nombre', pd.Series(dtype=str)).astype(str).str.strip().str.upper().map(
                map_sublineas)
            df['sublinea_id'] = pd.to_numeric(df['sublinea_id'], errors='coerce').astype('Int64')
        except Exception as e:
            logger.error(f"⚠️ Error CRÍTICO obteniendo el mapeo de sublíneas desde DWH: {e}")
            raise

        return df[['tipo_crema', 'sublinea_id', 'fecha_sync']]

    except Exception as e:
        logger.error(f"❌ Error en la extracción de {sheet_name}: {e}")
        raise RuntimeError(f"Error extrayendo GSheets: {e}")


@task(name="Aplicar CDC Histórico a Tipo Crema")
def apply_cdc_tipo_crema(df_gs_current: pd.DataFrame):
    logger = get_run_logger()
    engine = get_dwh_engine()

    query_activos = """
        SELECT id_version, tipo_crema, sublinea_id
        FROM dwh_galan.tipo_crema_historica 
        WHERE is_active = TRUE;
    """
    try:
        df_activos = pd.read_sql(query_activos, engine)
    except Exception:
        df_activos = pd.DataFrame(columns=['id_version', 'tipo_crema', 'sublinea_id'])

    merge_cols = ['tipo_crema']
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
                'tipo_crema': row['tipo_crema'],
                'sublinea_id': int(row['sublinea_id_nuevo']) if pd.notna(row['sublinea_id_nuevo']) else None,
                'fecha_sync': row['fecha_sync']
            })
        elif row['_merge'] == 'right_only':
            registros_a_cerrar.append(int(row['id_version']))
        elif row['_merge'] == 'both':
            if changed(row['sublinea_id_nuevo'], row['sublinea_id_viejo'], True):
                registros_a_cerrar.append(int(row['id_version']))
                registros_a_insertar.append({
                    'tipo_crema': row['tipo_crema'],
                    'sublinea_id': int(row['sublinea_id_nuevo']) if pd.notna(row['sublinea_id_nuevo']) else None,
                    'fecha_sync': row['fecha_sync']
                })

    if not registros_a_cerrar and not registros_a_insertar:
        logger.info("🛡️ No hay cambios en Parametros Crema. Historial intacto.")
        return

    with engine.begin() as conn:
        if registros_a_cerrar:
            ids_str = ', '.join(map(str, registros_a_cerrar))
            update_stmt = text(f"""
                UPDATE dwh_galan.tipo_crema_historica
                SET is_active = FALSE, fecha_fin_vigencia = :ahora
                WHERE id_version IN ({ids_str})
            """)
            conn.execute(update_stmt, {"ahora": ahora})
            logger.info(f"🔄 Se cerraron {len(registros_a_cerrar)} versiones obsoletas de crema.")

        if registros_a_insertar:
            df_insert = pd.DataFrame(registros_a_insertar)
            df_insert['fecha_inicio_vigencia'] = '2000-01-01 00:00:00' if df_activos.empty else ahora
            df_insert['fecha_fin_vigencia'] = '9999-12-31 23:59:59'
            df_insert['is_active'] = True

            df_insert.to_sql(
                name='tipo_crema_historica',
                con=conn,
                schema='dwh_galan',
                if_exists='append',
                index=False
            )
            logger.info(f"🚀 Se insertaron {len(registros_a_insertar)} nuevas versiones de crema.")


# =====================================================================
# 4. PARAMETROS RECORTES (SCD1)
# =====================================================================

@task(name="Extraer Parametros Recortes GSheets")
def extract_and_transform_tipo_recorte():
    logger = get_run_logger()
    sheet_name = "Parametros_Recortes"
    logger.info(f"🔌 Autenticando con Google Workspace y abriendo hoja: {sheet_name}...")

    scopes = [
        'https://www.googleapis.com/auth/spreadsheets.readonly',
        'https://www.googleapis.com/auth/drive.readonly'
    ]

    try:
        credentials = Credentials.from_service_account_file(GCP_SERVICE_ACCOUNT_FILE, scopes=scopes)
        gc = gspread.authorize(credentials)
        worksheet = gc.open_by_key(SPREADSHEET_ID_COSTOS).worksheet(sheet_name)

        data = worksheet.get_all_records()
        df = pd.DataFrame(data)

        if df.empty:
            logger.warning(f"⚠️ La lista de Google Sheets {sheet_name} está vacía.")
            return None

        # Estandarizar
        df.columns = df.columns.str.lower().str.strip()
        df = df.rename(columns={
            "tipo recorte": "tipo_recorte",
            "sublinea": "sublinea_nombre",
            "sublínea": "sublinea_nombre",
            "producto destino": "producto_destino"
        })

        if 'tipo_recorte' not in df.columns:
            logger.error(f"❌ La columna 'tipo recorte' no se encontró. Columnas actuales: {df.columns.tolist()}")
            return None

        df = df.dropna(subset=['tipo_recorte'])
        df = df[df['tipo_recorte'].str.strip() != '']
        df['tipo_recorte'] = df['tipo_recorte'].astype(str).str.strip()

        # Extraer el productoid (asumiendo formato "PP0101 | Recortes...")
        df['productoid'] = df['tipo_recorte'].apply(lambda x: str(x).split('|')[0].strip())

        # Extraer el producto_destino_id si existe
        if 'producto_destino' in df.columns:
            df['producto_destino_id'] = df['producto_destino'].apply(
                lambda x: str(x).split('|')[0].strip() if pd.notna(x) and str(x).strip() != '' else None
            )
        else:
            df['producto_destino_id'] = None

        # Mapeo dinámico de sublinea_nombre a sublinea_id
        engine = get_dwh_engine()
        try:
            query = "SELECT maestro_id as sublinea_id, nombre_display as sublinea_nombre FROM dwh_galan.vw_master_produccion_sp"
            df_sublineas = pd.read_sql(query, engine)
            map_sublineas = dict(
                zip(df_sublineas['sublinea_nombre'].str.strip().str.upper(), df_sublineas['sublinea_id']))

            df['sublinea_id'] = df.get('sublinea_nombre', pd.Series(dtype=str)).astype(str).str.strip().str.upper().map(
                map_sublineas)
            df['sublinea_id'] = pd.to_numeric(df['sublinea_id'], errors='coerce').astype('Int64')
        except Exception as e:
            logger.error(f"⚠️ Error CRÍTICO obteniendo el mapeo de sublíneas desde DWH: {e}")
            raise

        return df[['productoid', 'sublinea_id', 'producto_destino_id']]

    except Exception as e:
        logger.error(f"❌ Error en la extracción de {sheet_name}: {e}")
        raise RuntimeError(f"Error extrayendo GSheets: {e}")


@task(name="Cargar Parametros Recortes (SCD1)")
def load_parametros_recortes_to_dwh(df):
    if df is None or df.empty:
        return
    logger = get_run_logger()
    engine = get_dwh_engine()
    try:
        # Reemplazo completo (SCD1) preservando la tabla para no romper vistas dependientes
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM dwh_galan.dim_recortes_mapeo;"))

        df.to_sql("dim_recortes_mapeo", engine, schema="dwh_galan", if_exists="append", index=False)

        logger.info(f"✅ {len(df)} registros de Parametros_Recortes sincronizados a dwh_galan.dim_recortes_mapeo.")
    except Exception as e:
        logger.error(f"❌ Error cargando Parametros_Recortes a Postgres: {e}")
        raise


# =====================================================================
# 5. FLUJO PRINCIPAL UNIFICADO
# =====================================================================

@flow(name="Galan: Sync Maestros de Parametros (SCD2)")
def flow_sync_maestros_parametros():
    """Flujo unificado para extraer parámetros de Google Sheets e insertar en DWH."""
    logger = get_run_logger()

    # 1. Parámetros Generales
    df_generales = extract_and_transform_parametros_generales()
    if df_generales is not None and not df_generales.empty:
        apply_cdc_parametros_costos(df_generales)
        logger.info("✅ Procesamiento de Parametros Generales finalizado.")
    else:
        logger.warning("⚠️ Saltando sincronización de Parametros Generales.")

    # 2. Parámetros Estandarización
    df_estandarizacion = extract_and_transform_tipo_leche()
    if df_estandarizacion is not None and not df_estandarizacion.empty:
        apply_cdc_tipo_leche(df_estandarizacion)
        logger.info("✅ Procesamiento de Parametros Estandarización finalizado.")
    else:
        logger.warning("⚠️ Saltando sincronización de Parametros Estandarización.")

    # 3. Parámetros Crema
    df_crema = extract_and_transform_tipo_crema()
    if df_crema is not None and not df_crema.empty:
        apply_cdc_tipo_crema(df_crema)
        logger.info("✅ Procesamiento de Parametros Crema finalizado.")
    else:
        logger.warning("⚠️ Saltando sincronización de Parametros Crema.")

    # 4. Parámetros Recortes
    df_recortes = extract_and_transform_tipo_recorte()
    if df_recortes is not None and not df_recortes.empty:
        load_parametros_recortes_to_dwh(df_recortes)
        logger.info("✅ Procesamiento de Parametros Recortes finalizado.")
    else:
        logger.warning("⚠️ Saltando sincronización de Parametros Recortes.")


if __name__ == "__main__":
    flow_sync_maestros_parametros()
