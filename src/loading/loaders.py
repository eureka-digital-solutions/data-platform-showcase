import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine
from datetime import datetime, timedelta
import logging
from typing import List, Optional

# Importamos el extractor para reutilizarlo en el Window Refresh
from src.extraction.extractors import extract_incremental

# Configuración básica de logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# --- CONFIGURACIÓN DE EXCLUSIONES (SCHEMA ENFORCEMENT) ---
# Soporta llaves específicas "esquema.tabla" para aplicar reglas por empresa.
GLOBAL_EXCLUDED_COLUMNS = {

    "arcoerp_galanerp.kardexproducto": [
        "kardexproductoentradas_lt",
        "kardexproductosalidas_lt",
        "kardexproductoentradas_kg",
        "kardexproductosalidas_kg"
    ],

    "arcoerp_alpererp.compradetalle": [
        "fecha_insercion"
    ],

    "arcoerp_alpererp.producto": [
            "galanproductoid",
            "galanproductoequiv"
    ],

    "arcoerp_galanerp.facturadetalle": [
        "fecha_insercion"
    ],
}


def get_target_columns(engine: Engine, schema: str, table_name: str) -> List[str]:
    """
    Consulta la Metadata de Postgres para obtener las columnas reales de la tabla destino.
    Aplica filtro de exclusión sumando reglas globales y específicas por esquema.
    """
    query = text(f"""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = :schema
          AND table_name = :table
    """)

    with engine.connect() as conn:
        cols = conn.execute(query, {"schema": schema, "table": table_name.lower()}).fetchall()

    # 1. Lista base de columnas en destino
    all_columns = [c[0] for c in cols]

    # 2. Construir llaves de búsqueda
    simple_key = table_name.lower()  # Ej: "cliente"
    specific_key = f"{schema}.{table_name}".lower()  # Ej: "arcoerp_alpererp.compradetalle"

    # 3. Recolectar exclusiones (Prioridad a la llave específica)
    exclusions = set()

    # A) Buscar regla Global (si existiera)
    if simple_key in GLOBAL_EXCLUDED_COLUMNS:
        exclusions.update(GLOBAL_EXCLUDED_COLUMNS[simple_key])

    # B) Buscar regla Específica (Prioritaria)
    if specific_key in GLOBAL_EXCLUDED_COLUMNS:
        exclusions.update(GLOBAL_EXCLUDED_COLUMNS[specific_key])

    # 4. Aplicar Filtro
    if exclusions:
        final_columns = [col for col in all_columns if col not in exclusions]

        # Log de advertencia para trazabilidad
        ignored = [col for col in all_columns if col in exclusions]
        if ignored:
            logger.info(f"🛡️  [{schema}.{table_name}] Excluyendo columnas calculadas: {ignored}")

        return final_columns

    return all_columns


def upsert_data(
        engine: Engine,
        df: pd.DataFrame,
        schema: str,
        table_name: str,
        conflict_columns: List[str],
        batch_size: int = 10000
):
    """
    Carga Profesional con UPSERT (Insert On Conflict) vía Staging Table.

    ESTRATEGIA V2 (BUGFIX DatatypeMismatch):
    En lugar de dejar que Pandas cree la tabla 'stg_' (if_exists='replace'),
    usamos SQL para clonar la estructura exacta del destino (LIKE ...).
    Esto asegura que los tipos de datos (INT, DATE) sean idénticos y evita errores
    de casting (Texto vs Entero).
    """
    if df.empty:
        return

    # --- CORRECCIÓN CRÍTICA ---
    # Forzamos minúsculas para alinear Pandas (que entrecomilla) con Postgres (que aplana).
    table_name = table_name.lower()
    # --------------------------

    # Normalizar nombres de columnas del DF a minúsculas
    df.columns = [c.lower() for c in df.columns]

    # Definir nombres completos
    stg_table = f"stg_{table_name}"
    full_target = f"{schema}.{table_name}"
    full_stg = f"{schema}.{stg_table}"  # La tabla stg vive en el mismo esquema

    # conflict_columns a minúsculas
    conflict_columns = [c.lower() for c in conflict_columns]

    with engine.begin() as conn:  # Transacción atómica
        try:
            # 1. Preparar Staging Table (CLONADO ESTRUCTURAL)
            # Borrar residuos anteriores
            conn.execute(text(f"DROP TABLE IF EXISTS {full_stg}"))

            # Crear STG copiando la estructura exacta del Target (Tipos, Nulls, Defaults)
            # EXCLUDING INDEXES para que la carga sea rápida
            conn.execute(text(f"CREATE TABLE {full_stg} (LIKE {full_target} INCLUDING DEFAULTS)"))

            # 2. Subir datos a Staging (Append)
            # Como la tabla ya existe con los tipos correctos, usamos 'append'.
            # El driver (psycopg2) intentará convertir los tipos de Python a los de Postgres.
            df.to_sql(
                name=stg_table,
                con=conn,
                schema=schema,
                if_exists='append',  # <--- CAMBIO CLAVE
                index=False,
                chunksize=batch_size
            )

            # 3. Construir el Query de Upsert Dinámico
            cols = [f'"{c}"' for c in df.columns]
            cols_str = ", ".join(cols)

            # Columnas a actualizar (SET col = EXCLUDED.col)
            # EXCLUIMOS la PK del SET porque es redundante.
            update_cols = [
                f'"{c}" = EXCLUDED."{c}"'
                for c in df.columns
                if c not in conflict_columns
            ]
            update_str = ", ".join(update_cols)

            conflict_str = ", ".join([f'"{c}"' for c in conflict_columns])

            # El Query Maestro
            upsert_sql = f"""
                INSERT INTO {full_target} ({cols_str})
                SELECT {cols_str} FROM {full_stg}
                ON CONFLICT ({conflict_str})
                DO UPDATE SET
                    {update_str};
            """

            # 4. Ejecutar Upsert
            conn.execute(text(upsert_sql))

            # 5. Limpieza (Borrar Staging)
            conn.execute(text(f"DROP TABLE IF EXISTS {full_stg}"))

            logger.info(f"✅ Upsert exitoso en {full_target}: {len(df)} filas procesadas.")

        except Exception as e:
            logger.error(f"❌ Falló Upsert en {table_name}: {e}")
            # Intentar limpiar la tabla stg en caso de error para no dejar basura
            try:
                conn.execute(text(f"DROP TABLE IF EXISTS {full_stg}"))
            except:
                pass
            raise e


def execute_window_refresh(
        source_engine: Engine,
        target_engine: Engine,
        table_name: str,
        schema: str,
        date_col: str,
        pk_columns: List[str],
        lookback_days: int = 7,
        join_table: Optional[str] = None,
        join_on_col: Optional[str] = None,
        upper_bound: datetime = None  # <--- NUEVO ARGUMENTO
):
    """
    Estrategia de Refresco de Ventana (Window Refresh).
    """

    # 1. Definir Ventana (Congelando el tiempo si viene upper_bound)
    if upper_bound is None:
        upper_bound = datetime.now()

    start_date = upper_bound - timedelta(days=lookback_days)

    logger.info(f"🔄 Iniciando Window Refresh para {table_name} (Ventana: {start_date} -> {upper_bound})")

    # 2. Obtener columnas válidas del destino
    columns_target = get_target_columns(target_engine, schema, table_name)

    # 3. Reutilizar el Extractor (DRY)
    batch_gen = extract_incremental(
        engine=source_engine,
        table_name=table_name,
        date_col=date_col,
        last_date=start_date,
        upper_bound=upper_bound,  # <--- Usamos la misma cota superior
        batch_size=10000,
        columns_to_select=columns_target,
        sorting_cols=pk_columns,
        join_table=join_table,
        join_on_col=join_on_col
    )

    total_refreshed = 0

    # 4. Cargar (Upsert) cada lote
    for df_batch in batch_gen:
        upsert_data(
            engine=target_engine,
            df=df_batch,
            schema=schema,
            table_name=table_name,
            conflict_columns=pk_columns
        )
        total_refreshed += len(df_batch)

    logger.info(f"✅ Window Refresh completado. {total_refreshed} registros sincronizados en {table_name}.")


def overwrite_data(
        engine: Engine,
        df: pd.DataFrame,
        schema: str,
        table_name: str,
        batch_size: int = 10000
):
    """
    Estrategia Full Refresh: TRUNCATE + INSERT BULK.
    Ideal para tablas maestras sin campo de fecha confiable o snapshots diarios.
    """
    if df.empty:
        return

    table_name = table_name.lower()
    full_target = f"{schema}.{table_name}"

    # Normalizar columnas
    df.columns = [c.lower() for c in df.columns]

    with engine.begin() as conn:
        # 1. TRUNCATE (Rápido y furioso)
        # Usamos CASCADE por si acaso, aunque cuidado con FKs.
        logger.info(f"🧹 Truncando tabla {full_target}...")
        conn.execute(text(f"TRUNCATE TABLE {full_target} RESTART IDENTITY CASCADE"))

        # 2. INSERT (Directo, sin staging ni conflictos)
        logger.info(f"📥 Insertando {len(df)} filas en {full_target}...")
        df.to_sql(
            name=table_name,
            con=conn,
            schema=schema,
            if_exists='append',  # Append porque acabamos de truncar
            index=False,
            chunksize=batch_size,
            method='multi'  # Optimización para Postgres
        )

    logger.info(f"✅ Full Refresh completado para {full_target}.")