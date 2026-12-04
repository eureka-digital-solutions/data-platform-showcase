import pandas as pd
from sqlalchemy.engine import Engine
from sqlalchemy import text
from datetime import datetime
import logging
from typing import List, Optional

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def extract_incremental(
        engine: Engine,
        table_name: str,
        date_col: str,
        last_date: datetime,
        upper_bound: datetime,  # <--- NUEVO: Límite superior para consistencia
        batch_size: int = 5000,
        columns_to_select: List[str] = None,  # Qué columnas traer (SELECT ...)
        sorting_cols: List[str] = None,  # Cuáles son la PK para ordenar (ORDER BY ...)
        join_table: Optional[str] = None,  # Tabla Maestra (si aplica)
        join_on_col: Optional[str] = None  # Campo de unión (FK)
):
    """
    Extractor Incremental Avanzado.
    Maneja tablas simples Y tablas detalle con JOIN a maestra.
    """

    # 1. Definir Alias y Prefijos
    # Si hay join_table (es un Detalle), usamos alias 'd' (detalle) y 'm' (maestra)
    if join_table and join_on_col:
        alias_main = "d"
        alias_join = "m"

        # El FROM incluye el JOIN
        from_clause = f"{table_name} {alias_main} JOIN {join_table} {alias_join} ON {alias_main}.{join_on_col} = {alias_join}.{join_on_col}"

        # El SELECT suele ser solo las columnas del detalle (d.*)
        select_prefix = f"{alias_main}."

        # El WHERE (filtro de fecha) se aplica sobre la MAESTRA
        date_col_ref = f"{alias_join}.{date_col}"

        # El ORDER BY debe usar el alias del detalle para las columnas de orden
        if sorting_cols:
            order_clause = ", ".join([f"{alias_main}.{col}" for col in sorting_cols])
        else:
            # Fallback si no hay sorting cols (arriesgado, pero necesario)
            order_clause = f"{alias_main}.{join_on_col}"

    else:
        # Tabla Maestra / Simple
        from_clause = table_name
        select_prefix = ""  # Sin alias
        date_col_ref = date_col

        if sorting_cols:
            order_clause = ", ".join(sorting_cols)
        else:
            # Fallback: Ordenar por fecha si no hay PK definida
            order_clause = date_col

    # 2. Construir SELECT Columns
    if columns_to_select:
        # Ejemplo: d.Col1, d.Col2
        cols_sql = ", ".join([f"{select_prefix}{c}" for c in columns_to_select])
    else:
        # Ejemplo: d.* o *
        cols_sql = f"{select_prefix}*"

    # 3. Query Template (Parametrizada y Segura)
    query_template = f"""
        SELECT {cols_sql}
        FROM {from_clause}
        WHERE {date_col_ref} > :last_date 
          AND {date_col_ref} <= :upper_bound
        ORDER BY {order_clause}
        OFFSET :offset ROWS FETCH NEXT :limit ROWS ONLY
    """

    offset = 0
    total_extracted = 0

    print(f"📡 Extrayendo '{table_name}' (JOIN: {join_table or 'No'}). Rango: {last_date} -> {upper_bound}")
    # print(f"DEBUG SQL: {query_template}") # Descomentar para debug

    while True:
        params = {
            "last_date": last_date,
            "upper_bound": upper_bound,
            "offset": offset,
            "limit": batch_size
        }

        try:
            df_batch = pd.read_sql(text(query_template), con=engine, params=params)

            rows_count = len(df_batch)
            if rows_count == 0:
                break

            yield df_batch

            offset += rows_count
            total_extracted += rows_count
            print(f"   📦 {table_name}: Lote de {rows_count} filas (Total: {total_extracted})")

        except Exception as e:
            logger.error(f"❌ Error en query: {e}")
            raise e

    print(f"✅ Fin extracción '{table_name}'. Total: {total_extracted}.")


def extract_full_load(
        engine: Engine,
        table_name: str,
        batch_size: int = 5000,
        columns_to_select: List[str] = None,
        sorting_cols: List[str] = None
):
    """
    Extractor de Carga Total (Full Load).
    Útil para tablas maestras (Clientes, Vendedores) que no tienen campo de fecha confiable
    o cuando se requiere una resincronización completa.

    Usa paginación (OFFSET/FETCH) para no saturar la RAM, pero sin cláusula WHERE de fecha.
    """

    # 1. Definir columnas
    if columns_to_select:
        cols_sql = ", ".join([f"[{c}]" for c in columns_to_select])
    else:
        cols_sql = "*"

    # 2. Definir Ordenamiento (Obligatorio para paginación determinista)
    if sorting_cols:
        order_clause = ", ".join([f"[{c}]" for c in sorting_cols])
    else:
        # Fallback: intentar ordenar por la primera columna si no se especifica
        # (Riesgoso, pero mejor que fallar)
        order_clause = "1"

        # 3. Query Template (Sin WHERE de fechas)
    query_template = f"""
        SELECT {cols_sql}
        FROM {table_name}
        ORDER BY {order_clause}
        OFFSET :offset ROWS FETCH NEXT :limit ROWS ONLY
    """

    offset = 0
    total_extracted = 0

    print(f"📡 Iniciando Full Load de '{table_name}'...")

    while True:
        params = {
            "offset": offset,
            "limit": batch_size
        }

        try:
            df_batch = pd.read_sql(text(query_template), con=engine, params=params)

            rows_count = len(df_batch)
            if rows_count == 0:
                break

            yield df_batch

            offset += rows_count
            total_extracted += rows_count
            print(f"   📦 {table_name}: Lote de {rows_count} filas (Total: {total_extracted})")

        except Exception as e:
            logger.error(f"❌ Error en Full Load de {table_name}: {e}")
            raise e

    print(f"✅ Fin Full Load '{table_name}'. Total: {total_extracted}.")