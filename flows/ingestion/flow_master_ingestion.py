from prefect import flow, task, get_run_logger
from prefect.states import Failed
from sqlalchemy import text
from datetime import datetime
import pandas as pd
from typing import List, Dict, Any, Optional

# Importamos módulos nucleares
from src.extraction.database import get_source_engine, get_dwh_engine
from src.extraction.extractors import extract_incremental, extract_full_load
from src.loading.loaders import upsert_data, get_target_columns, execute_window_refresh, overwrite_data
from flows.custom_logic.hr_tasks import execute_hr_scd2_logic, refresh_nomina_view
from flows.custom_logic.accounting_tasks import refresh_accounting_view


# --- TASKS ---

@task(name="Leer Configuración")
def get_tables_to_sync(update_mode: str, company_filter: str = "ALL") -> List[Dict[str, Any]]:
    """
    Lee la configuración parseando la columna modo_actualizacion
    que ahora soporta multiples modos separados por coma (ej: '2h, daily_full_refresh').
    """
    engine = get_dwh_engine()

    # Construcción dinámica del query
    base_query = """
        SELECT 
            id, nombre, order_field, esquema_destino, 
            ultima_fecha, tabla_maestra, field_ins_hr, 
            origen, window_refresh_enabled, window_refresh_days,
            modo_actualizacion
        FROM dwh_params.config_fuentes
        WHERE 1=1
    """

    params = {}

    # Aplicar filtro de empresa si no es ALL
    if company_filter != "ALL":
        base_query += " AND origen = :origin"
        params["origin"] = company_filter

    base_query += " ORDER BY id ASC"

    with engine.connect() as conn:
        result = conn.execute(text(base_query), params).mappings().all()

    tables = []
    for row in result:
        row_dict = dict(row)
        # Separar por comas y limpiar espacios en blanco (Tagging System)
        modos_tabla = [m.strip() for m in row_dict.get('modo_actualizacion', '').split(',')]

        # Si el modo solicitado por el despliegue está en la lista de modos, lo incluimos
        if update_mode in modos_tabla:
            tables.append(row_dict)

    return tables


@task(name="Procesar Tabla", retries=3, retry_delay_seconds=30)
def process_single_table(table_config: Dict[str, Any], force_full_refresh: bool = False):
    """
    Orquesta la carga de una sola tabla. Soporta forzar Full Refresh ignorando el watermark.
    """
    logger = get_run_logger()

    # Desempaquetar
    table_name = table_config['nombre']
    schema = table_config['esquema_destino']
    pk_str = table_config['order_field']
    date_col = table_config['field_ins_hr']
    last_run = table_config['ultima_fecha']
    master_table = table_config['tabla_maestra']
    origin = table_config['origen']
    win_enabled = table_config['window_refresh_enabled']
    win_days = table_config['window_refresh_days']

    pk_columns = [c.strip() for c in pk_str.split(",")] if pk_str else []

    # Motores
    engine_source = get_source_engine(origin)
    engine_dest = get_dwh_engine()

    # Schema Enforcement
    dest_cols = get_target_columns(engine_dest, schema, table_name)
    if not dest_cols:
        logger.error(f"❌ Tabla {schema}.{table_name} no existe en destino. Saltando.")
        return

    now = datetime.now()
    total_rows = 0
    is_incremental = False

    # --- ESTRATEGIA DE EXTRACCIÓN Y CARGA ---

    # CASO 1: FULL LOAD / FULL REFRESH (Sin columna de fecha o Forzado por parámetro)
    if not date_col or force_full_refresh:
        modo_log = "(FORZADO)" if force_full_refresh else "(Overwrite Natural)"
        logger.info(f"🚚 [{origin}] Full Load {modo_log}: {table_name}...")

        batch_gen = extract_full_load(
            engine=engine_source,
            table_name=table_name,
            batch_size=10000,  # Aumentamos un poco para full load
            columns_to_select=dest_cols,
            sorting_cols=pk_columns
        )

        # LÓGICA DE TRUNCATE + INSERT
        first_batch = True
        try:
            for df_batch in batch_gen:
                if first_batch:
                    # El primer lote TRUNCA la tabla y carga
                    overwrite_data(engine_dest, df_batch, schema, table_name)
                    first_batch = False
                else:
                    # Los siguientes lotes solo hacen APPEND (sin truncar)
                    df_batch.columns = [c.lower() for c in df_batch.columns]
                    with engine_dest.begin() as conn:
                        df_batch.to_sql(
                            name=table_name.lower(),
                            con=conn,
                            schema=schema,
                            if_exists='append',
                            index=False
                        )
                total_rows += len(df_batch)

            # Sincronizar watermark solo si la tabla tiene columna de fecha y fue un refresh forzado
            if force_full_refresh and date_col:
                query_max = text(f"SELECT MAX({date_col}) FROM {schema}.{table_name.lower()}")
                with engine_dest.connect() as conn:
                    max_date = conn.execute(query_max).scalar()
                if max_date:
                    update_state(engine_dest, table_config['id'], max_date)
                    logger.info(f"💧 Watermark de {table_name} sincronizado a: {max_date}")

        except Exception as e:
            logger.error(f"🔥 Error en Full Load de {table_name}: {e}")
            return Failed(message=str(e))

    # CASO 2: COLD START INCREMENTAL (Primera vez con fecha)
    elif last_run is None:
        logger.info(f"🧊 [{origin}] Cold Start: {table_name}...")
        start_of_time = datetime(1500, 1, 1)
        batch_gen = extract_incremental(
            engine=engine_source,
            table_name=table_name,
            date_col=date_col,
            last_date=start_of_time,
            upper_bound=now,
            batch_size=5000,
            columns_to_select=dest_cols,
            sorting_cols=pk_columns,
            join_table=master_table,
            join_on_col=pk_columns[0] if master_table else None
        )
        is_incremental = True

    # CASO 3: INCREMENTAL ESTÁNDAR
    else:
        logger.info(f"⚡ [{origin}] Incremental: {table_name} (Desde {last_run})...")
        batch_gen = extract_incremental(
            engine=engine_source,
            table_name=table_name,
            date_col=date_col,
            last_date=last_run,
            upper_bound=now,
            batch_size=5000,
            columns_to_select=dest_cols,
            sorting_cols=pk_columns,
            join_table=master_table,
            join_on_col=pk_columns[0] if master_table else None
        )
        is_incremental = True

    # --- CARGA PARA CASOS INCREMENTALES (Upsert) ---
    if is_incremental:
        try:
            for df_batch in batch_gen:
                upsert_data(
                    engine=engine_dest,
                    df=df_batch,
                    schema=schema,
                    table_name=table_name,
                    conflict_columns=pk_columns
                )
                total_rows += len(df_batch)
        except Exception as e:
            logger.error(f"🔥 Error procesando {table_name}: {e}")
            return Failed(message=str(e))

    logger.info(f"✅ {table_name}: {total_rows} filas procesadas.")

    # --- PROCESOS POST-CARGA ---

    # 1. Window Refresh (Solo Incremental)
    if win_enabled and is_incremental and last_run is not None:
        logger.info(f"🔄 [{origin}] Refresh {table_name} ({win_days}d)...")
        execute_window_refresh(
            source_engine=engine_source,
            target_engine=engine_dest,
            table_name=table_name,
            schema=schema,
            date_col=date_col,
            pk_columns=pk_columns,
            lookback_days=win_days,
            join_table=master_table,
            join_on_col=pk_columns[0] if master_table else None,
            upper_bound=now
        )

    # 2. Actualizar Watermark (Solo Incremental)
    if is_incremental:
        update_state(engine_dest, table_config['id'], now)

    # 3. HOOK DE NEGOCIO: RRHH SCD2
    if table_name.lower() == "hrempleado" and origin == "GALAN":
        execute_hr_scd2_logic()

    # 4. HOOK DE NEGOCIO: VISTA NOMINA
    if table_name.lower() == "hrnominahrcontratoausentismo" and origin == "GALAN":
        refresh_nomina_view()

    # 5. HOOK DE NEGOCIO: AUDITORÍA CONTABLE
    if table_name.lower() == "registrocontableregcon" and origin == "GALAN":
        from flows.custom_logic.accounting_tasks import refresh_accounting_buffer
        refresh_accounting_buffer()
        from flows.custom_logic.accounting_tasks import refresh_accounting_view
        refresh_accounting_view()

    # 6. HOOK DE NEGOCIO: COSTOS PONDERADOS MENSUALES Y PRODUCTO CROSSMAP
    if (table_name.lower() in ("compradetalle", "producto") and origin == "ALPER") or \
       (table_name.lower() == "facturadetalle" and origin == "GALAN"):
        from flows.custom_logic.cost_tasks import refresh_costo_ponderado_mvs
        refresh_costo_ponderado_mvs()


def update_state(engine, config_id, new_date):
    """Actualiza watermark"""
    sql = text("UPDATE dwh_params.config_fuentes SET ultima_fecha = :date WHERE id = :id")
    with engine.begin() as conn:
        conn.execute(sql, {"date": new_date, "id": config_id})


# --- EL FLOW PRINCIPAL (Ahora Parametrizado Totalmente) ---

@flow(name="Ingestión Unificada ETL")
def flow_master_ingestion(modo: str = "2h", empresa: str = "ALL", force_full_refresh_flow: bool = False):
    """
    Orquestador Maestro Parametrizable.
    El parámetro 'modo' ahora busca dentro de la lista de etiquetas separadas por coma en BD.
    """
    logger = get_run_logger()
    logger.info(
        f"🚀 Iniciando Ingestión | Tag Buscado: {modo} | Empresa: {empresa} | Forzar Full Refresh: {force_full_refresh_flow}")

    # 1. Obtener lista filtrada por el Tag enviado
    tables = get_tables_to_sync(modo, empresa)

    if not tables:
        logger.warning(f"⚠️ No se encontraron tablas con el tag '{modo}'.")
        return

    logger.info(f"📋 Tablas seleccionadas: {len(tables)} ({[t['nombre'] for t in tables]})")

    # 2. Iterar delegando el comportamiento al process_single_table
    for table_cfg in tables:
        process_single_table(table_cfg, force_full_refresh=force_full_refresh_flow)

    logger.info("🏁 Flow Finalizado.")


if __name__ == "__main__":
    flow_master_ingestion(modo="2h", empresa="ALPER")