from prefect import flow, task, get_run_logger
from sqlalchemy import text
from typing import List, Dict, Any, Optional
from flows.ingestion.flow_master_ingestion import process_single_table, update_state
from src.extraction.database import get_dwh_engine
from datetime import datetime


@task(name="Identificar Tablas para Sincronización")
def get_tables_to_initialize(table_name: Optional[str] = None, company: Optional[str] = None):
    """
    Busca tablas que:
    1. Sean nuevas (ultima_fecha IS NULL).
    2. O sean tablas de Full Refresh que se quieran disparar manualmente.
    """
    logger = get_run_logger()
    engine = get_dwh_engine()

    query = """
        SELECT 
            id, nombre, order_field, esquema_destino, 
            ultima_fecha, tabla_maestra, field_ins_hr, 
            origen, window_refresh_enabled, window_refresh_days,
            modo_actualizacion
        FROM dwh_params.config_fuentes
        WHERE 1=1
    """
    params = {}

    if table_name:
        query += " AND nombre = :table"
        params["table"] = table_name
    else:
        # Si no se especifica tabla, solo buscamos las que NUNCA han corrido
        query += " AND ultima_fecha IS NULL"
        logger.info("🔍 Buscando tablas que nunca han sido sincronizadas...")

    if company:
        query += " AND origen = :company"
        params["company"] = company.upper()

    with engine.connect() as conn:
        result = conn.execute(text(query), params).mappings().all()

    return [dict(row) for row in result]


@flow(name="ETL: Inicialización y Sincronización Manual")
def flow_on_demand_sync(table_name: Optional[str] = None, company: Optional[str] = None):
    logger = get_run_logger()
    engine_dest = get_dwh_engine()
    targets = get_tables_to_initialize(table_name, company)

    if not targets:
        logger.warning("✅ No hay tablas pendientes de inicialización.")
        return

    for config in targets:
        # Lógica: Si no hay campo de fecha, es obligatoriamente Full Refresh
        is_full_refresh_type = config['field_ins_hr'] is None or config['field_ins_hr'] == ""

        logger.info(
            f"🚀 Procesando {'[FULL REFRESH]' if is_full_refresh_type else '[INCREMENTAL]'} : {config['nombre']}")

        # Ejecutamos la lógica central
        process_single_table(
            table_config=config,
            force_full_refresh=is_full_refresh_type  # Forzamos si es tipo full refresh
        )

        # IMPORTANTE: Para las tablas Full Refresh, debemos actualizar la ultima_fecha
        # para que el 'Initializer' no las vuelva a tomar como "nuevas" en la siguiente corrida.
        if is_full_refresh_type:
            update_state(engine_dest, config['id'], datetime.now())
            logger.info(f"📍 Watermark de control actualizado para {config['nombre']}")