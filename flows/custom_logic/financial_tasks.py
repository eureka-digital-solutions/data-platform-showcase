from prefect import task, get_run_logger
from sqlalchemy import text
from src.extraction.database import get_dwh_engine

@task(name="Refrescar Vistas Financieras (NRT)")
def refresh_financial_mvs():
    """
    Refresca las vistas materializadas de liquidaciones en el orden correcto
    para garantizar la integridad de las dependencias.
    """
    logger = get_run_logger()
    engine = get_dwh_engine()

    logger.info("🔄 Iniciando refresco de Vistas Materializadas Financieras...")

    # El orden es VITAL: Primero las fuentes, de último la dimensión que las consolida.
    sql = text("""
        REFRESH MATERIALIZED VIEW dwh_galan.mv_pbi_utilidad_asignada;
        REFRESH MATERIALIZED VIEW dwh_galan.mv_pbi_cobros_asignados;
        REFRESH MATERIALIZED VIEW dwh_galan.mv_pbi_dim_liquidaciones;
    """)

    try:
        with engine.begin() as conn:
            conn.execute(sql)
        logger.info("✅ Vistas Financieras actualizadas exitosamente para Power BI.")
    except Exception as e:
        logger.error(f"❌ Error al refrescar las vistas materializadas: {e}")
        raise e