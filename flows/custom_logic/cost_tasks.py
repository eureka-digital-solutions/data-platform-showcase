from prefect import flow, task, get_run_logger
from sqlalchemy import text
from src.extraction.database import get_dwh_engine


@task(name="Refrescar Vistas de Costos y Rentabilidad (DWH)")
def refresh_costo_ponderado_mvs():
    """
    Refresca las vistas materializadas nucleares de costos y mapeo en dwh:
    1. dwh.mat_productocrossmap (Mapeo de productos Alper -> Galan)
    2. dwh.mat_costo_ponderado_mensual (Costo promedio ponderado mensual Alper/Galan)
    
    Esencial para que dwh.vw_facturadetalle_rentabilidad calcule el margen con los costos vigentes.
    """
    logger = get_run_logger()
    engine = get_dwh_engine()

    logger.info("🔄 Iniciando refresco de Vistas Materializadas de Costos en dwh...")

    sql = text("""
        REFRESH MATERIALIZED VIEW dwh.mat_productocrossmap;
        REFRESH MATERIALIZED VIEW dwh.mat_costo_ponderado_mensual;
    """)

    try:
        with engine.begin() as conn:
            conn.execute(sql)
        logger.info("✅ Vistas dwh.mat_productocrossmap y dwh.mat_costo_ponderado_mensual actualizadas exitosamente.")
    except Exception as e:
        logger.error(f"❌ Error al refrescar las vistas de costos: {e}")
        raise e


@flow(name="Refrescar Costos Ponderados DWH")
def flow_refresh_costos_ponderados():
    """Flow ejecutable de forma independiente o programada."""
    refresh_costo_ponderado_mvs()


if __name__ == "__main__":
    flow_refresh_costos_ponderados()
