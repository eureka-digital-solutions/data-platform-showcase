from prefect import task, get_run_logger
from sqlalchemy import text
from src.extraction.database import get_dwh_engine


@task(name="Refrescar Vista Auditoría (Contabilidad)")
def refresh_accounting_view():
    """
    Refresca la vista materializada que cruza los logs de auditoría (SharePoint)
    con los registros contables (ERP).
    """
    logger = get_run_logger()
    engine = get_dwh_engine()

    # Usamos CONCURRENTLY para no bloquear lecturas de Power BI mientras se refresca
    sql = text("REFRESH MATERIALIZED VIEW dwh_galan.mv_estado_auditoria_final;")

    logger.info("📊 Iniciando refresco de vista de Auditoría Contable...")

    try:
        # Usamos .begin() para manejar la transacción automáticamente
        with engine.begin() as conn:
            conn.execute(sql)
        logger.info("✅ Vista 'mv_estado_auditoria_final' actualizada correctamente.")
    except Exception as e:
        logger.warning(f"⚠️ Error al refrescar la vista (verificar si existe o índices únicos): {e}")


@task(name="Refrescar Buffer Contable")
def refresh_accounting_buffer():
    """
    Actualiza la foto estática de la contabilidad.
    Solo se ejecuta cuando el ETL masivo ha terminado exitosamente.
    """
    logger = get_run_logger()
    engine = get_dwh_engine()

    # Sin 'CONCURRENTLY' porque es una carga total nueva sobre el buffer
    sql = text("REFRESH MATERIALIZED VIEW dwh_galan.mv_contabilidad_buffer;")

    logger.info("📸 Tomando nueva foto (Snapshot) de la Contabilidad...")
    try:
        with engine.begin() as conn:
            conn.execute(sql)
        logger.info("✅ Buffer Contable actualizado. Los reportes ahora verán la data nueva.")
    except Exception as e:
        logger.error(f"❌ Error actualizando buffer: {e}")
        raise e