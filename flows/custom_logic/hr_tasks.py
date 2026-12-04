# flows/custom_logic/hr_tasks.py
from prefect import task, get_run_logger
from sqlalchemy import text
from src.extraction.database import get_dwh_engine

# Este SQL asume que la tabla "staging" (arcoerp_galanerp.hrempleado)
# ya fue cargada por el proceso genérico previo.
UPSERT_HREMPLEADO_SQL = """
INSERT INTO dwh_galan.hrempleado (
    hrcontratoid, hrempleadoterceroid, hrempleadosexo, hrempleadonacimiento,
    hrempleadoestadocivil, hrempleadoniveleducacion, hrempleadocontratoclase,
    hrempleadocontratofecha, hrempleadocontratofin, hrempleadoperiodoprueba,
    hrempleadofechaterm, hrempleadoperiodopago, hrempleadocargoini,
    hrempleadohorassem, hrempleadoestado, hrempleadonocontrato,
    hrempleadocentrotrabajo, hrempleadosalarioactual, hrempleadocargoactual,
    hrempleadoccid, hrempleadociudadcenombre, hrempleadoccfecha
)
SELECT
    s.hrcontratoid::bigint, s.hrempleadoterceroid::int, s.hrempleadosexo::char(1),
    s.hrempleadonacimiento::timestamp, s.hrempleadoestadocivil::char(1),
    s.hrempleadoniveleducacion::char(1), s.hrempleadocontratoclase::char(1),
    s.hrempleadocontratofecha::timestamp, s.hrempleadocontratofin::timestamp,
    s.hrempleadoperiodoprueba::smallint, s.hrempleadofechaterm::timestamp,
    s.hrempleadoperiodopago::char(1), s.hrempleadocargoini::int,
    s.hrempleadohorassem::smallint, s.hrempleadoestado::char(1),
    s.hrempleadonocontrato::numeric(18,0), s.hrempleadocentrotrabajo::smallint,
    s.hrempleadosalarioactual::numeric(19,4), s.hrempleadocargoactual::int,
    s.hrempleadoccid::int, s.hrempleadociudadcenombre::varchar(30),
    s.hrempleadoccfecha::date
FROM arcoerp_galanerp.hrempleado s
ON CONFLICT (hrcontratoid)
DO UPDATE SET
    hrempleadoterceroid          = EXCLUDED.hrempleadoterceroid,
    hrempleadosexo               = EXCLUDED.hrempleadosexo,
    hrempleadonacimiento         = EXCLUDED.hrempleadonacimiento,
    hrempleadoestadocivil        = EXCLUDED.hrempleadoestadocivil,
    hrempleadoniveleducacion     = EXCLUDED.hrempleadoniveleducacion,
    hrempleadocontratoclase      = EXCLUDED.hrempleadocontratoclase,
    hrempleadocontratofecha      = EXCLUDED.hrempleadocontratofecha,
    hrempleadocontratofin        = EXCLUDED.hrempleadocontratofin,
    hrempleadoperiodoprueba      = EXCLUDED.hrempleadoperiodoprueba,
    hrempleadofechaterm          = EXCLUDED.hrempleadofechaterm,
    hrempleadoperiodopago        = EXCLUDED.hrempleadoperiodopago,
    hrempleadocargoini           = EXCLUDED.hrempleadocargoini,
    hrempleadohorassem           = EXCLUDED.hrempleadohorassem,
    hrempleadoestado             = EXCLUDED.hrempleadoestado,
    hrempleadonocontrato         = EXCLUDED.hrempleadonocontrato,
    hrempleadocentrotrabajo      = EXCLUDED.hrempleadocentrotrabajo,
    hrempleadosalarioactual      = EXCLUDED.hrempleadosalarioactual,
    hrempleadocargoactual        = EXCLUDED.hrempleadocargoactual,
    hrempleadoccid               = EXCLUDED.hrempleadoccid,
    hrempleadociudadcenombre     = EXCLUDED.hrempleadociudadcenombre,
    hrempleadoccfecha            = EXCLUDED.hrempleadoccfecha;
"""


@task(name="Post-Proceso HR (SCD2)")
def execute_hr_scd2_logic():
    """
    Ejecuta el UPSERT complejo desde la tabla espejo hacia el DWH final,
    y luego corre el procedimiento almacenado para historización (SCD2).
    """
    logger = get_run_logger()
    engine = get_dwh_engine()

    logger.info("👔 Iniciando lógica de negocio HR (Upsert + SCD2)...")

    with engine.begin() as conn:
        # 1. Upsert complejo
        conn.execute(text(UPSERT_HREMPLEADO_SQL))
        logger.info("   ✅ Upsert HREmpleado completado.")

        # 2. SCD2 Stored Procedure
        # Asumimos que la función recibe NOW() por defecto o se lo pasamos
        result = conn.execute(
            text("SELECT * FROM dwh_galan.scd2_refresh_hrempleado_cargo(NOW()::timestamp)")
        ).fetchone()

        logger.info(f"   ✅ SCD2 Finalizado. Cerrados: {result[0]}, Insertados: {result[1]}")


@task(name="Refrescar Vista Nómina (Horas Reales)")
def refresh_nomina_view():
    """
    Refresca la vista materializada de nómina tras la carga de las tablas base
    (HRNomina, Conceptos, Ausentismos).
    """
    logger = get_run_logger()
    engine = get_dwh_engine()

    logger.info("🔄 Refrescando vista materializada: dwh_galan.vw_fact_nomina_resumen_con_horas_reales ...")

    try:
        with engine.begin() as conn:
            # CONCURRENTLY permite lecturas mientras se actualiza (requiere índice único)
            # Si da error, quitar la palabra CONCURRENTLY
            conn.execute(text("REFRESH MATERIALIZED VIEW dwh_galan.vw_fact_nomina_resumen_con_horas_reales;"))

        logger.info("✅ Vista materializada actualizada correctamente.")
    except Exception as e:
        logger.error(f"❌ Error refrescando vista: {e}")
        raise e