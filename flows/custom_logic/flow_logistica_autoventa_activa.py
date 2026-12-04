from datetime import datetime
import pandas as pd
from prefect import flow, get_run_logger
from flows.custom_logic.alper_logistica_autoventa import upsert_logistica_autoventa


@flow(name="Alper: Logistica Autoventa Activa (Mensual MTD)")
def flow_logistica_autoventa_activa():
    """
    Flujo activo diario para la logística de autoventa con concentración de cierres por bloques.
    Calcula dinámicamente el mes en curso (MTD: desde el 1er día hasta el último día del mes actual)
    para actualizar diariamente los cargues, ventas, descargues y re-integros en dwh.fact_logistica_autoventa.
    """
    logger = get_run_logger()

    today = pd.Timestamp(datetime.now())
    start_date = today.replace(day=1).strftime('%Y-%m-%d')
    end_date = (today.replace(day=1) + pd.DateOffset(months=1) - pd.Timedelta(days=1)).strftime('%Y-%m-%d')

    logger.info(f"🚀 Iniciando Logística de Autoventa Activa MTD: {start_date} a {end_date}")
    upsert_logistica_autoventa(start_date=start_date, end_date=end_date)
    logger.info(f"✅ Logística de Autoventa Activa MTD completada exitosamente para el periodo {start_date} a {end_date}.")


if __name__ == "__main__":
    flow_logistica_autoventa_activa()
