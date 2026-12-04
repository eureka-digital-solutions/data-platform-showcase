from datetime import datetime
import pandas as pd
from prefect import flow, get_run_logger
from flows.custom_logic.alper_evaluacion_visitas import upsert_evaluacion_visitas


@flow(name="Alper: Evaluacion Visitas Activa (Mensual MTD)")
def flow_evaluacion_visitas_activa():
    """
    Flujo activo diario para la evaluación de visitas efectivas y cálculo de cuotas fraccionales.
    Calcula dinámicamente el mes en curso (MTD: desde el 1er día hasta el último día del mes actual)
    para actualizar diariamente el universo programado vs visitas reales en dwh.fact_evaluacion_visitas.
    """
    logger = get_run_logger()

    today = pd.Timestamp(datetime.now())
    start_date = today.replace(day=1).strftime('%Y-%m-%d')
    end_date = (today.replace(day=1) + pd.DateOffset(months=1) - pd.Timedelta(days=1)).strftime('%Y-%m-%d')

    logger.info(f"🚀 Iniciando Evaluación de Visitas Activa MTD: {start_date} a {end_date}")
    upsert_evaluacion_visitas(start_date=start_date, end_date=end_date)
    logger.info(f"✅ Evaluación de Visitas Activa MTD completada exitosamente para el periodo {start_date} a {end_date}.")


if __name__ == "__main__":
    flow_evaluacion_visitas_activa()
