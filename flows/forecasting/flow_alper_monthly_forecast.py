import pandas as pd
import numpy as np
from datetime import datetime
from dateutil.relativedelta import relativedelta
from sqlalchemy import text
from statsmodels.tsa.statespace.sarimax import SARIMAX
from prefect import flow, task, get_run_logger

# Importación de módulos del repositorio existente
from src.extraction.database import get_dwh_engine

# --- CONFIGURACIÓN CONSTANTE ---
TARGET_SCHEMA = "dwh"
TARGET_TABLE = "route_monthly_forecast"
WAPE_TABLE = "route_monthly_forecast_wape"

# Parámetros del modelo
MIN_OBS = 36
START_INSAMPLE = pd.Timestamp("2024-01-01")
ALPHA_CI = 0.05
CI_LEVEL = int((1 - ALPHA_CI) * 100)  # 95
EXCLUDE_ROUTES = ["Empleados", "Prueba", "Henao", "Domicilios", "Ventas De Oficina"]


# --- UTILIDADES (Funciones puras) ---
def with_monthly_freq(series: pd.Series, run_date: datetime) -> pd.Series:
    """Ajusta la frecuencia mensual y excluye el mes en curso si está incompleto."""
    s = series.asfreq("MS")
    current_month = pd.Timestamp(run_date).normalize().replace(day=1)
    if len(s) > 0 and s.index[-1] == current_month:
        s = s.iloc[:-1]
    if len(s) > 0:
        s.index = pd.date_range(s.index[0], periods=len(s), freq="MS")
    return s


def safe_float(value):
    return None if pd.isna(value) else float(value)


def round2(x):
    return None if x is None or pd.isna(x) else round(float(x), 2)


# --- TASKS ---

@task(name="Extraer Datos Históricos")
def fetch_sales_data():
    """Lee las vistas de ventas y metas del DWH."""
    logger = get_run_logger()
    engine = get_dwh_engine()  # Usamos el pool de conexiones del repo

    query_sales = """
        SELECT anio, mes, ruta, total_neto
        FROM dwh.vw_monthly_sales_and_credits
    """
    query_meta = """
        SELECT anio, mes, ruta, total_meta
        FROM dwh.vw_monthly_route_meta
    """

    logger.info("📡 Leyendo vistas históricas de ventas y metas...")
    with engine.connect() as conn:
        raw_sales = pd.read_sql(query_sales, conn)
        raw_meta = pd.read_sql(query_meta, conn)

    return raw_sales, raw_meta


@task(name="Generar Forecast SARIMAX")
def generate_forecast(raw_sales: pd.DataFrame, raw_meta: pd.DataFrame):
    """
    Núcleo del proceso:
    1. Prepara el DataFrame (Merge).
    2. Itera por ruta.
    3. Entrena SARIMA o Promedio Móvil.
    4. Calcula WAPE y proyecciones futuras.
    """
    logger = get_run_logger()
    run_date = datetime.now().replace(microsecond=0)

    # --- 1. Preprocesamiento ---
    for df in (raw_sales, raw_meta):
        df["fecha"] = pd.to_datetime(
            df["anio"].astype(str) + "-" + df["mes"].astype(str).str.zfill(2) + "-01"
        )

    df_full = (
        pd.merge(
            raw_sales[["fecha", "ruta", "total_neto"]],
            raw_meta[["fecha", "ruta", "total_meta"]],
            on=["fecha", "ruta"],
            how="outer",
        )
        .set_index(["fecha", "ruta"])
        .sort_index()
    )

    df_full = df_full[~df_full.index.get_level_values("ruta").isin(EXCLUDE_ROUTES)]

    # Fechas de corte
    run_month_start = pd.Timestamp(run_date).normalize().replace(day=1)
    hist_end = run_month_start - pd.DateOffset(months=1)
    fore_end = run_month_start.replace(month=12, day=1)

    in_idx = pd.date_range(START_INSAMPLE, hist_end, freq="MS")
    fut_idx = pd.date_range(hist_end + pd.DateOffset(months=1), fore_end, freq="MS")

    if len(fut_idx) == 0:
        logger.warning("⚠️ No hay meses futuros en el año en curso para proyectar.")

    records = []
    wape_records = []
    routes = df_full.index.get_level_values("ruta").unique()

    logger.info(f"🧠 Iniciando modelado para {len(routes)} rutas...")

    # --- 2. Iteración por Ruta ---
    for ruta in routes:
        s_ruta = df_full.xs(ruta, level="ruta")
        ventas = with_monthly_freq(s_ruta["total_neto"], run_date)

        # Datos de entrenamiento (sin NaN)
        ventas_trunc = ventas.loc[:hist_end].dropna()
        if len(ventas_trunc) > 0:
            ventas_trunc.index = pd.date_range(ventas_trunc.index[0], periods=len(ventas_trunc), freq="MS")

        # Variables para resultados
        mode = ""
        ci_future_lower, ci_future_upper = None, None
        insample_pred = None
        fc_series = pd.Series(dtype=float)

        # --- SELECCIÓN DE MODELO ---
        if len(ventas_trunc) >= MIN_OBS:
            # ---> SARIMA
            try:
                model = SARIMAX(
                    ventas_trunc,
                    order=(1, 1, 0),
                    seasonal_order=(1, 1, 0, 12),
                    enforce_stationarity=False,
                    enforce_invertibility=False,
                ).fit(disp=False)
                mode = "sarima"

                # In-Sample
                pred_ins = model.get_prediction(start=START_INSAMPLE, end=hist_end).predicted_mean
                pred_ins.index = in_idx
                insample_pred = pred_ins

                # Futuro
                if len(fut_idx) > 0:
                    forecast_res = model.get_forecast(steps=len(fut_idx))
                    forecast = forecast_res.predicted_mean
                    forecast.index = fut_idx

                    ci_df = forecast_res.conf_int(alpha=ALPHA_CI)
                    ci_df.index = fut_idx
                    ci_future_lower = ci_df.iloc[:, 0]
                    ci_future_upper = ci_df.iloc[:, 1]
                    fc_series = forecast
            except Exception as e:
                logger.error(f"Error SARIMA en ruta {ruta}: {e}")
                mode = "error"

        else:
            # ---> PROMEDIO MÓVIL
            mode = "pmovil"

            # In-Sample Logic
            pred_vals = []
            for d in in_idx:
                train_vals = ventas.loc[: d - pd.DateOffset(months=1)].dropna().values
                if len(train_vals) >= 3:
                    V1, V2, V3 = train_vals[-3:]
                    avg3 = (V1 + V2 + V3) / 3
                    growth = (V1 - V2) / V2 if V2 else 0
                    pred = avg3 * (1 + growth)
                elif len(train_vals) >= 1:
                    pred = train_vals[-1]
                else:
                    pred = 0
                pred_vals.append(pred)
            insample_pred = pd.Series(pred_vals, index=in_idx)

            # Futuro Logic
            fut_vals = []
            hist_for_future = ventas.loc[:hist_end].dropna().tolist()
            for _ in fut_idx:
                if len(hist_for_future) >= 3:
                    V1, V2, V3 = hist_for_future[-3:]
                    avg3 = (V1 + V2 + V3) / 3
                    growth = (V1 - V2) / V2 if V2 else 0
                    pred = avg3 * (1 + growth)
                elif hist_for_future:
                    pred = hist_for_future[-1]
                else:
                    pred = 0
                fut_vals.append(pred)
                hist_for_future.append(pred)

            if fut_vals:
                fc_series = pd.Series(fut_vals, index=fut_idx)
                fc_series.index.freq = "MS"

        # --- CÁLCULO WAPE ---
        y_true = ventas.reindex(in_idx)
        if insample_pred is not None:
            df_eval = pd.DataFrame({"y": y_true, "yhat": insample_pred.reindex(in_idx)}).dropna()

            abs_err_sum = float((df_eval["y"] - df_eval["yhat"]).abs().sum()) if len(df_eval) else None
            abs_real_sum = float(df_eval["y"].abs().sum()) if len(df_eval) else None
            wape = (abs_err_sum / abs_real_sum) if (abs_real_sum and abs_real_sum != 0) else None
            n_obs = int(len(df_eval))

            wape_records.append({
                "run_date": run_date,
                "route_code": ruta,
                "model": mode,
                "n_obs": n_obs,
                "wape": wape,
            })

        # --- RECORDS FUTUROS ---
        for fecha in fut_idx:
            if fecha not in fc_series.index: continue

            ci_l, ci_u, ci_lvl = None, None, None
            if mode == "sarima":
                ci_l = round2(ci_future_lower.loc[fecha]) if ci_future_lower is not None else None
                ci_u = round2(ci_future_upper.loc[fecha]) if ci_future_upper is not None else None
                ci_lvl = CI_LEVEL

            records.append({
                "run_date": run_date,
                "route_code": ruta,
                "forecast_date": fecha,
                "model": mode,
                "forecast_value": round2(fc_series[fecha]),
                "real_value": None,
                "meta_value": None,
                "ci_lower": ci_l,
                "ci_upper": ci_u,
                "ci_level": ci_lvl,
            })

    return records, wape_records, hist_end


@task(name="Persistir Resultados")
def save_forecast_results(records: list, wape_records: list, hist_end: datetime):
    """Maneja la lógica de Delete/Truncate y Insert."""
    logger = get_run_logger()
    engine = get_dwh_engine()

    first_future = (hist_end + pd.DateOffset(months=1)).to_pydatetime().date()

    with engine.begin() as conn:  # Transacción
        # 1. Limpieza de Futuros
        logger.info(f"🧹 Eliminando pronósticos futuros antiguos desde {first_future}...")
        conn.execute(
            text(f'DELETE FROM "{TARGET_SCHEMA}"."{TARGET_TABLE}" WHERE forecast_date >= :date'),
            {"date": first_future}
        )

        # 2. Insertar nuevos Forecasts
        df_out = pd.DataFrame.from_records(records)
        if not df_out.empty:
            df_out.to_sql(
                name=TARGET_TABLE,
                schema=TARGET_SCHEMA,
                con=conn,
                if_exists="append",
                index=False,
            )
            logger.info(f"✅ Forecast insertado: {len(df_out)} filas.")

        # 3. Truncar e Insertar WAPE
        logger.info(f"🧹 Truncando tabla de WAPE: {WAPE_TABLE}")
        conn.execute(text(f'TRUNCATE TABLE "{TARGET_SCHEMA}"."{WAPE_TABLE}"'))

        df_wape = pd.DataFrame.from_records(wape_records)
        if not df_wape.empty:
            df_wape = df_wape[df_wape["wape"].notna()]
            df_wape = df_wape[["run_date", "route_code", "model", "n_obs", "wape"]]

            df_wape.to_sql(
                name=WAPE_TABLE,
                schema=TARGET_SCHEMA,
                con=conn,
                if_exists="append",
                index=False,
            )
            logger.info(f"✅ WAPE insertado: {len(df_wape)} filas.")


@flow(name="ALPER: Forecast Mensual (SARIMAX)")
def flow_alper_monthly_forecast():
    """
    Orquesta la predicción de ventas mensuales por ruta para ALPER.
    """
    # 1. Obtener Datos
    raw_sales, raw_meta = fetch_sales_data()

    if raw_sales.empty:
        get_run_logger().error("❌ No se obtuvieron datos de ventas. Abortando.")
        return

    # 2. Procesar y Predecir
    records, wape_records, hist_end = generate_forecast(raw_sales, raw_meta)

    # 3. Guardar
    save_forecast_results(records, wape_records, hist_end)


if __name__ == "__main__":
    flow_alper_monthly_forecast()