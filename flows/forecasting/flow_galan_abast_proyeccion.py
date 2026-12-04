"""Flow diario Prefect para calcular y recargar dwh_galan.fact_abast_proyeccion."""

from __future__ import annotations

import os
import time
from datetime import timedelta

import numpy as np
import pandas as pd
from dotenv import find_dotenv, load_dotenv
from prefect import flow, get_run_logger, task
from psycopg2.extras import execute_values
from sqlalchemy import create_engine

from src.extraction.database import get_dwh_engine

load_dotenv(find_dotenv())

START_CORTE = pd.Timestamp("2024-01-01")
TR_CENTERS = [3.5, 10.0, 17.0, 24.5]
TR_ORDER = ["1-6", "7-13", "14-20", "21+"]


def get_prod_dwh_engine():
    """Obtiene el engine del DWH de Producción respetando DWH_HOST en nodos remotos."""
    engine = get_dwh_engine()
    env_host = os.getenv("DWH_HOST")
    if (
        engine.url.host in ("localhost", "127.0.0.1")
        and env_host
        and env_host not in ("localhost", "127.0.0.1")
    ):
        user = os.getenv("DWH_USER", "postgres")
        pwd = os.getenv("DWH_PASSWORD", os.getenv("PG_PASSWORD", ""))
        port = os.getenv("DWH_PORT", "5432")
        db = os.getenv("DWH_DB", "dwh_galanalper")
        return create_engine(
            f"postgresql+psycopg2://{user}:{pwd}@{env_host}:{port}/{db}",
            pool_size=5,
            max_overflow=10,
            pool_pre_ping=True,
        )
    return engine


def _get_tramo(days_rem: int) -> str:
    if days_rem >= 21:
        return "21+"
    if days_rem >= 14:
        return "14-20"
    if days_rem >= 7:
        return "7-13"
    return "1-6"


def _build_factor_trainer(df_all: pd.DataFrame):
    cache = {}

    def train_factors(before_date: pd.Timestamp):
        key = before_date.strftime("%Y-%m-%d")
        if key in cache:
            return cache[key]
        sub = df_all[df_all["dt"] < before_date].copy()
        sub["c_m_mean"] = sub.groupby("ym")["compra_neta_l"].transform("mean")
        sub["v_m_mean"] = sub.groupby("ym")["venta_pilar_l"].transform("mean")
        sub = sub[(sub["c_m_mean"] > 0) & (sub["v_m_mean"] > 0)].copy()
        sub["c_ratio"] = sub["compra_neta_l"] / sub["c_m_mean"]
        sub["v_ratio"] = sub["venta_pilar_l"] / sub["v_m_mean"]

        dow_c = sub.groupby("dow")["c_ratio"].mean()
        dow_c = dow_c / dow_c.mean()

        dow_v = sub.groupby("dow")["v_ratio"].mean()
        dow_v = dow_v / dow_v.mean()

        sub["v_res_dom"] = sub["v_ratio"] / sub["dow"].map(dow_v)
        dom_v = sub.groupby("dom")["v_res_dom"].mean()
        dom_v = dom_v / dom_v.mean()

        res = (dow_c.to_dict(), dow_v.to_dict(), dom_v.to_dict())
        cache[key] = res
        return res

    return train_factors


def _calibrate_bands_2024_2025(df_all: pd.DataFrame, rec_by_dt: dict, train_factors):
    months = sorted(
        df_all[(df_all["ym"] >= "2024-01") & (df_all["ym"] <= "2025-12")]["ym"].unique()
    )
    recs = []
    for ym in months:
        m_df = df_all[df_all["ym"] == ym].sort_values("dom")
        month_end = m_df["dt"].max()
        a28_real_t1 = float(rec_by_dt[month_end][4])
        dim = int(m_df["dom"].max())
        month_start = month_end.replace(day=1)
        dow_c, dow_v, dom_v = train_factors(month_start)
        w_start = month_end - timedelta(days=27)

        for day_cut in range(1, dim):
            dt_cut = m_df[m_df["dom"] == day_cut]["dt"].iloc[0]
            days_remaining = (month_end - dt_cut).days
            _, _, c28, v28, _ = rec_by_dt[dt_cut]
            b_val = (v28 / c28) * 100.0
            c_sum = 0.0
            v_sum = 0.0
            n_real = 0
            for k in range(28):
                d = w_start + timedelta(days=k)
                if d <= dt_cut:
                    c_d, v_d, _, _, _ = rec_by_dt[d]
                    c_sum += c_d
                    v_sum += v_d
                    n_real += 1
                else:
                    c_sum += c28 * dow_c[d.dayofweek]
                    v_sum += v28 * dom_v[d.day] * dow_v[d.dayofweek]
            a_val = (v_sum / c_sum) * 100.0
            w_val = n_real / 28.0
            p_val = w_val * a_val + (1.0 - w_val) * b_val
            recs.append((_get_tramo(days_remaining), a28_real_t1 - p_val))

    df_err = pd.DataFrame(recs, columns=["tramo", "err"])
    bandas = {}
    for tramo in TR_ORDER:
        sub_e = df_err[df_err["tramo"] == tramo]["err"]
        bandas[tramo] = {
            "p10": float(np.percentile(sub_e, 10)),
            "p90": float(np.percentile(sub_e, 90)),
            "n": int(len(sub_e)),
        }
    return bandas


@task(name="Extraer Serie Pilar Diaria")
def extract_serie_pilar_diaria() -> pd.DataFrame:
    logger = get_run_logger()
    engine = get_prod_dwh_engine()
    logger.info(f"Extrayendo dwh_galan.vw_abast_serie_pilar_diaria desde {engine.url.host}...")
    query = """
        SELECT
            ds,
            compra_neta_l,
            venta_pilar_l,
            compra_neta_sma28,
            venta_pilar_sma28,
            absorcion_pilar_sma28
        FROM dwh_galan.vw_abast_serie_pilar_diaria
        ORDER BY ds;
    """
    with engine.connect() as conn:
        df = pd.read_sql(query, conn)
    logger.info(f"Extraidas {len(df)} filas (MAX ds={df['ds'].max()}).")
    return df


@task(name="Calcular Proyeccion Causal A28 (h=1..28)")
def compute_proyeccion_causal(df: pd.DataFrame) -> list[tuple]:
    logger = get_run_logger()
    df = df.copy()
    df["dt"] = pd.to_datetime(df["ds"])
    df = df.sort_values("dt").reset_index(drop=True)
    df["dow"] = df["dt"].dt.dayofweek
    df["dom"] = df["dt"].dt.day
    df["ym"] = df["dt"].dt.strftime("%Y-%m")

    rec_by_dt = {
        row.dt: (
            float(row.compra_neta_l),
            float(row.venta_pilar_l),
            float(row.compra_neta_sma28) if pd.notna(row.compra_neta_sma28) else np.nan,
            float(row.venta_pilar_sma28) if pd.notna(row.venta_pilar_sma28) else np.nan,
            float(row.absorcion_pilar_sma28) if pd.notna(row.absorcion_pilar_sma28) else np.nan,
        )
        for row in df.itertuples()
    }

    train_factors = _build_factor_trainer(df)
    bandas = _calibrate_bands_2024_2025(df, rec_by_dt, train_factors)
    tr_p10s = [bandas[t]["p10"] for t in TR_ORDER]
    tr_p90s = [bandas[t]["p90"] for t in TR_ORDER]
    p10_by_h = {h: float(np.interp(h, TR_CENTERS, tr_p10s)) for h in range(1, 29)}
    p90_by_h = {h: float(np.interp(h, TR_CENTERS, tr_p90s)) for h in range(1, 29)}

    cortes = df[df["dt"] >= START_CORTE]["dt"].tolist()
    rows_out = []
    for corte_dt in cortes:
        month_start = corte_dt.replace(day=1)
        dow_c, dow_v, dom_v = train_factors(month_start)
        _, _, c28, v28, b_corte = rec_by_dt[corte_dt]

        real_28_dates = [corte_dt - timedelta(days=27 - k) for k in range(28)]
        par0 = [rec_by_dt[d][0] for d in real_28_dates if d.toordinal() % 2 == 0]
        par1 = [rec_by_dt[d][0] for d in real_28_dates if d.toordinal() % 2 == 1]
        c_par_mean = {0: float(np.mean(par0)), 1: float(np.mean(par1))}

        fut_esp = {}
        for h in range(1, 29):
            d_fut = corte_dt + timedelta(days=h)
            f_dc = float(dow_c[d_fut.dayofweek])
            f_dv = float(dow_v[d_fut.dayofweek])
            f_dm = float(dom_v[d_fut.day])
            fut_esp[d_fut] = (
                c28 * f_dc,
                v28 * f_dm * f_dv,
                f_dc,
                c_par_mean[d_fut.toordinal() % 2],
            )

        for h in range(1, 29):
            d_obj = corte_dt + timedelta(days=h)
            w_start = d_obj - timedelta(days=27)
            sum_v_real = 0.0
            sum_c_real = 0.0
            sum_v_esp = 0.0
            sum_c_esp = 0.0
            sum_fdow_c = 0.0
            for k in range(28):
                dw = w_start + timedelta(days=k)
                if dw <= corte_dt:
                    c_dw, v_dw, _, _, _ = rec_by_dt[dw]
                    sum_c_real += c_dw
                    sum_v_real += v_dw
                else:
                    ce_dw, ve_dw, fdc_dw, _ = fut_esp[dw]
                    sum_c_esp += ce_dw
                    sum_v_esp += ve_dw
                    sum_fdow_c += fdc_dw

            dias_reales = 28 - h
            a_base = ((sum_v_real + sum_v_esp) / (sum_c_real + sum_c_esp)) * 100.0
            w_h = dias_reales / 28.0
            p_base = w_h * a_base + (1.0 - w_h) * b_corte
            p10_err = p10_by_h[h]
            p90_err = p90_by_h[h]
            c_esp_dia, v_esp_dia, _, c_par_dia = fut_esp[d_obj]

            rows_out.append(
                (
                    corte_dt.date(),
                    h,
                    d_obj.date(),
                    dias_reales,
                    sum_v_real,
                    sum_c_real,
                    sum_v_esp,
                    sum_c_esp,
                    sum_fdow_c,
                    a_base,
                    b_corte,
                    w_h,
                    p_base,
                    p10_err,
                    p90_err,
                    p_base + p10_err,
                    p_base + p90_err,
                    v_esp_dia,
                    c_esp_dia,
                    c_par_dia,
                )
            )

    logger.info(
        f"Calculadas {len(rows_out)} filas ({cortes[0].date()} -> {cortes[-1].date()}, {len(cortes)} cortes)."
    )
    return rows_out


@task(name="Persistir Proyeccion en DWH Produccion")
def load_fact_abast_proyeccion(rows_out: list[tuple]) -> int:
    logger = get_run_logger()
    engine = get_prod_dwh_engine()
    raw_conn = engine.raw_connection()
    try:
        cur = raw_conn.cursor()
        cur.execute("TRUNCATE TABLE dwh_galan.fact_abast_proyeccion;")
        execute_values(
            cur,
            """
            INSERT INTO dwh_galan.fact_abast_proyeccion (
                fecha_corte, h, fecha_objetivo, dias_reales,
                sum_v_real, sum_c_real, sum_v_esp, sum_c_esp, sum_fdow_c,
                a_base, b, w, p_base, p10_err, p90_err, band_lo, band_hi,
                v_esp_dia, c_esp_dia, c_par_dia
            ) VALUES %s
            """,
            rows_out,
            page_size=2000,
        )
        raw_conn.commit()
        cur.close()
    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()

    logger.info(f"Recarga atomica completada en dwh_galan.fact_abast_proyeccion: {len(rows_out)} filas.")
    return len(rows_out)


@flow(name="GALAN: Proyección Diaria Velocidad de Abastecimiento Pilar", log_prints=True)
def flow_galan_abast_proyeccion():
    """Orquesta la actualizacion diaria causal de dwh_galan.fact_abast_proyeccion (h=1..28)."""
    t0 = time.perf_counter()
    df = extract_serie_pilar_diaria()
    rows_out = compute_proyeccion_causal(df)
    total = load_fact_abast_proyeccion(rows_out)
    print(f"flow_galan_abast_proyeccion finalizado: {total} filas en {time.perf_counter() - t0:.2f}s")
    return total


if __name__ == "__main__":
    flow_galan_abast_proyeccion()
