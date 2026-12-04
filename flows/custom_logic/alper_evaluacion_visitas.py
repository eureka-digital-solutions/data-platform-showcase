import os
import sys
import pandas as pd
import numpy as np
from prefect import task, flow, get_run_logger
from sqlalchemy import text, create_engine
from dotenv import load_dotenv, find_dotenv


def get_safe_engine():
    env_file = find_dotenv()
    if env_file:
        load_dotenv(env_file)
    else:
        load_dotenv()

    pg_host = os.getenv("PG_HOST") or os.getenv("PG_PROD_HOST") or "100.119.64.12"
    pg_pwd = os.getenv("PG_PROD_PASSWORD") or os.getenv("PG_PASSWORD") or os.getenv("DB_PASSWORD") or "3lgalan*"
    return create_engine(f"postgresql+psycopg2://postgres:{pg_pwd}@{pg_host}:5432/dwh_galanalper")


@task(name="Actualizar_Fact_Evaluacion_Visitas", retries=2, retry_delay_seconds=60)
def upsert_evaluacion_visitas(start_date: str, end_date: str):
    try:
        logger = get_run_logger()
    except Exception:
        import logging
        logging.basicConfig(level=logging.INFO)
        logger = logging.getLogger("alper_evaluacion_visitas")

    engine = get_safe_engine()

    logger.info(f"Iniciando ETL de Visitas (Arquitectura Mensual Fraccional + Operación Real SURO): {start_date} a {end_date}")

    with engine.connect() as conn:
        # 1. Diccionario maestro de rutas operativas
        logger.info("Extrayendo Maestro de Rutas Operativas...")
        df_rutas = pd.read_sql(text("""
            SELECT rutaid, prefijoruta, centrocostosprefijo
            FROM dwh.vw_dimruta
            WHERE ruta ~ '^Ruta '
        """), conn)
        rutas_cc_map = df_rutas.set_index('rutaid')['centrocostosprefijo'].to_dict()
        rutas_pref_map = df_rutas.set_index('rutaid')['prefijoruta'].to_dict()

        # 2. Clientes Activos y su Frecuencia Mensual (Excluyendo Averías, Contados y Rutas No Comerciales)
        logger.info("Extrayendo Clientes Activos y Frecuencia...")
        df_clientes = pd.read_sql(text("""
            SELECT a.clienteid, a.clienterutaid as rutaid, a.frecuencia_visita, 
                   a.frecuencia_mensual, r.centrocostosprefijo, r.prefijoruta
            FROM dwh.vw_dimalmacen a
            JOIN dwh.vw_dimruta r ON a.clienterutaid = r.rutaid
            WHERE a.es_activo = true
              AND r.ruta ~ '^Ruta '
              AND a.clientealmacen !~* 'AVERI'
              AND a.mix_almacen_tercero !~* 'AVERI'
              AND a.clientealmacen !~* 'CONTAD'
              AND a.mix_almacen_tercero !~* 'CONTAD'
        """), conn)

        # 3. Calendario Base MED (Días Hábiles Diarios) y Denominador Teórico Mensual
        logger.info("Extrayendo Días Hábiles y Total de Cierres Mensuales (MED y Teórico SURO)...")
        df_totales_mes = pd.read_sql(text("""
            SELECT r.rutaid, 
                   EXTRACT(YEAR FROM dh.fecha)::int as anio,
                   EXTRACT(MONTH FROM dh.fecha)::int as mes,
                   COUNT(dh.fecha)::int as total_cierres_mes
            FROM dwh.vw_dias_habiles_ruta dh
            JOIN dwh.vw_dimruta r ON dh.ruta = r.ruta
            WHERE dh.dias_habiles = 1
              AND r.ruta ~ '^Ruta '
              AND (r.centrocostosprefijo = 'MED' OR EXTRACT(ISODOW FROM dh.fecha) IN (2, 5))
            GROUP BY r.rutaid, EXTRACT(YEAR FROM dh.fecha), EXTRACT(MONTH FROM dh.fecha)
        """), conn)

        df_dias_med = pd.read_sql(text("""
            SELECT dh.fecha::date as fecha_cierre_bloque, r.rutaid, r.centrocostosprefijo, r.prefijoruta
            FROM dwh.vw_dias_habiles_ruta dh
            JOIN dwh.vw_dimruta r ON dh.ruta = r.ruta
            WHERE dh.dias_habiles = 1
              AND r.ruta ~ '^Ruta '
              AND r.centrocostosprefijo = 'MED'
              AND dh.fecha >= CAST(:start_date AS DATE)
              AND dh.fecha <= CAST(:end_date AS DATE)
        """), conn, params={"start_date": start_date, "end_date": end_date})

        # 4. Operaciones Reales de Rutas Viajeras (Suroeste: R05, R07, R11) filtrando despachos auxiliares sin visitas de ruta
        logger.info("Extrayendo Operaciones Reales de Suroeste (arcoerp_alpererp.ruoperacionruta)...")
        df_ops = pd.read_sql(text("""
            WITH ops_raw AS (
                SELECT 
                    ruoperacionrutaid,
                    rutaid AS rutaid_op,
                    CASE 
                        WHEN rutaid = 10501 THEN 'R05'
                        WHEN rutaid = 10701 THEN 'R07'
                        WHEN rutaid = 11101 THEN 'R11'
                    END AS prefijoruta,
                    ruoperacionrutainicio AS operacion_inicio,
                    CASE 
                        WHEN ruoperacionrutafin > '2000-01-01' THEN ruoperacionrutafin
                        WHEN ruoperacionrutamovilfin > '2000-01-01' THEN ruoperacionrutamovilfin
                        ELSE NULL
                    END AS operacion_fin,
                    (ruoperacionrutainicio)::date AS fecha_inicio_op,
                    COALESCE(
                        LEAD((ruoperacionrutainicio)::date) OVER (PARTITION BY rutaid ORDER BY ruoperacionrutainicio),
                        ((ruoperacionrutainicio)::date + interval '7 days')::date
                    ) AS fecha_sig_raw
                FROM arcoerp_alpererp.ruoperacionruta
                WHERE rutaid IN (10501, 10701, 11101)
                  AND ruoperacionrutainicio >= (CAST(:start_date AS DATE) - INTERVAL '10 days')
                  AND ruoperacionrutainicio <= (CAST(:end_date AS DATE) + INTERVAL '7 days')
            ),
            ops_comerciales AS (
                SELECT o.*
                FROM ops_raw o
                WHERE EXISTS (
                    SELECT 1
                    FROM dwh.vw_visitas_detalle vd
                    JOIN dwh.vw_dimalmacen a ON vd.clienteid = a.clienteid
                    JOIN dwh.vw_dimruta r ON a.clienterutaid = r.rutaid
                    WHERE r.prefijoruta = o.prefijoruta
                      AND r.ruta ~ '^Ruta '
                      AND a.clientealmacen !~* 'AVERI'
                      AND a.mix_almacen_tercero !~* 'AVERI'
                      AND a.clientealmacen !~* 'CONTAD'
                      AND a.mix_almacen_tercero !~* 'CONTAD'
                      AND vd.fecha >= o.fecha_inicio_op
                      AND (vd.fecha < o.fecha_sig_raw OR (o.fecha_inicio_op = o.fecha_sig_raw AND vd.fecha = o.fecha_inicio_op))
                )
            )
            SELECT 
                ruoperacionrutaid,
                prefijoruta,
                operacion_inicio,
                operacion_fin,
                CASE 
                    WHEN operacion_fin IS NOT NULL THEN (operacion_fin)::date
                    WHEN EXTRACT(ISODOW FROM fecha_inicio_op) IN (1, 2) THEN (fecha_inicio_op + interval '2 days')::date
                    ELSE (fecha_inicio_op + interval '3 days')::date
                END AS fecha_cierre_bloque,
                fecha_inicio_op,
                COALESCE(
                    LEAD(fecha_inicio_op) OVER (PARTITION BY prefijoruta ORDER BY operacion_inicio),
                    (fecha_inicio_op + interval '7 days')::date
                ) AS fecha_sig_op
            FROM ops_comerciales
            ORDER BY prefijoruta, operacion_inicio
        """), conn, params={"start_date": start_date, "end_date": end_date})

        # 5. Visitas Reales (Con ventana de 7 días hacia atrás y 3 hacia adelante para absorber cierres de operación SURO)
        logger.info("Extrayendo Visitas Crudas...")
        df_visitas = pd.read_sql(text("""
            SELECT v.fecha::date as fecha_visita, v.clienteid, v.tipo_visita, 
                   a.clienterutaid as rutaid, r.centrocostosprefijo, r.prefijoruta
            FROM dwh.vw_visitas_detalle v
            JOIN dwh.vw_dimalmacen a ON v.clienteid = a.clienteid
            JOIN dwh.vw_dimruta r ON a.clienterutaid = r.rutaid
            WHERE v.fecha >= (CAST(:start_date AS DATE) - INTERVAL '7 days')
              AND v.fecha <= (CAST(:end_date AS DATE) + INTERVAL '3 days')
              AND r.ruta ~ '^Ruta '
              AND a.clientealmacen !~* 'AVERI'
              AND a.mix_almacen_tercero !~* 'AVERI'
              AND a.clientealmacen !~* 'CONTAD'
              AND a.mix_almacen_tercero !~* 'CONTAD'
        """), conn, params={"start_date": start_date, "end_date": end_date})

    # ==========================================
    # CONSTRUCCIÓN DEL CALENDARIO UNIFICADO (MED + SURO)
    # ==========================================
    logger.info("Construyendo Calendario Operativo Unificado (MED Diario + SURO por Operación)...")
    df_dias_med['ruoperacionrutaid'] = None
    df_dias_med['operacion_inicio'] = pd.NaT
    df_dias_med['operacion_fin'] = pd.NaT

    # Expandir cada operación de SURO (por prefijoruta) a todas las subrutas (rutaid) de ese prefijo
    df_rutas_suro = df_rutas[df_rutas['centrocostosprefijo'] == 'SURO'][['rutaid', 'prefijoruta', 'centrocostosprefijo']]
    if not df_ops.empty:
        df_ops_filtered = df_ops[
            (pd.to_datetime(df_ops['fecha_cierre_bloque']) >= pd.to_datetime(start_date)) &
            (pd.to_datetime(df_ops['fecha_cierre_bloque']) <= pd.to_datetime(end_date))
        ].copy()
        df_dias_suro = pd.merge(
            df_ops_filtered[['fecha_cierre_bloque', 'prefijoruta', 'ruoperacionrutaid', 'operacion_inicio', 'operacion_fin']],
            df_rutas_suro,
            on='prefijoruta',
            how='inner'
        )
    else:
        df_dias_suro = pd.DataFrame(columns=['fecha_cierre_bloque', 'rutaid', 'centrocostosprefijo', 'prefijoruta',
                                             'ruoperacionrutaid', 'operacion_inicio', 'operacion_fin'])

    df_dias = pd.concat([
        df_dias_med[['fecha_cierre_bloque', 'rutaid', 'centrocostosprefijo', 'prefijoruta',
                     'ruoperacionrutaid', 'operacion_inicio', 'operacion_fin']],
        df_dias_suro[['fecha_cierre_bloque', 'rutaid', 'centrocostosprefijo', 'prefijoruta',
                      'ruoperacionrutaid', 'operacion_inicio', 'operacion_fin']]
    ], ignore_index=True)

    df_dias['fecha_cierre_bloque'] = pd.to_datetime(df_dias['fecha_cierre_bloque'])
    df_dias['anio'] = df_dias['fecha_cierre_bloque'].dt.year
    df_dias['mes'] = df_dias['fecha_cierre_bloque'].dt.month

    # Para SURO, contar también cuántas operaciones reales hubo en el mes (por si supera el teórico)
    ops_mes_suro = df_dias[df_dias['centrocostosprefijo'] == 'SURO'].groupby(['rutaid', 'anio', 'mes'], as_index=False)['fecha_cierre_bloque'].count()
    ops_mes_suro.rename(columns={'fecha_cierre_bloque': 'ops_reales_mes'}, inplace=True)

    df_dias = pd.merge(df_dias, df_totales_mes, on=['rutaid', 'anio', 'mes'], how='left')
    df_dias = pd.merge(df_dias, ops_mes_suro, on=['rutaid', 'anio', 'mes'], how='left')
    df_dias['ops_reales_mes'] = df_dias['ops_reales_mes'].fillna(0)
    df_dias['total_cierres_mes'] = np.maximum(df_dias['total_cierres_mes'].fillna(8), df_dias['ops_reales_mes'])

    # Mapear metadatos de operación por (prefijoruta, fecha_cierre_bloque) para clientes inactivos visitados en SURO
    op_meta_by_pref_fecha = {}
    ops_by_pref = {}
    if not df_ops.empty:
        for _, r_op in df_ops.iterrows():
            pref = r_op['prefijoruta']
            ops_by_pref.setdefault(pref, []).append(r_op)
            f_c = pd.to_datetime(r_op['fecha_cierre_bloque'])
            op_meta_by_pref_fecha[(pref, f_c)] = {
                'ruoperacionrutaid': int(r_op['ruoperacionrutaid']),
                'operacion_inicio': r_op['operacion_inicio'],
                'operacion_fin': r_op['operacion_fin']
            }

    # ==========================================
    # CÁLCULO DE VISITAS PROGRAMADAS (UNIVERSO ACTIVO)
    # ==========================================
    logger.info("Calculando matriz de cuotas fraccionales...")
    df_base = pd.merge(
        df_dias,
        df_clientes[['clienteid', 'rutaid', 'frecuencia_visita', 'frecuencia_mensual', 'centrocostosprefijo']],
        on=['rutaid', 'centrocostosprefijo'],
        how='inner'
    )

    def calc_prog(row):
        if row['frecuencia_visita'] == 'Todos dias/Operaciones':
            return 1.0
        else:
            freq = row['frecuencia_mensual']
            if pd.isna(freq) or freq == 0:
                return 0.0
            return float(freq) / float(row['total_cierres_mes'])

    df_base['programada'] = df_base.apply(calc_prog, axis=1)
    df_base = df_base[['fecha_cierre_bloque', 'rutaid', 'clienteid', 'programada',
                       'ruoperacionrutaid', 'operacion_inicio', 'operacion_fin']]

    # ==========================================
    # MAPEO DE VISITAS REALES Y DEDUPLICACIÓN VENTA vs SIN VENTA
    # ==========================================
    logger.info("Mapeando Visitas Reales a Fechas de Cierre de Operación (SURO) y Diario (MED)...")
    if not df_visitas.empty:
        fechas_cierre = []
        for _, row in df_visitas.iterrows():
            f_vis = row['fecha_visita']
            cc = row['centrocostosprefijo']
            pref = row['prefijoruta']

            if cc != 'SURO':
                fechas_cierre.append(pd.to_datetime(f_vis))
            else:
                matched_op = None
                if pref in ops_by_pref:
                    for op in ops_by_pref[pref]:
                        if op['fecha_inicio_op'] <= f_vis < op['fecha_sig_op']:
                            matched_op = op
                            break
                if matched_op is not None:
                    fechas_cierre.append(pd.to_datetime(matched_op['fecha_cierre_bloque']))
                else:
                    dia = pd.to_datetime(f_vis).dayofweek + 1
                    if dia in [1, 4]:
                        fechas_cierre.append(pd.to_datetime(f_vis) + pd.Timedelta(days=1))
                    else:
                        fechas_cierre.append(pd.to_datetime(f_vis))

        df_visitas['fecha_cierre_bloque'] = fechas_cierre
        df_visitas['venta'] = np.where(df_visitas['tipo_visita'] == 'VENTA', 1, 0)
        df_visitas['rebote'] = np.where(df_visitas['tipo_visita'] == 'SIN VENTA', 1, 0)

        df_agrupadas = df_visitas.groupby(['fecha_cierre_bloque', 'clienteid', 'rutaid'], as_index=False).agg({
            'venta': 'max',
            'rebote': 'max'
        })
        # Regla de Negocio: Si hubo VENTA efectiva en el día/operación, se ignora el registro de SIN VENTA
        df_agrupadas['rebote'] = np.where(df_agrupadas['venta'] == 1, 0, df_agrupadas['rebote'])
    else:
        df_agrupadas = pd.DataFrame(columns=['fecha_cierre_bloque', 'clienteid', 'rutaid', 'venta', 'rebote'])

    logger.info("Uniendo Universo Programado con Realidad Operativa...")
    df_final = pd.merge(df_base, df_agrupadas, on=['fecha_cierre_bloque', 'rutaid', 'clienteid'], how='outer')

    df_final['programada'] = df_final['programada'].fillna(0.0)
    df_final['venta'] = df_final['venta'].fillna(0).astype(int)
    df_final['rebote'] = df_final['rebote'].fillna(0).astype(int)
    df_final['asistencia_realizada'] = df_final['venta'] + df_final['rebote']
    df_final['visita_efectiva'] = df_final['venta']

    df_final['centrocostosprefijo'] = df_final['rutaid'].map(rutas_cc_map)
    df_final['prefijoruta'] = df_final['rutaid'].map(rutas_pref_map)

    # Completar metadatos de operación en filas provenientes solo de df_agrupadas (clientes inactivos visitados en SURO)
    mask_missing_op = (df_final['centrocostosprefijo'] == 'SURO') & (df_final['ruoperacionrutaid'].isna())
    if mask_missing_op.any():
        for idx in df_final[mask_missing_op].index:
            key = (df_final.loc[idx, 'prefijoruta'], df_final.loc[idx, 'fecha_cierre_bloque'])
            meta = op_meta_by_pref_fecha.get(key)
            if meta:
                df_final.loc[idx, 'ruoperacionrutaid'] = meta['ruoperacionrutaid']
                df_final.loc[idx, 'operacion_inicio'] = meta['operacion_inicio']
                df_final.loc[idx, 'operacion_fin'] = meta['operacion_fin']

    def etiqueta(row):
        if row['centrocostosprefijo'] == 'SURO':
            op_ini = row['operacion_inicio']
            if pd.notna(op_ini):
                dia_ini = pd.to_datetime(op_ini).dayofweek + 1
                return 'Bloque Lun-Mar' if dia_ini <= 3 else 'Bloque Jue-Vie'
            dia_cierre = row['fecha_cierre_bloque'].dayofweek + 1
            return 'Bloque Lun-Mar' if dia_cierre <= 3 else 'Bloque Jue-Vie'
        return 'Día Completo'

    df_final['etiqueta_bloque'] = df_final.apply(etiqueta, axis=1)

    # Filtrar estrictamente al rango solicitado
    df_final = df_final[
        (df_final['fecha_cierre_bloque'] >= pd.to_datetime(start_date)) &
        (df_final['fecha_cierre_bloque'] <= pd.to_datetime(end_date))
    ].copy()

    df_final['ruoperacionrutaid'] = df_final['ruoperacionrutaid'].astype('Int64')
    df_final['operacion_inicio'] = pd.to_datetime(df_final['operacion_inicio'])
    df_final['operacion_fin'] = pd.to_datetime(df_final['operacion_fin'])

    df_load = df_final[[
        'fecha_cierre_bloque', 'etiqueta_bloque', 'rutaid', 'clienteid',
        'programada', 'asistencia_realizada', 'visita_efectiva',
        'ruoperacionrutaid', 'operacion_inicio', 'operacion_fin'
    ]].drop_duplicates(subset=['fecha_cierre_bloque', 'rutaid', 'clienteid'], keep='last')

    # ==========================================
    # CARGA A POSTGRES
    # ==========================================
    logger.info(f"Cargando {len(df_load)} registros fraccionales a dwh.fact_evaluacion_visitas...")
    with engine.begin() as conn:
        conn.execute(text("""
            DELETE FROM dwh.fact_evaluacion_visitas 
            WHERE fecha_cierre_bloque >= CAST(:start_date AS DATE)
              AND fecha_cierre_bloque <= CAST(:end_date AS DATE)
        """), {"start_date": start_date, "end_date": end_date})

        df_load.to_sql('fact_evaluacion_visitas', schema='dwh', con=conn, if_exists='append', index=False,
                       method='multi', chunksize=5000)

    logger.info("¡ETL de Evaluación de Visitas completado con éxito!")


@flow(name="Alper: Evaluacion Visitas Backfill")
def flow_evaluacion_visitas_backfill(start_date: str = "2025-01-01", end_date: str = "2026-10-31"):
    upsert_evaluacion_visitas(start_date=start_date, end_date=end_date)


if __name__ == "__main__":
    start = sys.argv[1] if len(sys.argv) > 1 else "2025-01-01"
    end = sys.argv[2] if len(sys.argv) > 2 else "2026-10-31"
    flow_evaluacion_visitas_backfill(start, end)
