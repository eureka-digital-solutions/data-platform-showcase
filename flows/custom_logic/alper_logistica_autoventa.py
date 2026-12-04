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


@task(name="Actualizar_Fact_Logistica_Autoventa", retries=2, retry_delay_seconds=60)
def upsert_logistica_autoventa(start_date: str, end_date: str):
    try:
        logger = get_run_logger()
    except Exception:
        import logging
        logger = logging.getLogger("alper_logistica_autoventa")

    engine = get_safe_engine()

    logger.info(f"Iniciando ETL de Logística de Autoventa (Concentración por Bloques): {start_date} a {end_date}")

    start_buffer = (pd.to_datetime(start_date) - pd.Timedelta(days=3)).strftime('%Y-%m-%d')
    end_buffer = (pd.to_datetime(end_date) + pd.Timedelta(days=3)).strftime('%Y-%m-%d')

    with engine.connect() as conn:
        # 1. Catálogo de Vehículos y Rutas Homologadas con Centro de Costos
        logger.info("Extrayendo Catálogo de Vehículos y Rutas...")
        df_veh = pd.read_sql(text("""
            SELECT v.vehiculoid,
                   CASE
                       WHEN UPPER(v.vehiculoplacas) ~ 'RUTA\\s*([0-9]+)' 
                       THEN 'Ruta ' || LPAD(SUBSTRING(UPPER(v.vehiculoplacas) FROM 'RUTA\\s*([0-9]+)'), 2, '0')
                       ELSE v.vehiculoplacas
                   END AS ruta_homologada,
                   COALESCE(r.centrocostosprefijo, 'MED') AS centrocostosprefijo
            FROM arcoerp_alpererp.vehiculo v
            LEFT JOIN dwh.vw_dimruta r ON CASE
                       WHEN UPPER(v.vehiculoplacas) ~ 'RUTA\\s*([0-9]+)' 
                       THEN 'Ruta ' || LPAD(SUBSTRING(UPPER(v.vehiculoplacas) FROM 'RUTA\\s*([0-9]+)'), 2, '0')
                       ELSE v.vehiculoplacas
                   END = r.ruta
        """), conn)
        veh_ruta_map = dict(zip(df_veh['vehiculoid'], df_veh['ruta_homologada']))
        veh_cc_map = dict(zip(df_veh['vehiculoid'], df_veh['centrocostosprefijo']))

        # 2. Maestro de Productos, Pesos y Equivalencias de Combos
        logger.info("Extrayendo Pesos y Equivalencias de Productos...")
        df_prod = pd.read_sql(text("""
            SELECT TRIM(productoid) as productoid, 
                   COALESCE(productopeso, 0.0) as productopeso_grs,
                   NULLIF(TRIM(galanproductoid), '') as galanproductoid,
                   COALESCE(galanproductoequiv, 1.0) as galanproductoequiv
            FROM arcoerp_alpererp.producto
            WHERE productoid IS NOT NULL AND TRIM(productoid) <> ''
        """), conn)

        # 3. Operaciones Reales de Rutas Viajeras (Suroeste: R05, R07, R11)
        logger.info("Extrayendo Operaciones Reales de Rutas Viajeras (Suroeste)...")
        df_ops = pd.read_sql(text("""
            SELECT 
                ruoperacionrutaid,
                rutaid,
                CASE 
                    WHEN rutaid = 10501 THEN 5
                    WHEN rutaid = 10701 THEN 7
                    WHEN rutaid = 11101 THEN 11
                    ELSE NULL
                END AS vehiculoid,
                ruoperacionrutainicio,
                ruoperacionrutafin,
                ruoperacionrutamovilfin,
                (ruoperacionrutainicio)::date AS fecha_inicio_op,
                COALESCE(
                    LEAD((ruoperacionrutainicio)::date) OVER (PARTITION BY rutaid ORDER BY ruoperacionrutainicio),
                    ((ruoperacionrutainicio)::date + interval '7 days')::date
                ) AS fecha_sig_op,
                CASE 
                    WHEN ruoperacionrutafin > '2000-01-01' THEN (ruoperacionrutafin)::date
                    WHEN ruoperacionrutamovilfin > '2000-01-01' THEN (ruoperacionrutamovilfin)::date
                    WHEN EXTRACT(ISODOW FROM (ruoperacionrutainicio)::date) IN (1, 2) THEN ((ruoperacionrutainicio)::date + interval '2 days')::date
                    ELSE ((ruoperacionrutainicio)::date + interval '3 days')::date
                END AS fecha_cierre_presentacion
            FROM arcoerp_alpererp.ruoperacionruta
            WHERE rutaid IN (10501, 10701, 11101)
            ORDER BY rutaid, ruoperacionrutainicio
        """), conn)

        # 4. Extracción de Cargues
        logger.info("Extrayendo Cargues...")
        df_cargues = pd.read_sql(text("""
            SELECT c.vehiculoid,
                   (c.rucargafecha)::date AS fecha_raw,
                   TRIM(cp.productoid) AS productoid,
                   SUM(cp.rucargacantidad) AS unidades_cargadas
            FROM arcoerp_alpererp.rucarga c
            JOIN arcoerp_alpererp.rucargaproducto cp ON c.rucargaid = cp.rucargaid
            WHERE (c.rucargaestado)::text = '0'
              AND c.rucargafecha >= CAST(:start_buffer AS DATE)
              AND c.rucargafecha <= CAST(:end_buffer AS DATE)
            GROUP BY c.vehiculoid, (c.rucargafecha)::date, TRIM(cp.productoid)
        """), conn, params={"start_buffer": start_buffer, "end_buffer": end_buffer})

        # 5. Extracción de Ventas Normales
        logger.info("Extrayendo Ventas Normales...")
        df_ventas = pd.read_sql(text("""
            SELECT f.vehiculoid,
                   (f.facturafecha)::date AS fecha_raw,
                   TRIM(fd.productoid) AS productoid,
                   SUM(fd.facturadetallecantidad) AS unidades_vendidas
            FROM arcoerp_alpererp.factura f
            JOIN arcoerp_alpererp.facturadetalle fd ON f.facturaid = fd.facturaid
            WHERE (f.facturaestado)::text = '0'
              AND (f.facturaordencliente)::text <> 'IMPORTADO'
              AND (f.facturaid2 IS NULL OR (f.facturaid2)::text !~~ 'DE%')
              AND (fd.facturadetallenotalong IS NULL OR (fd.facturadetallenotalong)::text = '')
              AND f.facturafecha >= CAST(:start_buffer AS DATE)
              AND f.facturafecha <= CAST(:end_buffer AS DATE)
            GROUP BY f.vehiculoid, (f.facturafecha)::date, TRIM(fd.productoid)
        """), conn, params={"start_buffer": start_buffer, "end_buffer": end_buffer})

        # 6. Extracción de Cambios y Obsequios
        logger.info("Extrayendo Cambios y Obsequios...")
        df_cambios = pd.read_sql(text("""
            SELECT f.vehiculoid,
                   (f.facturafecha)::date AS fecha_raw,
                   TRIM(fd.productoid) AS productoid,
                   SUM(fd.facturadetallecantidad) AS unidades_cambios
            FROM arcoerp_alpererp.factura f
            JOIN arcoerp_alpererp.facturadetalle fd ON f.facturaid = fd.facturaid
            WHERE (f.facturaestado)::text = '0'
              AND (f.facturaordencliente)::text <> 'IMPORTADO'
              AND (f.facturaid2 IS NULL OR (f.facturaid2)::text !~~ 'DE%')
              AND (fd.facturadetallenotalong IS NOT NULL AND (fd.facturadetallenotalong)::text <> '')
              AND f.facturafecha >= CAST(:start_buffer AS DATE)
              AND f.facturafecha <= CAST(:end_buffer AS DATE)
            GROUP BY f.vehiculoid, (f.facturafecha)::date, TRIM(fd.productoid)
        """), conn, params={"start_buffer": start_buffer, "end_buffer": end_buffer})

        # 7. Extracción de Devoluciones Comerciales (Notas Crédito)
        logger.info("Extrayendo Devoluciones Comerciales...")
        df_devol = pd.read_sql(text("""
            SELECT f.vehiculoid,
                   (f.facturafecha)::date AS fecha_raw,
                   TRIM(ncd.productoid) AS productoid,
                   SUM(ncd.notacredcantidad) AS unidades_devol_cliente
            FROM arcoerp_alpererp.notacred nc
            JOIN arcoerp_alpererp.notacreddetalle ncd ON nc.notacredid = ncd.notacredid
            JOIN arcoerp_alpererp.factura f ON nc.facturaid = f.facturaid
            WHERE (nc.notacredestado)::text <> '1'
              AND f.facturafecha >= CAST(:start_buffer AS DATE)
              AND f.facturafecha <= CAST(:end_buffer AS DATE)
            GROUP BY f.vehiculoid, (f.facturafecha)::date, TRIM(ncd.productoid)
        """), conn, params={"start_buffer": start_buffer, "end_buffer": end_buffer})

        # 8. Extracción de Descargues Físicos (Kardex Bodega)
        logger.info("Extrayendo Descargues Físicos de Bodega...")
        df_descargues = pd.read_sql(text("""
            SELECT d.vehiculoid,
                   d.rudescargaoprutaid,
                   (d.rudescargafecha)::date AS fecha_raw,
                   TRIM(kp.productoid) AS productoid,
                   SUM(kp.kardexproductoentradas) AS unidades_descargadas_erp
            FROM arcoerp_alpererp.rudescarga d
            JOIN arcoerp_alpererp.kardex k ON d.kardexid = k.kardexid
            JOIN arcoerp_alpererp.kardexproducto kp ON k.kardexid = kp.kardexid
            WHERE (d.rudescargaestado)::text = '0'
              AND d.rudescargafecha >= CAST(:start_buffer AS DATE)
              AND d.rudescargafecha <= CAST(:end_buffer AS DATE)
            GROUP BY d.vehiculoid, d.rudescargaoprutaid, (d.rudescargafecha)::date, TRIM(kp.productoid)
        """), conn, params={"start_buffer": start_buffer, "end_buffer": end_buffer})

    # ==========================================
    # TRANSFORMACIÓN Y MAPEO POR RETORNO (OPCIÓN 2)
    # ==========================================
    logger.info("Aplicando mapeo por Operación Real (Suroeste) y Granularidad Diaria (Medellín)...")
    ops_by_veh = {}
    ops_by_id = {}
    op_meta_map = {}

    if not df_ops.empty:
        df_ops['operacion_fin'] = df_ops['ruoperacionrutafin'].where(
            df_ops['ruoperacionrutafin'] > pd.to_datetime('2000-01-01'),
            df_ops['ruoperacionrutamovilfin'].where(
                df_ops['ruoperacionrutamovilfin'] > pd.to_datetime('2000-01-01'),
                None
            )
        )
        # Opción 2: Fecha de Retorno / Fin de Operación como fecha oficial del viaje
        def estimar_cierre(r):
            if pd.notnull(r['operacion_fin']):
                return pd.to_datetime(r['operacion_fin']).date()
            f_ini = pd.to_datetime(r['fecha_inicio_op'])
            dow = f_ini.dayofweek + 1
            days = 2 if dow in (1, 2) else 3
            return (f_ini + pd.Timedelta(days=days)).date()
        df_ops['fecha_cierre_presentacion'] = df_ops.apply(estimar_cierre, axis=1)

        for _, row in df_ops.iterrows():
            vid = row['vehiculoid']
            if pd.notnull(vid):
                vid = int(vid)
                ops_by_veh.setdefault(vid, []).append(row)
            op_id = row['ruoperacionrutaid']
            if pd.notnull(op_id):
                ops_by_id[int(op_id)] = row

            f_cierre = row['fecha_cierre_presentacion']
            if pd.notnull(vid) and pd.notnull(f_cierre):
                op_meta_map[(int(vid), f_cierre)] = {
                    'ruoperacionrutaid': int(row['ruoperacionrutaid']),
                    'operacion_inicio': row['ruoperacionrutainicio'],
                    'operacion_fin': row['operacion_fin']
                }

    def mapear_operacion_y_fecha(df, es_descargue=False):
        if df.empty:
            df['fecha'] = pd.Series(dtype='object')
            return df

        df['fecha_raw'] = pd.to_datetime(df['fecha_raw']).dt.date
        df['centrocostosprefijo'] = df['vehiculoid'].map(veh_cc_map).fillna('MED')

        fechas = []
        for idx, row in df.iterrows():
            vid = row['vehiculoid']
            cc = row['centrocostosprefijo']
            f_raw = row['fecha_raw']

            if cc != 'SURO':
                fechas.append(f_raw)
            else:
                matched_op = None
                if es_descargue and 'rudescargaoprutaid' in row and pd.notnull(row['rudescargaoprutaid']):
                    direct_id = int(row['rudescargaoprutaid'])
                    matched_op = ops_by_id.get(direct_id)

                if matched_op is None and vid in ops_by_veh:
                    for op in ops_by_veh[vid]:
                        if op['fecha_inicio_op'] <= f_raw < op['fecha_sig_op']:
                            matched_op = op
                            break

                if matched_op is not None:
                    fechas.append(matched_op['fecha_cierre_presentacion'])
                else:
                    dia = pd.to_datetime(f_raw).dayofweek + 1
                    if dia in (1, 2):
                        fechas.append(f_raw + pd.Timedelta(days=(3 - dia)))
                    elif dia in (4, 5, 6):
                        fechas.append(f_raw + pd.Timedelta(days=(7 - dia)))
                    else:
                        fechas.append(f_raw)

        df['fecha'] = fechas
        return df

    df_cargues = mapear_operacion_y_fecha(df_cargues, es_descargue=False)
    df_ventas = mapear_operacion_y_fecha(df_ventas, es_descargue=False)
    df_cambios = mapear_operacion_y_fecha(df_cambios, es_descargue=False)
    df_devol = mapear_operacion_y_fecha(df_devol, es_descargue=False)
    df_descargues = mapear_operacion_y_fecha(df_descargues, es_descargue=True)

    keys = ['vehiculoid', 'fecha', 'productoid']
    cargues_grp = df_cargues.groupby(keys, as_index=False)['unidades_cargadas'].sum()
    ventas_grp = df_ventas.groupby(keys, as_index=False)['unidades_vendidas'].sum()
    cambios_grp = df_cambios.groupby(keys, as_index=False)['unidades_cambios'].sum()
    devol_grp = df_devol.groupby(keys, as_index=False)['unidades_devol_cliente'].sum()
    descargues_grp = df_descargues.groupby(keys, as_index=False)['unidades_descargadas_erp'].sum()

    logger.info("Consolidando flujos transaccionales por Operación...")
    df_merged = pd.merge(cargues_grp, ventas_grp, on=keys, how='outer')
    df_merged = pd.merge(df_merged, cambios_grp, on=keys, how='outer')
    df_merged = pd.merge(df_merged, devol_grp, on=keys, how='outer')
    df_merged = pd.merge(df_merged, descargues_grp, on=keys, how='outer')

    numeric_cols = ['unidades_cargadas', 'unidades_vendidas', 'unidades_cambios',
                    'unidades_devol_cliente', 'unidades_descargadas_erp']
    for col in numeric_cols:
        df_merged[col] = df_merged[col].fillna(0.0)

    df_merged['ruta_homologada'] = df_merged['vehiculoid'].map(veh_ruta_map).fillna('Sin Ruta')
    df_merged = pd.merge(df_merged, df_prod, on='productoid', how='left')
    df_merged['productopeso_grs'] = df_merged['productopeso_grs'].fillna(0.0)
    df_merged['galanproductoequiv'] = df_merged['galanproductoequiv'].fillna(1.0).astype(float)

    df_merged = df_merged[
        df_merged['ruta_homologada'].notnull() &
        (df_merged['ruta_homologada'] != 'Sin Ruta') &
        (df_merged['ruta_homologada'] != 'R. PRUEBA') &
        df_merged['productoid'].notnull() &
        (df_merged['productoid'].str.strip() != '')
    ].copy()

    # ==========================================
    # SOLUCIÓN A: NETEO DE CUPO VIRTUAL DE COMBOS (ESCENARIO B)
    # ==========================================
    logger.info("Aplicando Neteo en Cascada de Cupos Virtuales de Combos (galanproductoid / galanproductoequiv)...")
    df_merged['unidades_entregadas_netas'] = (
        df_merged['unidades_vendidas']
        + df_merged['unidades_cambios']
        - df_merged['unidades_devol_cliente']
    )

    mask_familia = df_merged['galanproductoid'].notnull() & (df_merged['galanproductoid'] != '')
    for (vid, f_op, fam_id), grp in df_merged[mask_familia].groupby(['vehiculoid', 'fecha', 'galanproductoid']):
        combos_cajas = grp[grp['galanproductoequiv'] > 1.0]
        unitarios = grp[(grp['galanproductoequiv'] == 1.0) & (grp['unidades_cargadas'] > 0)]

        if not combos_cajas.empty and not unitarios.empty:
            sixpacks_consumidos_en_cajas = 0.0
            for idx_c, row_c in combos_cajas.iterrows():
                entregadas_c = max(0.0, float(row_c['unidades_entregadas_netas']))
                df_merged.loc[idx_c, 'unidades_cargadas'] = entregadas_c
                sixpacks_consumidos_en_cajas += entregadas_c * float(row_c['galanproductoequiv'])

            remanente_descontar = sixpacks_consumidos_en_cajas
            for idx_u, row_u in unitarios.sort_values(by='unidades_cargadas', ascending=False).iterrows():
                if remanente_descontar <= 0:
                    break
                carg_u = float(row_u['unidades_cargadas'])
                entreg_u = max(0.0, float(row_u['unidades_entregadas_netas']))
                disponible_u = max(0.0, carg_u - entreg_u)
                descuento = min(remanente_descontar, disponible_u)
                if descuento > 0:
                    df_merged.loc[idx_u, 'unidades_cargadas'] = carg_u - descuento
                    remanente_descontar -= descuento

    df_merged['unidades_a_entregar_calc'] = (
        df_merged['unidades_cargadas']
        - df_merged['unidades_vendidas']
        - df_merged['unidades_cambios']
        + df_merged['unidades_devol_cliente']
    )

    df_merged['kgs_cargados'] = (df_merged['unidades_cargadas'] * df_merged['productopeso_grs']) / 1000.0
    df_merged['kgs_a_entregar_calc'] = (df_merged['unidades_a_entregar_calc'] * df_merged['productopeso_grs']) / 1000.0

    logger.info("Inyectando metadatos operativos (ruoperacionrutaid, operacion_inicio, operacion_fin)...")
    def get_op_meta(row, field):
        key = (int(row['vehiculoid']), row['fecha'])
        meta = op_meta_map.get(key)
        return meta.get(field) if meta else None

    df_merged['ruoperacionrutaid'] = df_merged.apply(lambda r: get_op_meta(r, 'ruoperacionrutaid'), axis=1)
    df_merged['operacion_inicio'] = df_merged.apply(lambda r: get_op_meta(r, 'operacion_inicio'), axis=1)
    df_merged['operacion_fin'] = df_merged.apply(lambda r: get_op_meta(r, 'operacion_fin'), axis=1)

    df_merged = df_merged[(pd.to_datetime(df_merged['fecha']) >= pd.to_datetime(start_date)) &
                          (pd.to_datetime(df_merged['fecha']) <= pd.to_datetime(end_date))].copy()

    cols_load = [
        'vehiculoid', 'ruta_homologada', 'fecha', 'productoid',
        'unidades_cargadas', 'unidades_vendidas', 'unidades_cambios',
        'unidades_devol_cliente', 'unidades_descargadas_erp',
        'unidades_a_entregar_calc', 'productopeso_grs',
        'kgs_cargados', 'kgs_a_entregar_calc',
        'ruoperacionrutaid', 'operacion_inicio', 'operacion_fin'
    ]
    df_load = df_merged[cols_load].copy()
    if df_load['vehiculoid'].isnull().any():
        df_load['vehiculoid'] = df_load['vehiculoid'].astype('Int64')
    else:
        df_load['vehiculoid'] = df_load['vehiculoid'].astype(int)

    df_load['ruoperacionrutaid'] = df_load['ruoperacionrutaid'].astype('Int64')
    df_load['operacion_inicio'] = pd.to_datetime(df_load['operacion_inicio'])
    df_load['operacion_fin'] = pd.to_datetime(df_load['operacion_fin'])

    # Carga a Postgres
    logger.info(f"Cargando {len(df_load)} registros logísticos a dwh.fact_logistica_autoventa...")
    with engine.begin() as conn:
        conn.execute(text("""
            DELETE FROM dwh.fact_logistica_autoventa 
            WHERE fecha >= CAST(:start_date AS DATE) AND fecha <= CAST(:end_date AS DATE)
        """), {"start_date": start_date, "end_date": end_date})

        df_load.to_sql('fact_logistica_autoventa', schema='dwh', con=conn, if_exists='append', index=False,
                       method='multi', chunksize=5000)

    logger.info("¡ETL de Logística de Autoventa completado con éxito!")


@flow(name="Alper: Logistica Autoventa Backfill")
def flow_logistica_autoventa_backfill(start_date: str = "2026-10-01", end_date: str = "2026-10-31"):
    upsert_logistica_autoventa(start_date=start_date, end_date=end_date)


if __name__ == "__main__":
    start = sys.argv[1] if len(sys.argv) > 1 else "2025-01-01"
    end = sys.argv[2] if len(sys.argv) > 2 else "2026-10-31"
    flow_logistica_autoventa_backfill(start, end)