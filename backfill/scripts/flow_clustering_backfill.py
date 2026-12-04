import os
import logging
import pandas as pd
import numpy as np
from datetime import datetime
from dotenv import load_dotenv, find_dotenv
from sqlalchemy import create_engine, text
from sklearn.preprocessing import StandardScaler
from sklearn.cluster import KMeans

# Configurar logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def get_db_engine():
    env_path = find_dotenv()
    if env_path:
        load_dotenv(env_path)
    else:
        load_dotenv()

    pg_host = os.getenv("PG_HOST") or os.getenv("PG_PROD_HOST") or "100.119.64.12"
    pg_pwd = os.getenv("PG_PROD_PASSWORD") or os.getenv("PG_PASSWORD") or os.getenv("DB_PASSWORD") or "3lgalan*"
    return create_engine(f"postgresql+psycopg2://postgres:{pg_pwd}@{pg_host}:5432/dwh_galanalper")


def extract_month_data(engine, start_date, end_date):
    logger.info(f"Extrayendo datos de {start_date} a {end_date} (Autoventa en Calle)...")

    with engine.connect() as conn:
        # BASE LIMPIA: Clientes activos en rutas comerciales de calle (R01 a R13), sin Averías ni Contados
        q_base = text("""
            SELECT 
                c.clienteid, 
                c.clientealmacen AS nombre_cliente, 
                r.ruta, 
                r.centrocostosprefijo AS centro_costos
            FROM dwh.vw_dimalmacen c
            JOIN dwh.vw_dimruta r ON c.clienterutaid = r.rutaid
            WHERE c.es_activo = true 
              AND r.ruta ~ '^Ruta '
              AND c.clientealmacen !~* 'AVERI'
              AND c.mix_almacen_tercero !~* 'AVERI'
              AND c.clientealmacen !~* 'CONTAD'
              AND c.mix_almacen_tercero !~* 'CONTAD'
        """)
        df_base = pd.read_sql(q_base, conn)

        # Ventas Brutas
        q_ventas = text(f"""
            SELECT f.clienteid, SUM(fd."Total") AS total_ventas
            FROM dwh.vw_facturadetalle fd
            JOIN dwh.factura f ON fd.facturaid = f.facturaid AND fd.origen = f.origen
            WHERE f.facturaestado = '0' 
              AND f.facturafecha >= '{start_date}' 
              AND f.facturafecha < '{end_date}'
            GROUP BY f.clienteid
        """)
        df_ventas = pd.read_sql(q_ventas, conn)

        # Notas Crédito (Con Factura)
        q_nc = text(f"""
            SELECT clienteid, SUM("Total") AS total_nc_flat
            FROM dwh.vw_notacreddetalle_flat
            WHERE fecha_filtro >= '{start_date}' AND fecha_filtro < '{end_date}'
            GROUP BY clienteid
        """)
        df_nc_flat = pd.read_sql(q_nc, conn)

        # Notas Crédito (Sin Factura)
        q_nc_sf = text(f"""
            SELECT clienteid, SUM("Total") AS total_nc_sin_factura
            FROM dwh.vw_notacreddetalle_sin_factura_flat
            WHERE fecha_filtro >= '{start_date}' AND fecha_filtro < '{end_date}'
            GROUP BY clienteid
        """)
        df_nc_sf = pd.read_sql(q_nc_sf, conn)

        # Visitas Totales en Calle (VENTA + SIN VENTA)
        q_visitas_totales = text(f"""
            SELECT clienteid, COUNT(DISTINCT fecha) AS visitas_totales
            FROM dwh.vw_visitas_detalle
            WHERE fecha >= '{start_date}' 
              AND fecha < '{end_date}'
            GROUP BY clienteid
        """)
        df_visitas_totales = pd.read_sql(q_visitas_totales, conn)

        # Visitas Efectivas en Calle (tipo_visita = 'VENTA')
        q_visitas = text(f"""
            SELECT clienteid, COUNT(DISTINCT fecha) AS visitas_efectivas
            FROM dwh.vw_visitas_detalle
            WHERE tipo_visita = 'VENTA' 
              AND fecha >= '{start_date}' 
              AND fecha < '{end_date}'
            GROUP BY clienteid
        """)
        df_visitas = pd.read_sql(q_visitas, conn)

    # Integración con Left Join para conservar a toda la cartera activa
    df = df_base.merge(df_ventas, on='clienteid', how='left')
    df = df.merge(df_nc_flat, on='clienteid', how='left')
    df = df.merge(df_nc_sf, on='clienteid', how='left')
    df = df.merge(df_visitas_totales, on='clienteid', how='left')
    df = df.merge(df_visitas, on='clienteid', how='left')

    df.fillna(0, inplace=True)
    df['total_notas_credito'] = df['total_nc_flat'] + df['total_nc_sin_factura']
    df['ventas_netas'] = df['total_ventas'] - df['total_notas_credito']
    df['ticket_promedio'] = np.where(df['visitas_efectivas'] > 0, df['ventas_netas'] / df['visitas_efectivas'], 0)

    df.rename(columns={'total_ventas': 'ventas_brutas'}, inplace=True)
    return df


def apply_kmeans_clustering(df):
    logger.info("Aplicando K-Means 2D y segmentación desacoplada (Autoventa Calle)...")

    # 1. Separación rigurosa de las 4 cohortes operativas
    cond_vta = df['ventas_netas'] > 0
    cond_vis_totales = df['visitas_totales'] > 0
    cond_vis_efectivas = df['visitas_efectivas'] > 0

    df_activos = df[cond_vis_efectivas & cond_vta].copy()       # Candidatos K-Means (1 al 4)
    df_vta_sin_vis = df[~cond_vis_efectivas & cond_vta].copy()  # Venta directa / sin visita comercial (5)
    df_vis_sin_vta = df[cond_vis_totales & ~cond_vta].copy()    # Visitados sin compra (6: visitas en calle pero ventas_netas <= 0)
    df_inactivos = df[~cond_vis_totales & ~cond_vta].copy()      # Sin Venta en el Mes (7: cartera inactiva, visitas_totales = 0 y ventas <= 0)

    resultados = []

    # 2. Asignación de identidades a cohortes no clusterizadas
    if not df_vta_sin_vis.empty:
        df_vta_sin_vis['cluster_id'] = -1
        df_vta_sin_vis['segmento_comercial'] = 'Venta Directa / Sin Visita'
        df_vta_sin_vis['orden_segmento'] = 5
        resultados.append(df_vta_sin_vis)

    if not df_vis_sin_vta.empty:
        df_vis_sin_vta['cluster_id'] = -2
        df_vis_sin_vta['segmento_comercial'] = 'Visitado Sin Compra'
        df_vis_sin_vta['orden_segmento'] = 6
        resultados.append(df_vis_sin_vta)

    if not df_inactivos.empty:
        df_inactivos['cluster_id'] = -3
        df_inactivos['segmento_comercial'] = 'Sin Venta en el Mes'
        df_inactivos['orden_segmento'] = 7
        resultados.append(df_inactivos)

    # 3. K-Means 2D Global para Activos Plenos de Calle
    if len(df_activos) >= 4:
        X = df_activos[['visitas_efectivas', 'ventas_netas']].copy()
        X['log_ventas'] = np.log1p(X['ventas_netas'])

        scaler = StandardScaler()
        X_scaled = scaler.fit_transform(X[['visitas_efectivas', 'log_ventas']])

        kmeans = KMeans(n_clusters=4, random_state=42, n_init=10)
        df_activos['cluster_id'] = kmeans.fit_predict(X_scaled)

        # 4. Asignación lógica de nombres por perfil
        stats = df_activos.groupby('cluster_id').agg(
            ventas=('ventas_netas', 'mean'),
            visitas=('visitas_efectivas', 'mean')
        ).reset_index().sort_values('ventas', ascending=False)

        top2_ids = stats.iloc[0:2]['cluster_id'].tolist()
        bottom2_ids = stats.iloc[2:4]['cluster_id'].tolist()

        top2_stats = stats[stats['cluster_id'].isin(top2_ids)].sort_values('visitas', ascending=False)
        estrella_id = top2_stats.iloc[0]['cluster_id']
        rentable_id = top2_stats.iloc[1]['cluster_id']

        bottom2_stats = stats[stats['cluster_id'].isin(bottom2_ids)].sort_values('visitas', ascending=False)
        fuga_id = bottom2_stats.iloc[0]['cluster_id']
        micro_id = bottom2_stats.iloc[1]['cluster_id']

        mapping = {
            estrella_id: 'Clientes Estratégicos',
            rentable_id: 'Clientes Eficientes',
            fuga_id: 'Clientes en Desarrollo',
            micro_id: 'Clientes Ocasionales'
        }
        order_mapping = {estrella_id: 1, rentable_id: 2, fuga_id: 3, micro_id: 4}

        df_activos['segmento_comercial'] = df_activos['cluster_id'].map(mapping)
        df_activos['orden_segmento'] = df_activos['cluster_id'].map(order_mapping)
        resultados.append(df_activos)
    else:
        logger.warning("No hay suficientes clientes activos de calle para formar 4 clusters.")

    return pd.concat(resultados, ignore_index=True)


def upsert_to_dwh(df, engine, periodo_date):
    logger.info(f"Haciendo UPSERT en el DWH para el periodo {periodo_date}...")
    df['periodo'] = periodo_date
    temp_table = "temp_clustering_mensual"

    df.to_sql(temp_table, engine, schema='dwh', if_exists='replace', index=False)

    upsert_query = f"""
        INSERT INTO dwh.fact_cliente_clustering_mensual (
            periodo, clienteid, nombre_cliente, centro_costos, ruta, ventas_brutas, 
            total_notas_credito, ventas_netas, visitas_efectivas, 
            ticket_promedio, cluster_id, segmento_comercial, orden_segmento
        )
        SELECT 
            periodo, clienteid, nombre_cliente, centro_costos, ruta, ventas_brutas, 
            total_notas_credito, ventas_netas, visitas_efectivas, 
            ticket_promedio, cluster_id, segmento_comercial, orden_segmento
        FROM dwh.{temp_table}
        ON CONFLICT (periodo, clienteid) DO UPDATE SET
            nombre_cliente = EXCLUDED.nombre_cliente,
            centro_costos = EXCLUDED.centro_costos,
            ruta = EXCLUDED.ruta,
            ventas_brutas = EXCLUDED.ventas_brutas,
            total_notas_credito = EXCLUDED.total_notas_credito,
            ventas_netas = EXCLUDED.ventas_netas,
            visitas_efectivas = EXCLUDED.visitas_efectivas,
            ticket_promedio = EXCLUDED.ticket_promedio,
            cluster_id = EXCLUDED.cluster_id,
            segmento_comercial = EXCLUDED.segmento_comercial,
            orden_segmento = EXCLUDED.orden_segmento,
            fecha_calculo = CURRENT_TIMESTAMP;
    """
    with engine.begin() as conn:
        conn.execute(text(upsert_query))
        conn.execute(text(f"DROP TABLE dwh.{temp_table}"))
    logger.info("Inserción completada con éxito.")


def main():
    engine = get_db_engine()

    logger.info("🧹 TRUNCANDO LA TABLA FINAL PARA RECONSTRUCCIÓN 100%...")
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE dwh.fact_cliente_clustering_mensual;"))
    logger.info("Tabla truncada. Iniciando reconstrucción mensual...")

    meses_backfill = pd.date_range(start='2026-01-01', end='2026-10-01', freq='MS')

    for start_date_ts in meses_backfill:
        start_date = start_date_ts.strftime('%Y-%m-%d')
        end_date = (start_date_ts + pd.DateOffset(months=1)).strftime('%Y-%m-%d')

        logger.info(f"\n=======================================================\n"
                    f"=== INICIANDO BACKFILL PARA EL PERIODO: {start_date} ===\n"
                    f"=======================================================")

        df = extract_month_data(engine, start_date, end_date)

        if not df.empty:
            df_clustered = apply_kmeans_clustering(df)

            # TABLA DE VALIDACIÓN EN CONSOLA (RESUMEN POR CATEGORÍA)
            resumen = df_clustered.groupby(['orden_segmento', 'segmento_comercial']).agg(
                clientes=('clienteid', 'count'),
                visitas=('visitas_efectivas', 'sum'),
                ventas=('ventas_netas', 'sum'),
                ticket_prom=('ticket_promedio', 'mean')
            ).reset_index().sort_values('orden_segmento')
            total_vta = df_clustered['ventas_netas'].sum()
            resumen['%_ingreso'] = (resumen['ventas'] / total_vta * 100) if total_vta > 0 else 0

            logger.info(f"\n📊 VALIDACIÓN RESUMEN POR CATEGORÍA ({start_date}):\n"
                        f"{resumen.to_string(index=False)}")

            upsert_to_dwh(df_clustered, engine, start_date_ts.date())
            logger.info(f"OK: {len(df_clustered)} clientes procesados para {start_date}.")
        else:
            logger.warning(f"No hubo datos en el periodo {start_date}.")

    logger.info("\n🎉 PROCESO DE BACKFILL MASIVO TERMINADO CON ÉXITO.")


if __name__ == "__main__":
    main()
