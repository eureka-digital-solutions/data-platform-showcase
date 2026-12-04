"""
Flow Prefect: Sincronización SCD Tipo 2 para Dimensión Clientes de Distribuciones Alper
Issue: GH#1 / GH#2
Especificación Canónica: docs/specs/SPEC-ALPER-SCD2-CLIENTES-v1.md
"""

import os
import sys
import hashlib
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, List, Tuple
from dotenv import load_dotenv, find_dotenv
import psycopg2
from psycopg2.extras import RealDictCursor, execute_values
from prefect import flow, task, get_run_logger

load_dotenv(find_dotenv())


def get_dwh_connection():
    """Conecta al Data Warehouse objetivo (Producción por defecto o Dev según variables de entorno)."""
    host = os.getenv("DWH_HOST") or os.getenv("PG_HOST") or os.getenv("PG_PROD_HOST") or "100.119.64.12"
    port = int(os.getenv("DWH_PORT", os.getenv("PG_PORT", "5432")))
    user = os.getenv("DWH_USER", os.getenv("PG_USER", "postgres"))
    password = os.getenv("DWH_PASSWORD") or os.getenv("PG_PASSWORD") or os.getenv("PG_PROD_PASSWORD") or "3lgalan*"
    dbname = os.getenv("DWH_DB", os.getenv("PG_DB", "dwh_galanalper"))

    return psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname,
        connect_timeout=15,
        options="-c statement_timeout=60000"
    )


def compute_hash_diff(
    clientealmacen: str,
    clienterutaid: Any,
    preciolistaid: Any,
    clientecategoriaid: Any,
    clienteestado: str,
    frecuencia_visita: str,
    frecuencia_mensual: Any,
) -> str:
    """Calcula SHA-256 de los atributos mutables vigilados bajo SCD2."""
    almacen_str = (clientealmacen or "").strip()
    ruta_str = str(clienterutaid) if clienterutaid is not None else ""
    precio_str = (str(preciolistaid) if preciolistaid is not None else "").strip()
    cat_str = str(clientecategoriaid) if clientecategoriaid is not None else ""
    estado_str = (str(clienteestado) if clienteestado is not None else "").strip()
    frec_visita_str = (str(frecuencia_visita) if frecuencia_visita is not None else "").strip()
    try:
        frec_mensual_str = f"{float(frecuencia_mensual):.2f}" if frecuencia_mensual is not None else ""
    except (ValueError, TypeError):
        frec_mensual_str = ""

    payload = f"{almacen_str}|{ruta_str}|{precio_str}|{cat_str}|{estado_str}|{frec_visita_str}|{frec_mensual_str}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


@task(name="Extraer Snapshot Maestro de Clientes")
def extract_source_clients() -> List[Dict[str, Any]]:
    """Extrae los clientes desde dwh.cliente enriquecidos con datos de ERP y vw_dimruta (1:1)."""
    conn = get_dwh_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            sql = """
            SELECT 
                c.clienteid,
                c.clienteterceroid,
                c.clientealmacen,
                TRIM(t.nit) AS clientenit,
                c.clienterutaid,
                TRIM(c.preciolistaid) AS preciolistaid,
                c.clientecategoriaid,
                CASE 
                    WHEN ac.clienteestado = '1' THEN '1'
                    ELSE '0'
                END AS clienteestado,
                CASE 
                    WHEN ac.clienteestado = '1' 
                     AND UPPER(COALESCE(r.rutanombre, '')) NOT LIKE '%INACTIVO%' 
                     AND COALESCE(r.prefijoruta, '') <> 'INA' 
                    THEN TRUE 
                    ELSE FALSE 
                END AS es_activo,
                COALESCE(NULLIF(TRIM(e5.extdatavalue), ''), 'Todos dias/Operaciones') AS frecuencia_visita,
                NULLIF(TRIM(e6.extdatavalue), '')::numeric(10,2) AS frecuencia_mensual,
                COALESCE(c.clienteupdated, c.fecha_insercion, TIMESTAMP '2020-01-01 00:00:00') AS primera_fecha_actividad
            FROM dwh.cliente c
            LEFT JOIN arcoerp_alpererp.terceros t ON t.terceroid = c.clienteterceroid
            LEFT JOIN arcoerp_alpererp.cliente ac ON ac.clienteid = c.clienteid
            LEFT JOIN dwh.vw_dimruta r ON r.rutaid = c.clienterutaid
            LEFT JOIN arcoerp_alpererp.extdata e5 ON e5.extdatatabla = 'Cliente' AND e5.extfieldid = 5 AND e5.extdatatablapk = c.clienteid::text
            LEFT JOIN arcoerp_alpererp.extdata e6 ON e6.extdatatabla = 'Cliente' AND e6.extfieldid = 6 AND e6.extdatatablapk = c.clienteid::text
            ORDER BY c.clienteid;
            """
            cur.execute(sql)
            rows = cur.fetchall()
            return [dict(r) for r in rows]
    finally:
        conn.close()


@task(name="Extraer Estado Vigente SCD2")
def extract_active_scd2_clients() -> Dict[int, Dict[str, Any]]:
    """Lee el estado actual de clientes vigentes en dwh.dim_cliente_scd2."""
    conn = get_dwh_connection()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            sql = """
            SELECT sk_cliente, clienteid, hash_diff, fecha_inicio_vigencia, fecha_fin_vigencia
            FROM dwh.dim_cliente_scd2
            WHERE es_vigente = TRUE;
            """
            cur.execute(sql)
            rows = cur.fetchall()
            return {r["clienteid"]: dict(r) for r in rows}
    finally:
        conn.close()


@task(name="Aplicar Delta e Insertar/Cerrar SCD2")
def apply_scd2_sync(source_rows: List[Dict[str, Any]], active_scd2: Dict[int, Dict[str, Any]]) -> Dict[str, int]:
    """Aplica la lógica determinista SCD2 con corte temporal atómico."""
    conn = get_dwh_connection()
    stats = {"inserted_new": 0, "version_closed": 0, "unchanged": 0}
    current_ts = datetime.now().replace(microsecond=0)
    end_of_time = datetime(9999, 12, 31, 23, 59, 59)

    rows_to_insert_new: List[Tuple] = []
    versions_to_close: List[Tuple[datetime, int]] = []
    rows_to_insert_version: List[Tuple] = []

    for src in source_rows:
        cid = src["clienteid"]
        hdiff = compute_hash_diff(
            clientealmacen=src["clientealmacen"],
            clienterutaid=src["clienterutaid"],
            preciolistaid=src["preciolistaid"],
            clientecategoriaid=src["clientecategoriaid"],
            clienteestado=src["clienteestado"],
            frecuencia_visita=src["frecuencia_visita"],
            frecuencia_mensual=src["frecuencia_mensual"],
        )

        if cid not in active_scd2:
            ini_ts = src["primera_fecha_actividad"] or datetime(2020, 1, 1, 0, 0, 0)
            rows_to_insert_new.append((
                cid,
                src["clienteterceroid"],
                src["clientealmacen"],
                src["clientenit"],
                src["clienterutaid"],
                src["preciolistaid"],
                src["clientecategoriaid"],
                src["clienteestado"],
                src["es_activo"],
                src["frecuencia_visita"],
                src["frecuencia_mensual"],
                hdiff,
                ini_ts,
                end_of_time,
                True
            ))
            stats["inserted_new"] += 1
        else:
            current_active = active_scd2[cid]
            if current_active["hash_diff"] != hdiff:
                sk_to_close = current_active["sk_cliente"]
                prev_inicio = current_active["fecha_inicio_vigencia"]
                corte_ts = current_ts
                if corte_ts <= prev_inicio:
                    corte_ts = prev_inicio + timedelta(seconds=1)

                versions_to_close.append((corte_ts, sk_to_close))
                rows_to_insert_version.append((
                    cid,
                    src["clienteterceroid"],
                    src["clientealmacen"],
                    src["clientenit"],
                    src["clienterutaid"],
                    src["preciolistaid"],
                    src["clientecategoriaid"],
                    src["clienteestado"],
                    src["es_activo"],
                    src["frecuencia_visita"],
                    src["frecuencia_mensual"],
                    hdiff,
                    corte_ts,
                    end_of_time,
                    True
                ))
                stats["version_closed"] += 1
            else:
                stats["unchanged"] += 1

    try:
        with conn:
            with conn.cursor() as cur:
                if versions_to_close:
                    cur.executemany("""
                        UPDATE dwh.dim_cliente_scd2
                        SET es_vigente = FALSE,
                            fecha_fin_vigencia = %s
                        WHERE sk_cliente = %s;
                    """, versions_to_close)

                all_inserts = rows_to_insert_new + rows_to_insert_version
                if all_inserts:
                    insert_sql = """
                    INSERT INTO dwh.dim_cliente_scd2 (
                        clienteid, clienteterceroid, clientealmacen, clientenit,
                        clienterutaid, preciolistaid, clientecategoriaid, clienteestado,
                        es_activo, frecuencia_visita, frecuencia_mensual, hash_diff,
                        fecha_inicio_vigencia, fecha_fin_vigencia, es_vigente
                    ) VALUES %s;
                    """
                    execute_values(cur, insert_sql, all_inserts, page_size=1000)
    finally:
        conn.close()

    return stats


@flow(name="flow_alper_sync_dim_cliente_scd2", log_prints=True)
def flow_alper_sync_dim_cliente_scd2():
    """Flujo principal de sincronización SCD2 para dimensión clientes Alper."""
    logger = None
    try:
        logger = get_run_logger()
    except Exception:
        pass

    log_msg = lambda msg: logger.info(msg) if logger else print(f"[INFO] {msg}")

    log_msg("Iniciando sincronización SCD2 de Clientes Alper...")
    sources = extract_source_clients()
    log_msg(f"Clientes extraídos del maestro origen: {len(sources)}")

    active_scd2 = extract_active_scd2_clients()
    log_msg(f"Clientes vigentes actualmente en SCD2: {len(active_scd2)}")

    stats = apply_scd2_sync(sources, active_scd2)
    log_msg(f"Sincronización finalizada exitosamente: {stats}")
    return stats


if __name__ == "__main__":
    res = flow_alper_sync_dim_cliente_scd2()
    print("Resultado de ejecución:", res)
