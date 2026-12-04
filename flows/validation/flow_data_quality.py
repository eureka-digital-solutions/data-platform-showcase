import pandas as pd
from sqlalchemy import text
from prefect import flow, task
from prefect_sqlalchemy import SqlAlchemyConnector

# --- Mapeo de Blocks ---
BLOCK_DWH = "dwh-postgres-pool"
BLOCK_ALPER = "source-alper-mssql"
BLOCK_GALAN = "source-galan-mssql"
BLOCK_GALAN_TEST = "source-galan-prueba-mssql"


@task(name="Obtener Configuración")
def get_monitored_tables():
    # Usamos el esquema dwh_params
    try:
        block = SqlAlchemyConnector.load(BLOCK_DWH)
        engine_pg = block.get_engine()
    except ValueError:
        raise ValueError(f"❌ Error: Bloque '{BLOCK_DWH}' no encontrado.")

    # Leemos la nueva estructura incluyendo tabla_maestra y check_sum_field
    query = """
        SELECT nombre, esquema_destino, field_ins_hr, origen, check_sum_field, tabla_maestra
        FROM dwh_params.config_fuentes 
        WHERE orden_ejecucion > 0
    """
    with engine_pg.connect() as conn:
        df = pd.read_sql(query, conn)
    return df


@task(name="Auditar Tabla")
def audit_table(row):
    table_name = row['nombre']
    schema_dest = row['esquema_destino']
    date_col = row['field_ins_hr']
    company = row['origen']
    sum_col = row['check_sum_field']
    parent_table = row['tabla_maestra']  # Nuevo campo clave

    # 1. Definir Origen
    block_name_src = ""
    if company == 'ALPER':
        block_name_src = BLOCK_ALPER
    elif company == 'GALAN':
        block_name_src = BLOCK_GALAN
    elif company == 'GALANPRUEBA':
        block_name_src = BLOCK_GALAN_TEST
    else:
        return None

    try:
        block_src = SqlAlchemyConnector.load(block_name_src)
        block_tgt = SqlAlchemyConnector.load(BLOCK_DWH)
        engine_source = block_src.get_engine()
        engine_target = block_tgt.get_engine()
    except Exception as e:
        print(f"❌ Error Blocks: {e}")
        return None

    # 2. LÓGICA DE CONSTRUCCIÓN DE QUERY (Matriz de Decisión)

    # A. Fecha (Frescura)
    # Solo validamos fecha si el campo existe Y NO es una tabla hija.
    # Si es hija, la fecha está en el padre, y el padre se valida por separado.
    if date_col and date_col.strip() and (parent_table is None or parent_table.strip() == ""):
        sql_max_date = f"MAX({date_col})"
    else:
        # Si no hay campo fecha O es tabla hija (evita error "column invalid"), devolvemos NULL
        sql_max_date = "NULL"

    # B. Suma (Financiero)
    if sum_col and sum_col.strip():
        sql_sum = f"COALESCE(SUM({sum_col}), 0)"
    else:
        sql_sum = "0"

    # C. Queries Finales
    q_src = text(f"SELECT COUNT(*) as cnt, {sql_max_date} as max_dt, {sql_sum} as total_amt FROM {table_name}")
    q_tgt = text(
        f"SELECT COUNT(*) as cnt, {sql_max_date} as max_dt, {sql_sum} as total_amt FROM {schema_dest}.{table_name.lower()}")

    metrics = {
        "empresa": company, "tabla": table_name, "estado": "OK", "mensaje": "Correcto"
    }

    try:
        with engine_source.connect() as conn:
            res_src = conn.execute(q_src).fetchone()
            metrics['filas_origen'] = res_src[0]
            metrics['max_fecha_origen'] = res_src[1]
            metrics['suma_origen'] = float(res_src[2] or 0)

        with engine_target.connect() as conn:
            res_tgt = conn.execute(q_tgt).fetchone()
            metrics['filas_destino'] = res_tgt[0]
            metrics['max_fecha_destino'] = res_tgt[1]
            metrics['suma_destino'] = float(res_tgt[2] or 0)

        # Cálculos
        metrics['diff_filas'] = metrics['filas_origen'] - metrics['filas_destino']
        metrics['diff_suma'] = round(metrics['suma_origen'] - metrics['suma_destino'], 2)

        diff_mins = 0
        if metrics['max_fecha_origen'] and metrics['max_fecha_destino']:
            delta = metrics['max_fecha_origen'] - metrics['max_fecha_destino']
            diff_mins = int(delta.total_seconds() / 60)
        metrics['diff_minutos'] = diff_mins

        # Semáforo
        if abs(metrics['diff_suma']) > 1.00:
            metrics['estado'] = "ERROR"
            metrics['mensaje'] = f"Descuadre: ${metrics['diff_suma']}"
        elif metrics['diff_filas'] != 0:
            metrics['estado'] = "ERROR"
            metrics['mensaje'] = f"Faltan {metrics['diff_filas']} filas"
        elif abs(diff_mins) > 150:
            metrics['estado'] = "WARNING"
            metrics['mensaje'] = f"Retraso: {diff_mins} min"

    except Exception as e:
        metrics['estado'] = "CRITICAL"
        metrics['mensaje'] = str(e)[0:200]
        # Defaults para evitar fallos al guardar
        for k in ['filas_origen', 'filas_destino', 'diff_filas', 'suma_origen', 'suma_destino', 'diff_suma',
                  'diff_minutos']:
            if k not in metrics: metrics[k] = 0
        metrics['max_fecha_origen'] = None;
        metrics['max_fecha_destino'] = None

    return metrics


@task(name="Guardar Resultados")
def save_logs(results):
    if not results: return
    df_logs = pd.DataFrame(results)
    block = SqlAlchemyConnector.load(BLOCK_DWH)
    engine_pg = block.get_engine()
    with engine_pg.connect() as conn:
        df_logs.to_sql('data_quality_logs', conn, schema='dwh_params', if_exists='append', index=False)
    print(f"✅ Guardados {len(results)} registros.")


@flow(name="Auditor de Calidad")
def flow_data_quality_check():
    print("🕵️ Iniciando Auditoría Inteligente...")
    try:
        df_config = get_monitored_tables()
        results = []
        for _, row in df_config.iterrows():
            res = audit_table(row)
            if res: results.append(res)
        save_logs(results)
    except Exception as e:
        print(f"🔥 Error General: {e}")


if __name__ == "__main__":
    flow_data_quality_check()