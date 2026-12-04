import pandas as pd
import os
from prefect import flow, task, get_run_logger
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential
from sqlalchemy import text
from datetime import datetime, timedelta

from flows.custom_logic.accounting_tasks import refresh_accounting_view
from src.extraction.database import get_dwh_engine

from dotenv import load_dotenv

load_dotenv()

# --- CONFIGURACIÓN ---
CLIENT_ID = os.getenv("SP_CLIENT_ID")
CLIENT_SECRET = os.getenv("SP_CLIENT_SECRET")
SITE_URL = os.getenv("SP_SITE_URL")
LIST_NAME = "Audit_Log_Entries"


@task(name="Obtener Última Fecha Sync")
def get_last_sync_date():
    engine = get_dwh_engine()
    logger = get_run_logger()

    query = text("SELECT MAX(fecha_registro) FROM dwh_galan.audit_log_entries")

    with engine.connect() as conn:
        last_date = conn.execute(query).scalar()

    if last_date:
        safe_date = last_date - timedelta(minutes=5)
        logger.info(f"🔄 Última fecha en DB: {last_date}. Solicitando desde: {safe_date}")
        return safe_date
    else:
        logger.info("🧊 Tabla vacía o primer uso. Se realizará Carga Inicial (Top 5000).")
        return None


@task(name="Extraer Logs SharePoint (Incremental)")
def extract_sharepoint_data(last_sync_date: datetime = None):
    logger = get_run_logger()
    logger.info(f"🔌 Conectando a SharePoint: {LIST_NAME} ...")

    try:
        ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))
        sp_list = ctx.web.lists.get_by_title(LIST_NAME)

        LOOKUP_INTERNAL_NAME = "Pucid_Seleccion"
        TARGET_FIELD_IN_MASTER = "pucid_pucnombre"

        # --- NUEVO: Mapeo del campo de inconsistencia ---
        col_map = {
            "ID": "id_sharepoint",
            "Created": "fecha_registro",
            LOOKUP_INTERNAL_NAME: "pucid",
            "Periodo_Objetivo": "periodo_objetivo",
            "Valor_Auditado_Manual": "valor_auditado_manual",
            "Justificacion": "justificacion",
            "Auditarconinconsistencia": "auditoria_con_inconsistencia"
        }

        query = sp_list.get_items()

        if last_sync_date:
            iso_date = last_sync_date.strftime("%Y-%m-%dT%H:%M:%SZ")
            query = query.filter(f"Created gt datetime'{iso_date}'")
        else:
            query = query.top(5000)

        select_fields = []
        for field in col_map.keys():
            if field == LOOKUP_INTERNAL_NAME:
                select_fields.append(f"{LOOKUP_INTERNAL_NAME}/Title")
                select_fields.append(f"{LOOKUP_INTERNAL_NAME}/Id")
                select_fields.append(f"{LOOKUP_INTERNAL_NAME}/{TARGET_FIELD_IN_MASTER}")
            else:
                select_fields.append(field)

        query = query.select(select_fields).expand([LOOKUP_INTERNAL_NAME])

        ctx.load(query)
        ctx.execute_query()

        data = [item.properties for item in query]
        df = pd.DataFrame(data)

        if df.empty:
            logger.info("✅ No hay registros nuevos en SharePoint.")
            return None

        def extract_lookup_value(val):
            if isinstance(val, dict):
                raw_val = val.get(TARGET_FIELD_IN_MASTER) or val.get('Title')
                if raw_val:
                    return str(raw_val).split('-')[0].strip()
            return None

        if LOOKUP_INTERNAL_NAME in df.columns:
            df[LOOKUP_INTERNAL_NAME] = df[LOOKUP_INTERNAL_NAME].apply(extract_lookup_value)

        df = df.rename(columns=col_map)

        df['periodo_objetivo'] = pd.to_datetime(df['periodo_objetivo'], errors='coerce')
        df = df.dropna(subset=['periodo_objetivo'])
        df['periodo_objetivo'] = df['periodo_objetivo'].dt.strftime('%Y%m')

        df['id_sharepoint'] = pd.to_numeric(df['id_sharepoint'], errors='coerce')
        df['valor_auditado_manual'] = pd.to_numeric(df['valor_auditado_manual'], errors='coerce').fillna(0)
        df['fecha_registro'] = pd.to_datetime(df['fecha_registro'])

        # --- NUEVO: Casteo seguro del booleano ---
        df['auditoria_con_inconsistencia'] = df['auditoria_con_inconsistencia'].fillna(False).astype(bool)

        df['pucid'] = df['pucid'].astype(str).str.strip().replace({'None': '', 'nan': ''})
        df['justificacion'] = df['justificacion'].fillna("Sin justificación")

        logger.info(f"📦 Extraídas {len(df)} filas nuevas.")
        return df

    except Exception as e:
        raise RuntimeError(f"Error extrayendo SharePoint: {e}")


@task(name="Cargar Logs Postgres")
def load_audit_logs(df: pd.DataFrame) -> int:
    if df is None or df.empty:
        return 0

    logger = get_run_logger()
    engine = get_dwh_engine()
    count = 0

    with engine.connect() as conn:
        # --- NUEVO: Agregado auditoria_con_inconsistencia al INSERT ---
        insert_query = text("""
            INSERT INTO dwh_galan.audit_log_entries 
            (id_sharepoint, pucid, periodo_objetivo, valor_auditado_manual, justificacion, fecha_registro, auditoria_con_inconsistencia, fecha_sync)
            VALUES (:id_sp, :puc, :per, :val_man, :just, :fec_reg, :inc, NOW())
            ON CONFLICT (id_sharepoint) DO NOTHING;
        """)

        for _, row in df.iterrows():
            res = conn.execute(insert_query, {
                "id_sp": row['id_sharepoint'],
                "puc": row['pucid'],
                "per": row['periodo_objetivo'],
                "val_man": row['valor_auditado_manual'],
                "just": row['justificacion'],
                "fec_reg": row['fecha_registro'],
                "inc": row['auditoria_con_inconsistencia']  # <--- Parámetro nuevo
            })
            count += res.rowcount
        conn.commit()

    logger.info(f"✅ Sincronizados: {count} registros realmente nuevos.")
    return count


@flow(name="Sync SharePoint: Audit Logs")
def flow_sync_audit_logs():
    last_date = get_last_sync_date()
    df = extract_sharepoint_data(last_date)

    inserted_count = load_audit_logs(df)

    if inserted_count > 0:
        refresh_accounting_view()
    else:
        get_run_logger().info("💤 Sin nuevos registros de auditoría. Se omite el refresh de la vista.")


if __name__ == "__main__":
    flow_sync_audit_logs()