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
LIST_NAME = "MaestroCuentas"


@task(name="Obtener Última Fecha Maestro")
def get_last_maestro_sync_date():
    """
    Consulta cuándo fue la última vez que actualizamos alguna cuenta en la DB.
    """
    engine = get_dwh_engine()
    logger = get_run_logger()

    # Buscamos la fecha de sincronización más reciente en la tabla maestra
    query = text("SELECT MAX(fecha_sync) FROM dwh_galan.maestro_cuentas_auditadas")

    with engine.connect() as conn:
        last_date = conn.execute(query).scalar()

    if last_date:
        # Restamos 5 minutos de seguridad para evitar perder cambios en el límite
        safe_date = last_date - timedelta(minutes=5)
        logger.info(f"🔄 Última Sync Maestro: {last_date}. Buscando cambios desde: {safe_date}")
        return safe_date
    else:
        logger.info("🧊 Tabla maestra vacía. Se realizará Carga Total.")
        return None


@task(name="Extraer Maestro SharePoint")
def extract_maestro_data(last_sync_date: datetime = None):
    logger = get_run_logger()
    logger.info(f"🔌 Conectando a Maestro: {LIST_NAME} ...")

    try:
        ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))
        sp_list = ctx.web.lists.get_by_title(LIST_NAME)

        # Campos a seleccionar (Agregamos 'Modified' para traza)
        fields = ["Title", "field_1", "field_10", "Auditoria_Periodicidad",
                  "Auditoria_Mes_Inicio", "field_8", "Observaciones", "Modified"]

        query = sp_list.get_items().select(fields)

        # --- LÓGICA INCREMENTAL ---
        if last_sync_date:
            # Filtramos solo items modificados recientemente en SharePoint
            iso_date = last_sync_date.strftime("%Y-%m-%dT%H:%M:%SZ")
            query = query.filter(f"Modified gt datetime'{iso_date}'")
            logger.info(f"🔎 Buscando cuentas modificadas después de: {iso_date}")
        else:
            # Si es carga inicial
            query = query.top(5000)

        ctx.load(query)
        ctx.execute_query()

        data = [item.properties for item in query]
        df = pd.DataFrame(data)

        if df.empty:
            logger.info("✅ No se detectaron cambios en el Maestro de Cuentas.")
            return None

        # Renombrar
        df = df.rename(columns={
            "Title": "pucid",
            "field_1": "nombre_cuenta",
            "field_10": "responsable",
            "Auditoria_Periodicidad": "auditoria_periodicidad",
            "Auditoria_Mes_Inicio": "auditoria_mes_inicio",
            "field_8": "flag_activo_sp",
            "Observaciones": "observaciones"
        })

        # Conversiones
        df['auditoria_periodicidad'] = pd.to_numeric(df['auditoria_periodicidad'], errors='coerce')
        df['auditoria_mes_inicio'] = pd.to_numeric(df['auditoria_mes_inicio'], errors='coerce')
        df['auditoria_activa'] = df['flag_activo_sp'].astype(str).str.strip().str.lower() == 'si'
        df['responsable'] = df['responsable'].fillna("Sin Asignar")
        df['observaciones'] = df['observaciones'].fillna("")

        # Filtro de seguridad
        df = df[df['auditoria_periodicidad'] > 0]

        logger.info(f"📦 Se encontraron {len(df)} cuentas para actualizar.")
        return df

    except Exception as e:
        raise RuntimeError(f"Error extrayendo Maestro: {e}")


@task(name="Upsert Maestro Postgres")
def load_maestro_data(df: pd.DataFrame) -> int:
    if df is None or df.empty:
        return 0

    logger = get_run_logger()
    engine = get_dwh_engine()
    count = 0

    with engine.connect() as conn:
        upsert_query = text("""
            INSERT INTO dwh_galan.maestro_cuentas_auditadas 
            (pucid, nombre_cuenta, responsable, auditoria_periodicidad, auditoria_mes_inicio, auditoria_activa, observaciones, fecha_sync)
            VALUES (:pucid, :nombre, :resp, :per, :inicio, :activa, :obs, NOW())
            ON CONFLICT (pucid) 
            DO UPDATE SET 
                nombre_cuenta = EXCLUDED.nombre_cuenta,
                responsable = EXCLUDED.responsable,
                auditoria_periodicidad = EXCLUDED.auditoria_periodicidad,
                auditoria_mes_inicio = EXCLUDED.auditoria_mes_inicio,
                auditoria_activa = EXCLUDED.auditoria_activa,
                observaciones = EXCLUDED.observaciones,
                fecha_sync = NOW();
        """)

        for _, row in df.iterrows():
            conn.execute(upsert_query, {
                "pucid": row['pucid'],
                "nombre": row.get('nombre_cuenta'),
                "resp": row.get('responsable'),
                "per": row['auditoria_periodicidad'],
                "inicio": row['auditoria_mes_inicio'],
                "activa": row['auditoria_activa'],
                "obs": row.get('observaciones')
            })
            count += 1

        conn.commit()

    logger.info(f"✅ Maestro sincronizado: {count} cuentas actualizadas/insertadas.")
    return count


@flow(name="Sync SharePoint: Maestro Cuentas")
def flow_sync_maestro():
    # 1. Obtenemos fecha de corte
    last_date = get_last_maestro_sync_date()

    # 2. Extraemos solo lo nuevo/modificado
    df = extract_maestro_data(last_date)

    # 3. Cargamos y obtenemos el conteo
    inserted_count = load_maestro_data(df)

    # 4. Smart Refresh: Solo refrescamos la vista si hubo cambios en el maestro
    if inserted_count > 0:
        refresh_accounting_view()
    else:
        get_run_logger().info("💤 Sin cambios en el Maestro. Se omite el refresh de la vista.")


if __name__ == "__main__":
    flow_sync_maestro()