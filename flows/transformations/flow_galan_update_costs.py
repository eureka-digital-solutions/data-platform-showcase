import os
import time
import requests
import pandas as pd
from datetime import datetime
from sqlalchemy import text
from prefect import flow, task, get_run_logger
from dotenv import load_dotenv
from flows.custom_logic.financial_tasks import refresh_financial_mvs

# Importamos el motor de base de datos
from src.extraction.database import get_dwh_engine

load_dotenv()

# --- CONFIGURACIÓN API ---
URL_BASE = os.getenv("ARCO_URL")
USER = os.getenv("ARCO_USER")
PASSWORD = os.getenv("ARCO_PASSWORD")
COMPANY_NAME = os.getenv("ARCO_COMPANY")

# Configuración DWH
SCHEMA_TARGET = "dwh_galan"
TABLE_TARGET = "fact_movimientos_distribuidor"
TABLE_CONTROL = "control_facturas_distribuidores"


@task(name="Obtener Token API")
def get_api_token():
    logger = get_run_logger()
    url = f"{URL_BASE}/Security/Login"
    payload = {
        "User": USER,
        "Password": PASSWORD,
        "CompanyName": COMPANY_NAME
    }
    headers = {"Content-Type": "application/json"}

    try:
        response = requests.post(url, json=payload, headers=headers, timeout=10)
        if response.status_code == 200:
            data = response.json()
            token = data.get("Token", "")
            if token and not str(token).startswith("Error"):
                logger.info("🔐 Login API Exitoso.")
                return token
            else:
                logger.error(f"❌ Login rechazado: {token}")
                return None
        else:
            logger.error(f"❌ Error HTTP Login: {response.status_code}")
            return None
    except Exception as e:
        logger.error(f"❌ Excepción en Login: {e}")
        return None


@task(name="Leer Movimientos Pendientes")
def get_pending_movements(batch_size=500):
    """
    Obtiene un lote de movimientos que aún no tienen costo (PENDIENTE).
    """
    engine = get_dwh_engine()

    query = text(f"""
        SELECT 
            m.movimiento_key,
            m.producto_id,
            m.bodega_id,
            m.fecha_movimiento,
            d.clienteid AS cliente_id
        FROM {SCHEMA_TARGET}.{TABLE_TARGET} m
        INNER JOIN {SCHEMA_TARGET}.{TABLE_CONTROL} c ON m.factura_id = c.factura_id
        INNER JOIN {SCHEMA_TARGET}.distribuidores d ON c.vendedor_id = d.id
        WHERE m.estado_api = 'PENDIENTE'
        ORDER BY m.fecha_movimiento DESC
        LIMIT :limit
    """)

    with engine.connect() as conn:
        df = pd.read_sql(query, conn, params={"limit": batch_size})

    return df


@task(name="Consultar API y Calcular Utilidad")
def process_costs(df, token):
    if df.empty:
        return 0

    logger = get_run_logger()
    engine = get_dwh_engine()
    headers = {
        "Content-Type": "application/json",
        "Authorization": f"OAuth {token}"
    }
    url = f"{URL_BASE}/Producto/GetFacturaInfo"

    updates = []

    logger.info(f"📡 Consultando costos y calculando utilidad para {len(df)} registros...")

    for _, row in df.iterrows():
        fecha_str = row['fecha_movimiento'].strftime('%Y-%m-%d')

        params = {
            "ProductoId": str(row['producto_id']).strip(),
            "ClienteId": int(row['cliente_id']),
            "Fecha": fecha_str,
            "BodegaId": str(row['bodega_id']).strip() or "01",
            "PrecioListaId": "",
            "isImpuestosIncl": False,
            "PrecioMinimoVenta": 0,
            "PedidoTipoOperacion": 1
        }

        costo = 0.0
        estado = 'ERROR'

        try:
            response = requests.get(url, params=params, headers=headers, timeout=30)
            time.sleep(0.05)  # Pausa mínima para no saturar al servidor del ERP

            if response.status_code == 200:
                data = response.json()

                # --- EXTRACCIÓN Y CÁLCULO DE DESCUENTO ---
                detalle_obj = data.get('detalle', {})
                costo_raw = detalle_obj.get('VrUnitario', 0)
                dcto_raw = detalle_obj.get('DetalleDcto', 0)

                try:
                    costo_base = float(costo_raw)
                    dcto = float(dcto_raw)

                    # Cálculo matemático: Costo Base * (1 - (Descuento / 100))
                    costo = costo_base * (1 - (dcto / 100.0))
                except (ValueError, TypeError):
                    costo = 0.0

                estado = 'OK'
            else:
                logger.warning(f"⚠️ API Error {response.status_code} para Prod {row['producto_id']}")
                estado = 'ERROR'

        except Exception as e:
            logger.error(f"❌ Error de conexión: {e}")
            estado = 'ERROR'

        updates.append({
            "key": row['movimiento_key'],
            "costo": costo,
            "estado": estado
        })

    # --- ACTUALIZACIÓN MASIVA CON CÁLCULO DE UTILIDAD ---
    if updates:
        with engine.begin() as conn:
            update_sql = text(f"""
                UPDATE {SCHEMA_TARGET}.{TABLE_TARGET}
                SET 
                    costo_unitario_api = :costo,

                    -- Cálculo Automático del Total y Utilidad
                    costo_total = (cantidad * :costo),
                    utilidad = valor_neto_total - (cantidad * :costo),

                    estado_api = :estado,
                    fecha_carga = NOW()
                WHERE movimiento_key = :key
            """)

            conn.execute(update_sql, updates)

    logger.info(f"✅ Lote procesado: {len(updates)} registros actualizados con Costo y Utilidad.")
    return len(updates)


@flow(name="Galan: Cost Updater Robot")
def flow_galan_cost_updater():
    # 1. Obtener Token
    token = get_api_token()
    if not token:
        return

    # 2. Loop de procesamiento
    max_batches = 5
    total_processed = 0

    for _ in range(max_batches):
        df_pending = get_pending_movements(batch_size=500)

        if df_pending.empty:
            get_run_logger().info("👍 No hay más movimientos pendientes.")
            break

        count = process_costs(df_pending, token)
        total_processed += count

    get_run_logger().info(f"🏁 Robot finalizado. Total procesados hoy: {total_processed}")

    # Refresh Inteligente
    if total_processed > 0:
        refresh_financial_mvs()

if __name__ == "__main__":
    flow_galan_cost_updater()