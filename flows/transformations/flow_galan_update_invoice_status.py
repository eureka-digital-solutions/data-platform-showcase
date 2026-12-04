from prefect import flow, task, get_run_logger
from sqlalchemy import text
from src.extraction.database import get_dwh_engine

# --- CONFIGURACIÓN ESPECÍFICA PARA GALAN ---
SCHEMA_SOURCE = "arcoerp_galanerp"
SCHEMA_TARGET = "dwh_galan"
TABLE_TARGET = "control_facturas_distribuidores"
FECHA_INICIO_OPERACION = "2026-01-01"


@task(name="Galan: Ejecutar ELT SQL (Upsert Enriquecido)")
def execute_galan_invoice_upsert():
    logger = get_run_logger()
    engine = get_dwh_engine()

    sql_upsert = text(f"""
    INSERT INTO {SCHEMA_TARGET}.{TABLE_TARGET} (
        factura_id, 
        factura_codigo, 
        -- Campos Financieros Nuevos
        valor_bruto,
        valor_descuentos,
        valor_base_impuestos,
        valor_total_pagar, 

        -- Detalle de Cruce y Saldo
        valor_notas_credito, 
        valor_notas_debito, 
        valor_abonos_caja, 
        saldo_actual, 

        -- Descuentos Porcentuales/Valores
        porcentaje_dcto_comercial,
        valor_dcto_financiero,

        -- Dimensiones
        cliente_id,
        vendedor_id,
        estado_erp,

        -- Fechas
        fecha_emision, 
        fecha_ultimo_pago, 
        fecha_insercion_erp,

        -- Auditoría DWH
        estado_factura, 
        fecha_actualizacion_dwh,

        -- NUEVO CAMPO: Documento de Recibo
        ultimo_recibo_caja
    )
    SELECT 
        F.facturaid,
        F.facturaid2,
        -- Mapeo Financiero
        F.facturavrsuma,        
        F.facturavrdcto,        
        F.facturavrbase,        
        F.facturavrapagar,      

        F.facturavrnotascredito,
        COALESCE(F.facturavrnotasdebito, 0),
        F.facturavrabonado,
        F.facturavrsaldo,

        F.facturadctocomercial, 
        F.facturadctofinanciero,

        F.clienteid,

        -- 🌟 EL PARCHE MAESTRO: Si hay asignación manual, úsala; si no, usa el ERP.
        COALESCE(AFD.distribuidor_id, F.vendedorid) AS vendedor_id,

        F.facturaestado,

        F.facturafecha,
        F.facturafechapago,
        F.facturainshr,

        CASE 
            WHEN F.facturavrsaldo <= 0 THEN 'CANCELADA' 
            ELSE 'PENDIENTE' 
        END,
        NOW(),

        -- 🌟 SUBCONSULTA: Recuperar el documento del último recibo de caja asociado
        (
            SELECT RC.recibocajaid2
            FROM {SCHEMA_SOURCE}.recibocajafacturas RCF
            INNER JOIN {SCHEMA_SOURCE}.recibocaja RC ON RCF.recibocajaid = RC.recibocajaid
            WHERE RCF.facturaid = F.facturaid
            ORDER BY RC.recibocajafecha DESC, RC.recibocajaid DESC
            LIMIT 1
        ) AS ultimo_recibo_caja

    FROM {SCHEMA_SOURCE}.factura F

    -- 1. Traemos el parche de asignación manual desde SharePoint (Si existe)
    LEFT JOIN {SCHEMA_TARGET}.asignacion_factura_distribuidor AFD 
        ON F.facturaid2 = AFD.documento

    -- 2. Filtramos: Solo pasan facturas que pertenezcan a un distribuidor (Ya sea nativo o parchado)
    INNER JOIN {SCHEMA_TARGET}.distribuidores D 
        ON COALESCE(AFD.distribuidor_id, F.vendedorid) = D.id

    -- 3. Cruzamos con el destino para detectar cambios
    LEFT JOIN {SCHEMA_TARGET}.{TABLE_TARGET} T 
        ON F.facturaid = T.factura_id

    WHERE 
        -- FILTRO GLOBAL
        F.facturafecha >= '{FECHA_INICIO_OPERACION}'

        AND (
            -- A. Nuevas (No existían en DWH o el ERP no traía vendedor y el parche las revivió)
            T.factura_id IS NULL
            OR
            -- B. Pendientes de Cobro
            T.saldo_actual > 0
            OR
            -- C. Cambios en Saldo (Esto gatilla la actualización cuando se paga y se genera el recibo)
            F.facturavrsaldo <> T.saldo_actual
            OR
            -- D. Ventana de Seguridad
            F.facturafecha >= (CURRENT_DATE - INTERVAL '15 days')
            OR
            -- 🌟 E. GATILLO DEL PARCHE: Si la factura ya existía en DWH, pero el parche le cambió el vendedor
            T.vendedor_id <> COALESCE(AFD.distribuidor_id, F.vendedorid)
        )

    ON CONFLICT (factura_id) 
    DO UPDATE SET
        valor_bruto             = EXCLUDED.valor_bruto,
        valor_descuentos        = EXCLUDED.valor_descuentos,
        valor_base_impuestos    = EXCLUDED.valor_base_impuestos,
        valor_total_pagar       = EXCLUDED.valor_total_pagar,

        valor_notas_credito     = EXCLUDED.valor_notas_credito,
        valor_notas_debito      = EXCLUDED.valor_notas_debito,
        valor_abonos_caja       = EXCLUDED.valor_abonos_caja,
        saldo_actual            = EXCLUDED.saldo_actual,

        porcentaje_dcto_comercial = EXCLUDED.porcentaje_dcto_comercial,
        valor_dcto_financiero     = EXCLUDED.valor_dcto_financiero,

        cliente_id              = EXCLUDED.cliente_id,
        vendedor_id             = EXCLUDED.vendedor_id, -- Actualiza al vendedor corregido

        estado_erp              = EXCLUDED.estado_erp,

        fecha_ultimo_pago       = EXCLUDED.fecha_ultimo_pago,
        fecha_insercion_erp     = EXCLUDED.fecha_insercion_erp,

        estado_factura = CASE 
                            WHEN EXCLUDED.saldo_actual <= 0 THEN 'CANCELADA'
                            ELSE 'PENDIENTE'
                         END,

        ultimo_recibo_caja      = EXCLUDED.ultimo_recibo_caja,

        fecha_actualizacion_dwh = NOW();
    """)

    try:
        with engine.begin() as conn:
            result = conn.execute(sql_upsert)
            logger.info(f"✅ Galan ELT (V4-Recibos): {result.rowcount} facturas enriquecidas con último recibo de caja.")

    except Exception as e:
        logger.error(f"❌ Error en Galan Invoice ELT: {e}")
        raise e


@flow(name="Galan: Update Invoice Status (ELT)")
def flow_galan_update_invoice_status():
    execute_galan_invoice_upsert()


if __name__ == "__main__":
    flow_galan_update_invoice_status()