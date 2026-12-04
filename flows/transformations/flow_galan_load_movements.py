from prefect import flow, task, get_run_logger
from sqlalchemy import text
from src.extraction.database import get_dwh_engine

# --- CONFIGURACIÓN ---
SCHEMA_SOURCE = "arcoerp_galanerp"
SCHEMA_TARGET = "dwh_galan"
TABLE_TARGET = "fact_movimientos_distribuidor"
TABLE_CONTROL = "control_facturas_distribuidores"


@task(name="Paso 1: Cargar Líneas de Facturas")
def load_invoice_lines():
    logger = get_run_logger()
    engine = get_dwh_engine()

    sql = text(f"""
    INSERT INTO {SCHEMA_TARGET}.{TABLE_TARGET} (
        factura_id, 
        tipo_movimiento, 
        documento_id, 
        detalle_id, 
        idempotencia_key, 

        producto_id, 
        bodega_id, 
        fecha_movimiento,

        cantidad, 
        valor_unitario,
        valor_bruto_total, 
        valor_descuento_total, 
        valor_neto_total,

        estado_api, 
        fecha_carga
    )
    SELECT 
        C.factura_id,               
        'FACTURA',                  
        FD.facturaid,               
        FD.facturadetalleid,        
        CONCAT('FAC-', FD.facturaid, '-', FD.facturadetalleid), 

        FD.productoid,

        -- PREVENCIÓN DE BODEGA VACÍA (BLINDADA)
        COALESCE(NULLIF(TRIM(F.facturabodegaid), ''), '01'),

        C.fecha_emision,            

        -- VALORES POSITIVOS
        FD.facturadetallecantidad,
        FD.facturadetallevrunitario,

        -- 1. VALOR BRUTO
        (FD.facturadetallecantidad * FD.facturadetallevrunitario), 

        -- 2. VALOR DESCUENTO TOTAL (Cascada)
        (
            (FD.facturadetallecantidad * FD.facturadetallevrunitario) 
            - 
            (
                (FD.facturadetallecantidad * FD.facturadetallevrunitario) 
                * (1 - COALESCE(F.facturadctocomercial, 0) / 100.0) 
                * (1 - COALESCE(FD.facturadetalledcto, 0) / 100.0)
            )
        ), 

        -- 3. VALOR NETO TOTAL (Cascada)
        (
            (FD.facturadetallecantidad * FD.facturadetallevrunitario) 
            * (1 - COALESCE(F.facturadctocomercial, 0) / 100.0) 
            * (1 - COALESCE(FD.facturadetalledcto, 0) / 100.0)
        ), 

        'PENDIENTE', 
        NOW()

    FROM {SCHEMA_SOURCE}.facturadetalle FD
    INNER JOIN {SCHEMA_SOURCE}.factura F ON FD.facturaid = F.facturaid
    INNER JOIN {SCHEMA_TARGET}.{TABLE_CONTROL} C ON F.facturaid = C.factura_id
    WHERE 
        F.facturaestado <> '1' 
        AND F.facturaordencliente <> 'IMPORTADO'
        AND F.facturaid2 IS NOT NULL
        AND F.facturaid2 NOT LIKE 'DE%'

    -- LÓGICA DE INMUTABILIDAD: Si el registro ya existe, lo ignoramos por completo.
    ON CONFLICT (idempotencia_key) DO NOTHING;
    """)

    with engine.begin() as conn:
        result = conn.execute(sql)
        logger.info(f"✅ [Paso 1] Líneas de Factura Nuevas Insertadas: {result.rowcount}")


@task(name="Paso 2: Cargar Notas Credito Directas")
def load_notacred_details():
    logger = get_run_logger()
    engine = get_dwh_engine()

    sql = text(f"""
    INSERT INTO {SCHEMA_TARGET}.{TABLE_TARGET} (
        factura_id, 
        tipo_movimiento, 
        documento_id, 
        detalle_id, 
        nota_credito_id,
        idempotencia_key, 

        producto_id, 
        bodega_id, 
        fecha_movimiento,

        cantidad, 
        valor_unitario,
        valor_bruto_total, 
        valor_descuento_total, 
        valor_neto_total,

        estado_api, 
        fecha_carga
    )
    SELECT 
        C.factura_id,               
        'NC_DIRECTA',                  
        NCD.notacredid,               
        NCD.notacreddetalleid, 
        NC.notacredid,       
        CONCAT('NC-', NCD.notacredid, '-', NCD.notacreddetalleid), 

        NCD.productoid,

        -- PREVENCIÓN DE BODEGA VACÍA
        COALESCE(
            NULLIF(TRIM(NCD.notacreddetallebodegaid), ''), 
            NULLIF(TRIM(NC.notacredbodegaid), ''), 
            '01'
        ),

        NC.notacredfecha,            

        -- VALORES NEGATIVOS (Inversión de signo para restar utilidad)
        (NCD.notacredcantidad * -1),
        NCD.notacredvrunitario,

        -- 1. VALOR BRUTO NEGATIVO
        (NCD.notacredcantidad * NCD.notacredvrunitario * -1), 

        -- 2. VALOR DESCUENTO TOTAL NEGATIVO
        (
            (NCD.notacredcantidad * NCD.notacredvrunitario) 
            - 
            (
                (NCD.notacredcantidad * NCD.notacredvrunitario) 
                * (1 - COALESCE(NCD.notacreddetalledcto, 0) / 100.0)
            )
        ) * -1, 

        -- 3. VALOR NETO TOTAL NEGATIVO
        (
            (NCD.notacredcantidad * NCD.notacredvrunitario) 
            * (1 - COALESCE(NCD.notacreddetalledcto, 0) / 100.0)
        ) * -1, 

        'PENDIENTE', 
        NOW()

    FROM {SCHEMA_SOURCE}.notacreddetalle NCD
    INNER JOIN {SCHEMA_SOURCE}.notacred NC ON NCD.notacredid = NC.notacredid
    INNER JOIN {SCHEMA_TARGET}.{TABLE_CONTROL} C ON NC.facturaid = C.factura_id
    WHERE 
        NC.notacredestado <> '1' 

    ON CONFLICT (idempotencia_key) DO NOTHING;
    """)

    with engine.begin() as conn:
        result = conn.execute(sql)
        logger.info(f"✅ [Paso 2] Notas Credito Directas Nuevas Insertadas: {result.rowcount}")


@task(name="Paso 3: Cargar NC por Ajustes (Cruces)")
def load_notacred_adjustments():
    logger = get_run_logger()
    engine = get_dwh_engine()

    sql = text(f"""
    INSERT INTO {SCHEMA_TARGET}.{TABLE_TARGET} (
        factura_id, 
        tipo_movimiento, 
        documento_id, 
        detalle_id, 
        nota_credito_id,
        ajuste_id,
        idempotencia_key, 

        producto_id, 
        bodega_id, 
        fecha_movimiento,

        cantidad, 
        valor_unitario,
        valor_bruto_total, 
        valor_descuento_total, 
        valor_neto_total,

        estado_api, 
        fecha_carga
    )
    SELECT 
        C.factura_id,               
        'NC_AJUSTE',                  
        A.ajusteid,               
        NCD.notacreddetalleid, 
        NC.notacredid,
        A.ajusteid,
        -- Llave única combinando el ajuste y el detalle de la NC
        CONCAT('AJ-', A.ajusteid, '-', NCD.notacreddetalleid), 

        NCD.productoid,

        -- PREVENCIÓN DE BODEGA VACÍA
        COALESCE(
            NULLIF(TRIM(NCD.notacreddetallebodegaid), ''), 
            NULLIF(TRIM(NC.notacredbodegaid), ''), 
            '01'
        ),

        A.ajustefecha,            

        -- VALORES NEGATIVOS
        (NCD.notacredcantidad * -1),
        NCD.notacredvrunitario,

        -- 1. VALOR BRUTO NEGATIVO
        (NCD.notacredcantidad * NCD.notacredvrunitario * -1), 

        -- 2. VALOR DESCUENTO TOTAL NEGATIVO
        (
            (NCD.notacredcantidad * NCD.notacredvrunitario) 
            - 
            (
                (NCD.notacredcantidad * NCD.notacredvrunitario) 
                * (1 - COALESCE(NCD.notacreddetalledcto, 0) / 100.0)
            )
        ) * -1, 

        -- 3. VALOR NETO TOTAL NEGATIVO
        (
            (NCD.notacredcantidad * NCD.notacredvrunitario) 
            * (1 - COALESCE(NCD.notacreddetalledcto, 0) / 100.0)
        ) * -1, 

        'PENDIENTE', 
        NOW()

    FROM {SCHEMA_SOURCE}.ajuste A
    INNER JOIN {SCHEMA_SOURCE}.notacred NC ON UPPER(A.ajustedoc2) = UPPER(NC.notacredid2)
    INNER JOIN {SCHEMA_SOURCE}.notacreddetalle NCD ON NC.notacredid = NCD.notacredid
    INNER JOIN {SCHEMA_SOURCE}.factura F ON UPPER(A.ajustedoc) = UPPER(F.facturaid2)
    INNER JOIN {SCHEMA_TARGET}.{TABLE_CONTROL} C ON F.facturaid = C.factura_id
    WHERE 
        NC.notacredestado <> '1'
        AND NC.notacredvraplicado > 0
        -- FILTROS DE SEGURIDAD (Escudo del Distribuidor)
        AND UPPER(COALESCE(NC.notacrednotas, '')) NOT LIKE '%VOLUMEN%'
        AND UPPER(COALESCE(NC.notacrednotas, '')) NOT LIKE '%DEVOLUCIÓN PARCIAL%'
        AND UPPER(COALESCE(NC.notacrednotas, '')) NOT LIKE '%REBAJA O DESCUENTO%'
        AND UPPER(COALESCE(NC.notacrednotas, '')) NOT LIKE '%ANULACION%'
        AND UPPER(COALESCE(NC.notacrednotas, '')) NOT LIKE '%DESCUENT%'

    ON CONFLICT (idempotencia_key) DO NOTHING;
    """)

    with engine.begin() as conn:
        result = conn.execute(sql)
        logger.info(f"✅ [Paso 3] Notas Credito por Ajuste Nuevas Insertadas: {result.rowcount}")


@flow(name="Galan: Load Movements (Step-by-Step)")
def flow_galan_load_movements():
    load_invoice_lines()
    load_notacred_details()
    load_notacred_adjustments()


if __name__ == "__main__":
    flow_galan_load_movements()