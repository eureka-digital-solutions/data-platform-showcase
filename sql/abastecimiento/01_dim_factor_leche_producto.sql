-- ============================================================================
-- Objeto 1.1: dwh_galan.dim_factor_leche_producto
-- Descripcion: Dimension de factores adoptados de litros de leche equivalente
--   por producto vendido (Metodologia Pilar XI.7).
--   Reglas:
--     - F1 en sublineas quesos/yogur: 209, 210, 223, 225, 230
--     - FLUIDO_x1.03 en sublineas fluidos: 215, 217, 218, 219 (factor_recomendado * 1.03)
--     - HOMOLOGADO / ERP_RESPALDO en resto: 204, 205, 208, 220, 222, 226, 227, sin sublinea
--       (y exclusiones 214/216 documentadas con su factor homologado)
-- Fuente de carga: scratch/factores_leche_rendimiento_vs_erp.csv (115 SKUs)
-- Vigencia inicial: fecha_desde = 2025-11-01 (ventana de calibracion 12M)
-- ============================================================================

CREATE TABLE IF NOT EXISTS dwh_galan.dim_factor_leche_producto (
    productoid          VARCHAR(40)      NOT NULL,
    nombre              VARCHAR(200)     NOT NULL,
    sublinea_id         INTEGER          NULL,
    contenido_kg        DOUBLE PRECISION NULL,
    factor_erp_l        DOUBLE PRECISION NOT NULL,
    factor_adoptado_l   DOUBLE PRECISION NOT NULL,
    regla               VARCHAR(20)      NOT NULL
        CHECK (regla IN ('F1', 'FLUIDO_x1.03', 'HOMOLOGADO', 'ERP_RESPALDO')),
    fecha_desde         DATE             NOT NULL DEFAULT DATE '2025-11-01',
    updated_at          TIMESTAMP        NOT NULL DEFAULT NOW(),
    CONSTRAINT dim_factor_leche_producto_pkey PRIMARY KEY (productoid, fecha_desde)
);

COMMENT ON TABLE dwh_galan.dim_factor_leche_producto IS
'Factores adoptados de leche equivalente (L/unidad) por SKU segun Metodologia Pilar (Parte XI.7).';
