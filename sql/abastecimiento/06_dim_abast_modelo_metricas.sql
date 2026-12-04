-- ============================================================================
-- Objeto 1.6: dwh_galan.dim_abast_modelo_metricas
-- Descripcion: Bandas calibradas por tramo de horizonte (ene-24 -> dic-25) y
--   metricas fuera de muestra (ene-26 -> oct-26) del modelo base de proyeccion
--   A28 para serie 'exacta' (scratch/stats_v5_pilar.json) y 'tendencia_7d'
--   (backtest cortes cada 3d, ene-24 -> oct-26).
-- ============================================================================

CREATE TABLE IF NOT EXISTS dwh_galan.dim_abast_modelo_metricas (
    serie               VARCHAR(20)      NOT NULL,
    tramo               VARCHAR(10)      NOT NULL,
    h_centro            DOUBLE PRECISION NOT NULL,
    orden               INTEGER          NOT NULL,
    p10                 DOUBLE PRECISION NOT NULL,
    p90                 DOUBLE PRECISION NOT NULL,
    n                   INTEGER          NOT NULL,
    cobertura_oos       DOUBLE PRECISION NOT NULL,
    mae_oos             DOUBLE PRECISION NOT NULL,
    fecha_calibracion   DATE             NOT NULL,
    updated_at          TIMESTAMP        NOT NULL DEFAULT NOW(),
    CONSTRAINT dim_abast_modelo_metricas_pkey PRIMARY KEY (serie, tramo)
);

COMMENT ON TABLE dwh_galan.dim_abast_modelo_metricas IS
'Metricas y bandas de error calibradas (2024-2025) y validacion OOS (2026) del modelo base de proyeccion A28 (series exacta y tendencia_7d).';
