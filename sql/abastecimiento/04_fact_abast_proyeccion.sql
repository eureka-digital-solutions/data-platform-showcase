-- ============================================================================
-- Objeto 1.4: dwh_galan.fact_abast_proyeccion
-- Descripcion: Tabla de proyeccion diaria de A28 al horizonte h = 1..28 para
--   cada fecha_corte desde 2024-01-01 hasta el ultimo dia cerrado.
--   Precalcula las sumas de dias reales y esperados de la ventana de 28 dias
--   [fecha_objetivo - 27, fecha_objetivo] y sum_fdow_c para permitir el
--   what-if dinamico en DAX:
--     A' = (sum_v_real + sum_v_esp) / (sum_c_real + sum_c_esp + delta * sum_fdow_c) * 100
--     P' = p_base + (A' - a_base)
--   Factores dow_c, dow_v y dom_v entrenados estrictamente con datos previos
--   al 1o del mes de fecha_corte (sin fuga de informacion).
--   Bandas p10_err/p90_err interpoladas linealmente sobre centros h = 3.5, 10, 17, 24.5
--   con extrapolacion plana en los extremos.
-- Poblada por: scripts/abast/build_fact_abast_proyeccion.py
-- ============================================================================

CREATE TABLE IF NOT EXISTS dwh_galan.fact_abast_proyeccion (
    fecha_corte     DATE             NOT NULL,
    h               INTEGER          NOT NULL CHECK (h BETWEEN 1 AND 28),
    fecha_objetivo  DATE             NOT NULL,
    dias_reales     INTEGER          NOT NULL,
    sum_v_real      DOUBLE PRECISION NOT NULL,
    sum_c_real      DOUBLE PRECISION NOT NULL,
    sum_v_esp       DOUBLE PRECISION NOT NULL,
    sum_c_esp       DOUBLE PRECISION NOT NULL,
    sum_fdow_c      DOUBLE PRECISION NOT NULL,
    a_base          DOUBLE PRECISION NOT NULL,
    b               DOUBLE PRECISION NOT NULL,
    w               DOUBLE PRECISION NOT NULL,
    p_base          DOUBLE PRECISION NOT NULL,
    p10_err         DOUBLE PRECISION NOT NULL,
    p90_err         DOUBLE PRECISION NOT NULL,
    band_lo         DOUBLE PRECISION NOT NULL,
    band_hi         DOUBLE PRECISION NOT NULL,
    v_esp_dia       DOUBLE PRECISION NOT NULL,
    c_esp_dia       DOUBLE PRECISION NOT NULL,
    c_par_dia       DOUBLE PRECISION NOT NULL,
    updated_at      TIMESTAMP        NOT NULL DEFAULT NOW(),
    CONSTRAINT fact_abast_proyeccion_pkey PRIMARY KEY (fecha_corte, h)
);

CREATE INDEX IF NOT EXISTS idx_fact_abast_proy_objetivo
    ON dwh_galan.fact_abast_proyeccion (fecha_objetivo);

COMMENT ON TABLE dwh_galan.fact_abast_proyeccion IS
'Proyeccion A28 por fecha_corte (2024-01-01 -> corte) y horizonte h=1..28 con precalculos para what-if dinamico en Power BI.';
