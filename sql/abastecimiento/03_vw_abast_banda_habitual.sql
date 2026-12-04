-- ============================================================================
-- Objeto 1.3: dwh_galan.vw_abast_banda_habitual
-- Descripcion: Banda climatologica estacional estable (Parte XV.2).
--   Para cada fecha ds (desde 2023-01-01 hasta ultimo dia cerrado + 28 dias),
--   calcula p10, p50, p90 de absorcion_pilar_sma28 sobre la ventana:
--     [ds - 364 - 14, ds - 364 + 14] U [ds - 728 - 14, ds - 728 + 14]
--   Tambien expone n_obs, a28_ly (ds - 364) y a28_ly_sm7 (media centrada 7d
--   sobre ds - 364 +- 3 dias para visualizacion XV.4).
-- ============================================================================

CREATE OR REPLACE VIEW dwh_galan.vw_abast_banda_habitual AS
WITH serie AS (
    SELECT
        ds,
        absorcion_pilar_sma28
    FROM dwh_galan.vw_abast_serie_pilar_diaria
),
limites AS (
    SELECT MAX(ds) AS max_ds
    FROM serie
),
fechas_obj AS (
    SELECT gs::date AS ds
    FROM limites l,
         generate_series(DATE '2023-01-01', l.max_ds + 28, INTERVAL '1 day') AS gs
),
banda AS (
    SELECT
        f.ds,
        PERCENTILE_CONT(0.10) WITHIN GROUP (ORDER BY s.absorcion_pilar_sma28) AS p10,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY s.absorcion_pilar_sma28) AS p50,
        PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY s.absorcion_pilar_sma28) AS p90,
        COUNT(s.absorcion_pilar_sma28)::integer AS n_obs
    FROM fechas_obj f
    LEFT JOIN serie s
        ON s.absorcion_pilar_sma28 IS NOT NULL
       AND (
            s.ds BETWEEN (f.ds - 364 - 14) AND (f.ds - 364 + 14)
         OR s.ds BETWEEN (f.ds - 728 - 14) AND (f.ds - 728 + 14)
       )
    GROUP BY f.ds
),
ly_sm7 AS (
    SELECT
        f.ds,
        AVG(s.absorcion_pilar_sma28) AS a28_ly_sm7
    FROM fechas_obj f
    LEFT JOIN serie s
        ON s.absorcion_pilar_sma28 IS NOT NULL
       AND s.ds BETWEEN (f.ds - 364 - 3) AND (f.ds - 364 + 3)
    GROUP BY f.ds
)
SELECT
    b.ds,
    b.p10,
    b.p50,
    b.p90,
    b.n_obs,
    s_ly.absorcion_pilar_sma28 AS a28_ly,
    ls.a28_ly_sm7
FROM banda b
LEFT JOIN serie s_ly ON s_ly.ds = (b.ds - 364)
LEFT JOIN ly_sm7 ls ON ls.ds = b.ds
ORDER BY b.ds;

COMMENT ON VIEW dwh_galan.vw_abast_banda_habitual IS
'Banda climatologica estacional (p10/p50/p90 de A28 en [d-364+-14] U [d-728+-14]) y referencia LY hasta corte + 28d (Parte XV.2).';
