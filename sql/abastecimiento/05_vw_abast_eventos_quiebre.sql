-- ============================================================================
-- Objeto 1.5: dwh_galan.vw_abast_eventos_quiebre
-- Descripcion: Detector D-Quiebre separado por serie ('compra', 'venta')
--   segun Partes X.5 y XV.3:
--   - diferencia = media 14d (t-13..t) - media 28d previos (t-41..t-14)
--   - sigma = desviacion muestral (ddof=1) de esa diferencia en los 728 dias
--       previos (t-728..t-1, min_periods=364)
--   - z = diferencia / sigma (con signo; |z| > 3 marca dias anomalos)
--   - Evento disparado cuando |z| > 3 durante 5 dias consecutivos en la misma
--     direccion; fecha_disparo = primer dia en que se completa la racha de 5.
-- ============================================================================

CREATE OR REPLACE VIEW dwh_galan.vw_abast_eventos_quiebre AS
WITH base_series AS (
    SELECT
        'compra'::text AS serie,
        ds,
        compra_neta_l AS valor
    FROM dwh_galan.vw_abast_serie_pilar_diaria

    UNION ALL

    SELECT
        'venta'::text AS serie,
        ds,
        venta_pilar_l AS valor
    FROM dwh_galan.vw_abast_serie_pilar_diaria
),
ventanas AS (
    SELECT
        serie,
        ds,
        CASE
            WHEN COUNT(*) OVER (PARTITION BY serie ORDER BY ds ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) = 14
            THEN AVG(valor) OVER (PARTITION BY serie ORDER BY ds ROWS BETWEEN 13 PRECEDING AND CURRENT ROW)
        END AS m14,
        CASE
            WHEN COUNT(*) OVER (PARTITION BY serie ORDER BY ds ROWS BETWEEN 41 PRECEDING AND 14 PRECEDING) = 28
            THEN AVG(valor) OVER (PARTITION BY serie ORDER BY ds ROWS BETWEEN 41 PRECEDING AND 14 PRECEDING)
        END AS m28_prev
    FROM base_series
),
diffs AS (
    SELECT
        serie,
        ds,
        (m14 - m28_prev) AS diff
    FROM ventanas
),
sigmas AS (
    SELECT
        serie,
        ds,
        diff,
        CASE
            WHEN COUNT(diff) OVER (PARTITION BY serie ORDER BY ds ROWS BETWEEN 728 PRECEDING AND 1 PRECEDING) >= 364
            THEN STDDEV_SAMP(diff) OVER (PARTITION BY serie ORDER BY ds ROWS BETWEEN 728 PRECEDING AND 1 PRECEDING)
        END AS sigma_2y
    FROM diffs
),
z_scores AS (
    SELECT
        serie,
        ds,
        diff,
        sigma_2y,
        diff / NULLIF(sigma_2y, 0.0) AS z,
        CASE
            WHEN ABS(diff / NULLIF(sigma_2y, 0.0)) > 3.0 THEN 1
            ELSE 0
        END AS is_gt3
    FROM sigmas
),
rachas AS (
    SELECT
        serie,
        ds,
        z,
        CASE WHEN z > 0 THEN 'alza'::text ELSE 'baja'::text END AS direccion,
        (
            SUM(is_gt3) OVER (PARTITION BY serie ORDER BY ds ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) = 5
            AND COUNT(*) OVER (PARTITION BY serie ORDER BY ds ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) = 5
        ) AS is_streak5
    FROM z_scores
),
eventos_marcados AS (
    SELECT
        serie,
        ds,
        direccion,
        z,
        is_streak5,
        LAG(is_streak5, 1, FALSE) OVER (PARTITION BY serie ORDER BY ds) AS prev_streak5,
        LAG(direccion, 1) OVER (PARTITION BY serie ORDER BY ds) AS prev_dir
    FROM rachas
),
islas AS (
    SELECT
        serie,
        ds,
        direccion,
        z,
        SUM(
            CASE
                WHEN is_streak5 AND (NOT prev_streak5 OR prev_dir IS DISTINCT FROM direccion)
                THEN 1
                ELSE 0
            END
        ) OVER (PARTITION BY serie ORDER BY ds) AS evento_id
    FROM eventos_marcados
    WHERE is_streak5
)
SELECT
    serie,
    MIN(ds) AS fecha_disparo,
    MAX(direccion) AS direccion,
    (ARRAY_AGG(z ORDER BY ds))[1] AS z
FROM islas
GROUP BY serie, evento_id
ORDER BY serie, fecha_disparo;

COMMENT ON VIEW dwh_galan.vw_abast_eventos_quiebre IS
'Detector D-Quiebre (|z| > 3 durante 5 dias consecutivos, sigma 728d previos) separado para compra neta y venta Pilar (Parte XV.3).';
