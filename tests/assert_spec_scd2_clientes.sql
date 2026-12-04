-- =============================================================================
-- SUITE ATDD EJECUTABLE: CERTIFICACIÓN DE DIMENSIÓN CLIENTES SCD2 (ALPER)
-- Issue: GH#1
-- Especificación Canónica: docs/specs/SPEC-ALPER-SCD2-CLIENTES-v1.md
-- Entorno: Dev OptiPlex (100.115.111.82:5432 / dwh_galanalper)
-- =============================================================================

-- -----------------------------------------------------------------------------
-- GATE Q1: UNICIDAD E IDEMPOTENCIA
-- -----------------------------------------------------------------------------

-- Q1.1: Unicidad de Surrogate Key (sk_cliente)
-- Criterio: 0 filas devueltas
SELECT 'Q1.1_DUPLICATE_SK' AS check_name, sk_cliente, COUNT(*) AS cnt
FROM dwh.dim_cliente_scd2
GROUP BY sk_cliente
HAVING COUNT(*) > 1;

-- Q1.2: Unicidad de Llave Natural Compuesta (clienteid + fecha_inicio_vigencia)
-- Criterio: 0 filas devueltas
SELECT 'Q1.2_DUPLICATE_NK_INICIO' AS check_name, clienteid, fecha_inicio_vigencia, COUNT(*) AS cnt
FROM dwh.dim_cliente_scd2
GROUP BY clienteid, fecha_inicio_vigencia
HAVING COUNT(*) > 1;

-- Q1.3: Unicidad del Grano Vigente (Exactamente 1 fila activa por cliente)
-- Criterio: 0 filas devueltas
SELECT 'Q1.3_DUPLICATE_ACTIVE_VERSION' AS check_name, clienteid, COUNT(*) AS cnt
FROM dwh.dim_cliente_scd2
WHERE es_vigente = TRUE
GROUP BY clienteid
HAVING COUNT(*) > 1;

-- Q1.4: Conteo Total de Plantilla Vigente
-- Criterio: Exactamente 3943 registros vigentes
SELECT 'Q1.4_ACTIVE_COUNT' AS check_name, 
       COUNT(*) AS total_vigentes,
       COUNT(DISTINCT clienteid) AS clientes_unicos_vigentes,
       CASE WHEN COUNT(*) = 3943 AND COUNT(DISTINCT clienteid) = 3943 THEN 'PASSED' ELSE 'FAILED' END AS status
FROM dwh.dim_cliente_scd2
WHERE es_vigente = TRUE;


-- -----------------------------------------------------------------------------
-- GATE Q2: NULOS, DOMINIO Y CERO SOLAPAMIENTO TEMPORAL
-- -----------------------------------------------------------------------------

-- Q2.1: Nulos Prohibidos y Rango de Fechas
-- Criterio: 0 filas devueltas
SELECT 'Q2.1_INVALID_NULL_OR_RANGE' AS check_name, COUNT(*) AS cnt
FROM dwh.dim_cliente_scd2
WHERE sk_cliente IS NULL
   OR clienteid IS NULL
   OR clientealmacen IS NULL
   OR clienteestado IS NULL
   OR es_activo IS NULL
   OR hash_diff IS NULL
   OR fecha_inicio_vigencia IS NULL
   OR fecha_fin_vigencia IS NULL
   OR es_vigente IS NULL
   OR fecha_fin_vigencia <= fecha_inicio_vigencia
   OR (es_vigente = TRUE AND fecha_fin_vigencia <> '9999-12-31 23:59:59')
HAVING COUNT(*) > 0;

-- Q2.2: Cero Solapamiento de Intervalos Temporales por Cliente
-- Criterio: 0 filas devueltas
SELECT 'Q2.2_INTERVAL_OVERLAP' AS check_name,
       a.clienteid, a.sk_cliente AS sk_a, b.sk_cliente AS sk_b,
       a.fecha_inicio_vigencia AS a_ini, a.fecha_fin_vigencia AS a_fin,
       b.fecha_inicio_vigencia AS b_ini, b.fecha_fin_vigencia AS b_fin
FROM dwh.dim_cliente_scd2 a
JOIN dwh.dim_cliente_scd2 b
  ON a.clienteid = b.clienteid
 AND a.sk_cliente < b.sk_cliente
 AND a.fecha_inicio_vigencia < b.fecha_fin_vigencia
 AND a.fecha_fin_vigencia > b.fecha_inicio_vigencia;


-- -----------------------------------------------------------------------------
-- GATE Q3: INTEGRIDAD DE VECINOS PROTEGIDOS (CERO DAÑO COLATERAL)
-- -----------------------------------------------------------------------------

-- Q3.1: Intangibilidad de dwh.cliente y dwh.vw_dimalmacen
-- Criterio: Conteo exacto de 3943 registros en ambos objetos vecinos
SELECT 'Q3.1_NEIGHBORS_INTACT' AS check_name,
       (SELECT COUNT(*) FROM dwh.cliente) AS filas_dwh_cliente,
       (SELECT COUNT(*) FROM dwh.vw_dimalmacen) AS filas_vw_dimalmacen,
       CASE 
           WHEN (SELECT COUNT(*) FROM dwh.cliente) = 3943 
            AND (SELECT COUNT(*) FROM dwh.vw_dimalmacen) = 3943 
           THEN 'PASSED' 
           ELSE 'FAILED' 
       END AS status;


-- -----------------------------------------------------------------------------
-- GATE Q4: PARIDAD ESCALADA 1:1 CONTRA MAESTRO ACTUAL
-- -----------------------------------------------------------------------------

-- Q4.1: Paridad de Atributos Base contra dwh.cliente (clienteid, ruta, categoría, lista precio)
-- Criterio: Diferencia simétrica = 0 filas
WITH diff_base AS (
    (SELECT clienteid, clienterutaid, clientecategoriaid, NULLIF(TRIM(preciolistaid), '') AS preciolistaid
     FROM dwh.dim_cliente_scd2 WHERE es_vigente = TRUE
     EXCEPT
     SELECT clienteid, clienterutaid, clientecategoriaid, NULLIF(TRIM(preciolistaid), '') AS preciolistaid
     FROM dwh.cliente)
    UNION ALL
    (SELECT clienteid, clienterutaid, clientecategoriaid, NULLIF(TRIM(preciolistaid), '') AS preciolistaid
     FROM dwh.cliente
     EXCEPT
     SELECT clienteid, clienterutaid, clientecategoriaid, NULLIF(TRIM(preciolistaid), '') AS preciolistaid
     FROM dwh.dim_cliente_scd2 WHERE es_vigente = TRUE)
)
SELECT 'Q4.1_DIFF_DWH_CLIENTE' AS check_name, COUNT(*) AS diferencias_detectadas
FROM diff_base
HAVING COUNT(*) > 0;

-- Q4.2: Paridad Enriquecida contra dwh.vw_dimalmacen (almacén, ruta, nit, frecuencia, estado, es_activo)
-- Criterio: Diferencia simétrica = 0 filas
WITH diff_enriquecida AS (
    (SELECT clienteid, clientealmacen, clienterutaid, TRIM(COALESCE(clientenit, '')) AS nit,
            frecuencia_visita, frecuencia_mensual, es_activo
     FROM dwh.dim_cliente_scd2 WHERE es_vigente = TRUE
     EXCEPT
     SELECT clienteid, clientealmacen, clienterutaid, TRIM(COALESCE(clientenit, '')) AS nit,
            frecuencia_visita, frecuencia_mensual, es_activo
     FROM dwh.vw_dimalmacen)
    UNION ALL
    (SELECT clienteid, clientealmacen, clienterutaid, TRIM(COALESCE(clientenit, '')) AS nit,
            frecuencia_visita, frecuencia_mensual, es_activo
     FROM dwh.vw_dimalmacen
     EXCEPT
     SELECT clienteid, clientealmacen, clienterutaid, TRIM(COALESCE(clientenit, '')) AS nit,
            frecuencia_visita, frecuencia_mensual, es_activo
     FROM dwh.dim_cliente_scd2 WHERE es_vigente = TRUE)
)
SELECT 'Q4.2_DIFF_VW_DIMALMACEN' AS check_name, COUNT(*) AS diferencias_detectadas
FROM diff_enriquecida
HAVING COUNT(*) > 0;


-- -----------------------------------------------------------------------------
-- GATE Q5: RESUMEN GENERAL DE SALUD SCD2
-- -----------------------------------------------------------------------------
SELECT 'Q5_OVERALL_SUMMARY' AS check_name,
       COUNT(*) AS total_filas_scd2,
       COUNT(*) FILTER (WHERE es_vigente = TRUE) AS vigentes,
       COUNT(*) FILTER (WHERE es_vigente = FALSE) AS historicos_cerrados,
       MIN(fecha_inicio_vigencia) AS fecha_inicio_min,
       MAX(fecha_fin_vigencia) AS fecha_fin_max
FROM dwh.dim_cliente_scd2;
