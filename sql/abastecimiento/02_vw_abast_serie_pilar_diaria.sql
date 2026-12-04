-- ============================================================================
-- Objeto 1.2: dwh_galan.vw_abast_serie_pilar_diaria
-- Descripcion: Serie diaria continua de abastecimiento Pilar (2023-01-01 hasta
--   el ultimo dia calendario cerrado). Replica exactamente scratch/build_series_pilar.py:
--   - compra_l: alkardex "LECHE OK" (excluye observacion LIKE '%OCASIONAL%').
--   - maquila_l: Kardex Cia 1 traslados (fuentekardexid = 'TB') de 'LECHE CRUDA'
--       entrando a bodega 'M1' con kardexestado <> '1'.
--   - maquila_suav_l: media movil trailing de 28 dias (min_periods=1) de maquila_l.
--   - compra_neta_l: compra_l - maquila_suav_l (Parte XIV.2).
--   - venta_pilar_l: Cia 1 (arcoerp_galanerp) + Cia 2 (arcoerp_galanprueba),
--       FA - NC no anuladas (estado <> '1'), sin bodegas 50/60, sin SKU '0501',
--       sin SKUs '0705'/'0709' ni sublinea 216 (polvo), multiplicado por
--       dim_factor_leche_producto.factor_adoptado_l (o factor homologado con
--       correcciones conocidas como respaldo).
--   - reventa_0501_l: venta neta de SKU '0501' (Leche Cruda).
--   - Medias moviles causales (SMA-14 y SMA-28) y % absorcion Pilar.
-- ============================================================================

CREATE OR REPLACE VIEW dwh_galan.vw_abast_serie_pilar_diaria AS
WITH fecha_corte_max AS (
    SELECT LEAST(
        ((NOW() AT TIME ZONE 'America/Bogota')::date - 1),
        COALESCE(
            (
                SELECT MAX(alkardexfecha::date)
                FROM arcoerp_galanerp.alkardex
                WHERE alkardexfecha::date < (NOW() AT TIME ZONE 'America/Bogota')::date
            ),
            DATE '2026-11-15'
        )
    ) AS max_ds
),
calendario AS (
    SELECT gs::date AS ds
    FROM fecha_corte_max fcm,
         generate_series(DATE '2023-01-01', fcm.max_ds, INTERVAL '1 day') AS gs
),
factores_vigentes AS (
    SELECT DISTINCT ON (productoid)
        productoid,
        factor_adoptado_l
    FROM dwh_galan.dim_factor_leche_producto
    ORDER BY productoid, fecha_desde DESC
),
compras_diarias AS (
    SELECT
        ak.alkardexfecha::date AS ds,
        SUM(ak.alkardexcantidad)::double precision AS compra_l
    FROM arcoerp_galanerp.alkardex ak
    CROSS JOIN fecha_corte_max fcm
    WHERE UPPER(COALESCE(ak.alkardexobservacion, '')) NOT LIKE '%OCASIONAL%'
      AND ak.alkardexfecha::date BETWEEN DATE '2023-01-01' AND fcm.max_ds
    GROUP BY ak.alkardexfecha::date
),
maquila_diaria AS (
    SELECT
        k.kardexfecha::date AS ds,
        SUM(kp.kardexproductoentradas)::double precision AS maquila_l
    FROM arcoerp_galanerp.kardexproducto kp
    JOIN arcoerp_galanerp.kardex k ON k.kardexid = kp.kardexid
    LEFT JOIN arcoerp_galanerp.producto p ON TRIM(p.productoid) = TRIM(kp.productoid)
    CROSS JOIN fecha_corte_max fcm
    WHERE k.kardexfecha::date BETWEEN DATE '2023-01-01' AND fcm.max_ds
      AND k.kardexestado <> '1'::bpchar
      AND k.fuentekardexid = 'TB'::bpchar
      AND kp.kardexbodegaid = 'M1'
      AND kp.kardexproductoentradas > 0
      AND UPPER(TRIM(COALESCE(p.productonombre, ''))) = 'LECHE CRUDA'
    GROUP BY k.kardexfecha::date
),
raw_movs AS (
    -- Cia 1: Facturas
    SELECT
        f.facturafecha::date AS ds,
        COALESCE(NULLIF(fd.facturadetallebodegaid::text, ''), f.facturabodegaid::text) AS bodega,
        TRIM(fd.productoid) AS productoid,
        fd.facturadetallecantidad::double precision AS cantidad,
        COALESCE(NULLIF(TRIM(e.extdatavalue), '')::double precision, 0.0) AS factor_extdata_ml
    FROM arcoerp_galanerp.facturadetalle fd
    JOIN arcoerp_galanerp.factura f USING (facturaid)
    LEFT JOIN arcoerp_galanerp.extdata e
        ON e.extdatatablapk::bpchar = fd.productoid AND e.extfieldid = 2
    CROSS JOIN fecha_corte_max fcm
    WHERE f.facturaestado <> '1'::bpchar
      AND f.facturafecha::date BETWEEN DATE '2023-01-01' AND fcm.max_ds

    UNION ALL

    -- Cia 1: Notas Credito
    SELECT
        n.notacredfecha::date AS ds,
        COALESCE(NULLIF(ncd.notacreddetallebodegaid::text, ''), n.notacredbodegaid::text) AS bodega,
        TRIM(ncd.productoid) AS productoid,
        (-1.0) * ncd.notacredcantidad::double precision AS cantidad,
        COALESCE(NULLIF(TRIM(e.extdatavalue), '')::double precision, 0.0) AS factor_extdata_ml
    FROM arcoerp_galanerp.notacreddetalle ncd
    JOIN arcoerp_galanerp.notacred n USING (notacredid)
    LEFT JOIN arcoerp_galanerp.extdata e
        ON e.extdatatablapk::bpchar = ncd.productoid AND e.extfieldid = 2
    CROSS JOIN fecha_corte_max fcm
    WHERE n.notacredestado <> '1'::bpchar
      AND n.notacredfecha::date BETWEEN DATE '2023-01-01' AND fcm.max_ds

    UNION ALL

    -- Cia 2: Facturas
    SELECT
        f.facturafecha::date AS ds,
        COALESCE(NULLIF(fd.facturadetallebodegaid::text, ''), f.facturabodegaid::text) AS bodega,
        TRIM(fd.productoid) AS productoid,
        fd.facturadetallecantidad::double precision AS cantidad,
        COALESCE(NULLIF(TRIM(e.extdatavalue), '')::double precision, 0.0) AS factor_extdata_ml
    FROM arcoerp_galanprueba.facturadetalle fd
    JOIN arcoerp_galanprueba.factura f USING (facturaid)
    LEFT JOIN arcoerp_galanerp.extdata e
        ON e.extdatatablapk::bpchar = fd.productoid AND e.extfieldid = 2
    CROSS JOIN fecha_corte_max fcm
    WHERE f.facturaestado <> '1'::bpchar
      AND f.facturafecha::date BETWEEN DATE '2023-01-01' AND fcm.max_ds

    UNION ALL

    -- Cia 2: Notas Credito
    SELECT
        n.notacredfecha::date AS ds,
        COALESCE(NULLIF(ncd.notacreddetallebodegaid::text, ''), n.notacredbodegaid::text) AS bodega,
        TRIM(ncd.productoid) AS productoid,
        (-1.0) * ncd.notacredcantidad::double precision AS cantidad,
        COALESCE(NULLIF(TRIM(e.extdatavalue), '')::double precision, 0.0) AS factor_extdata_ml
    FROM arcoerp_galanprueba.notacreddetalle ncd
    JOIN arcoerp_galanprueba.notacred n USING (notacredid)
    LEFT JOIN arcoerp_galanerp.extdata e
        ON e.extdatatablapk::bpchar = ncd.productoid AND e.extfieldid = 2
    CROSS JOIN fecha_corte_max fcm
    WHERE n.notacredestado <> '1'::bpchar
      AND n.notacredfecha::date BETWEEN DATE '2023-01-01' AND fcm.max_ds
),
ventas_sku_dia AS (
    SELECT
        rm.ds,
        rm.productoid,
        MAX(rm.factor_extdata_ml) AS factor_extdata_ml,
        SUM(rm.cantidad) AS cantidad
    FROM raw_movs rm
    WHERE (rm.bodega NOT IN ('50', '60') OR rm.bodega IS NULL)
    GROUP BY rm.ds, rm.productoid
),
prod_sublinea AS (
    SELECT DISTINCT ON (TRIM(productoid))
        TRIM(productoid) AS productoid,
        productolinean2id AS sublinea_id
    FROM arcoerp_galanerp.producto
    ORDER BY TRIM(productoid)
),
ventas_con_factor AS (
    SELECT
        v.ds,
        v.productoid,
        v.cantidad,
        ps.sublinea_id,
        (
            CASE v.productoid
                WHEN '0705' THEN 1500.0
                WHEN '0709' THEN 6750.0
                WHEN '0500' THEN 1000.0
                WHEN '0299' THEN 6670.0
                WHEN '0158' THEN 2500.0
                WHEN '0310' THEN 200.0
                WHEN '0331' THEN 4.0
                WHEN '0471' THEN 680.0
                ELSE v.factor_extdata_ml
            END
        ) / 1000.0 AS factor_hom_l,
        COALESCE(
            fv.factor_adoptado_l,
            (
                CASE v.productoid
                    WHEN '0705' THEN 1500.0
                    WHEN '0709' THEN 6750.0
                    WHEN '0500' THEN 1000.0
                    WHEN '0299' THEN 6670.0
                    WHEN '0158' THEN 2500.0
                    WHEN '0310' THEN 200.0
                    WHEN '0331' THEN 4.0
                    WHEN '0471' THEN 680.0
                    ELSE v.factor_extdata_ml
                END
            ) / 1000.0
        ) AS factor_pilar_l
    FROM ventas_sku_dia v
    LEFT JOIN prod_sublinea ps ON ps.productoid = v.productoid
    LEFT JOIN factores_vigentes fv ON fv.productoid = v.productoid
),
ventas_diarias AS (
    SELECT
        ds,
        SUM(CASE WHEN productoid = '0501' THEN cantidad ELSE 0.0 END) AS reventa_0501_l,
        SUM(CASE WHEN productoid <> '0501' THEN cantidad * factor_hom_l ELSE 0.0 END) AS venta_homologada_l,
        SUM(
            CASE
                WHEN productoid IN ('0705', '0709') OR COALESCE(sublinea_id, -1) = 216
                THEN cantidad * factor_hom_l
                ELSE 0.0
            END
        ) AS polvo_l,
        SUM(
            CASE
                WHEN productoid NOT IN ('0501', '0705', '0709')
                 AND COALESCE(sublinea_id, -1) <> 216
                THEN cantidad * factor_pilar_l
                ELSE 0.0
            END
        ) AS venta_pilar_l
    FROM ventas_con_factor
    GROUP BY ds
),
base_diaria AS (
    SELECT
        c.ds,
        COALESCE(cd.compra_l, 0.0) AS compra_l,
        COALESCE(md.maquila_l, 0.0) AS maquila_l,
        AVG(COALESCE(md.maquila_l, 0.0)) OVER (
            ORDER BY c.ds ROWS BETWEEN 27 PRECEDING AND CURRENT ROW
        ) AS maquila_suav_l,
        COALESCE(vd.venta_homologada_l, 0.0) AS venta_homologada_l,
        COALESCE(vd.polvo_l, 0.0) AS polvo_l,
        COALESCE(vd.venta_pilar_l, 0.0) AS venta_pilar_l,
        COALESCE(vd.reventa_0501_l, 0.0) AS reventa_0501_l
    FROM calendario c
    LEFT JOIN compras_diarias cd ON cd.ds = c.ds
    LEFT JOIN maquila_diaria md ON md.ds = c.ds
    LEFT JOIN ventas_diarias vd ON vd.ds = c.ds
),
con_neta AS (
    SELECT
        ds,
        compra_l,
        maquila_l,
        maquila_suav_l,
        (compra_l - maquila_suav_l) AS compra_neta_l,
        venta_homologada_l,
        polvo_l,
        venta_pilar_l,
        reventa_0501_l
    FROM base_diaria
),
con_sma AS (
    SELECT
        ds,
        compra_l,
        maquila_l,
        maquila_suav_l,
        compra_neta_l,
        venta_homologada_l,
        polvo_l,
        venta_pilar_l,
        reventa_0501_l,
        CASE
            WHEN COUNT(*) OVER (ORDER BY ds ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) = 14
            THEN AVG(compra_neta_l) OVER (ORDER BY ds ROWS BETWEEN 13 PRECEDING AND CURRENT ROW)
        END AS compra_neta_sma14,
        CASE
            WHEN COUNT(*) OVER (ORDER BY ds ROWS BETWEEN 27 PRECEDING AND CURRENT ROW) = 28
            THEN AVG(compra_neta_l) OVER (ORDER BY ds ROWS BETWEEN 27 PRECEDING AND CURRENT ROW)
        END AS compra_neta_sma28,
        CASE
            WHEN COUNT(*) OVER (ORDER BY ds ROWS BETWEEN 13 PRECEDING AND CURRENT ROW) = 14
            THEN AVG(venta_pilar_l) OVER (ORDER BY ds ROWS BETWEEN 13 PRECEDING AND CURRENT ROW)
        END AS venta_pilar_sma14,
        CASE
            WHEN COUNT(*) OVER (ORDER BY ds ROWS BETWEEN 27 PRECEDING AND CURRENT ROW) = 28
            THEN AVG(venta_pilar_l) OVER (ORDER BY ds ROWS BETWEEN 27 PRECEDING AND CURRENT ROW)
        END AS venta_pilar_sma28
    FROM con_neta
)
SELECT
    ds,
    compra_l,
    maquila_l,
    maquila_suav_l,
    compra_neta_l,
    venta_homologada_l,
    polvo_l,
    venta_pilar_l,
    reventa_0501_l,
    compra_neta_sma14,
    compra_neta_sma28,
    venta_pilar_sma14,
    venta_pilar_sma28,
    (venta_pilar_sma14 / NULLIF(compra_neta_sma14, 0.0)) * 100.0 AS absorcion_pilar_sma14,
    (venta_pilar_sma28 / NULLIF(compra_neta_sma28, 0.0)) * 100.0 AS absorcion_pilar_sma28
FROM con_sma
ORDER BY ds;

COMMENT ON VIEW dwh_galan.vw_abast_serie_pilar_diaria IS
'Serie diaria continua Pilar (2023-01-01 -> ultimo dia cerrado): compra OK, maquila M1 suavizada 28d, venta Pilar sin polvo/0501 y SMA-14/28 causales.';
