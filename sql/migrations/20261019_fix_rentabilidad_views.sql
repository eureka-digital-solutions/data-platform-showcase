-- =============================================================================
-- Migración DWH: Corrección Integral de Rentabilidad y Costeo Histórico
-- Fecha: 2026-10-19
-- Descripción:
--   1. dwh.mat_costo_ponderado_mensual:
--      Incorpora para clientegalan = -1 el costo ponderado general de Galán
--      (promedio ponderado de facturación de Galán a Alper + compras Alper).
--      Esto resuelve el bug donde Empleados (EMP) y Ventas de Oficina tenían costo $0
--      en productos lácteos, inflando su margen a un absurdo 82.3%.
--   2. dwh.vw_facturadetalle_rentabilidad:
--      a) Reemplaza fd.facturadetallecantidad por fd."Cantidad" (cantidad neta de venta),
--         eliminando el costo fantasma asignado a cambios físicos/garantías (Total = $0).
--      b) Añade fallback a costo general (clientegalan = -1) ante ausencias de compras de ruta.
--   3. dwh.vw_notacreddetalle_rentabilidad y dwh.vw_notacreddetalle_sin_factura_rentabilidad:
--      Añade fallback a costo general (clientegalan = -1).
-- =============================================================================

BEGIN;

-- -----------------------------------------------------------------------------
-- 1. MATERIALIZED VIEW: dwh.mat_costo_ponderado_mensual
-- -----------------------------------------------------------------------------
DROP MATERIALIZED VIEW IF EXISTS dwh.mat_costo_ponderado_mensual CASCADE;

CREATE MATERIALIZED VIEW dwh.mat_costo_ponderado_mensual AS
 WITH historial_base AS (
         SELECT to_char(vw_producto_movimientos_historial.fecha, 'YYYY-MM'::text) AS mes,
            vw_producto_movimientos_historial.origen,
            vw_producto_movimientos_historial.clienteid,
            TRIM(BOTH FROM vw_producto_movimientos_historial.productoid) AS productoid_prov,
            vw_producto_movimientos_historial.cantidad,
            (vw_producto_movimientos_historial.cantidad * vw_producto_movimientos_historial.vrunitario_final) AS importe
           FROM dwh.vw_producto_movimientos_historial
        ), alper AS (
         SELECT historial_base.mes,
            historial_base.productoid_prov,
            sum(historial_base.importe) AS importe_alper,
            sum(historial_base.cantidad) AS cantidad_alper
           FROM historial_base
          WHERE (historial_base.origen = 'compra_alper'::text)
          GROUP BY historial_base.mes, historial_base.productoid_prov
        ), galan AS (
         SELECT h.mes,
            h.productoid_prov,
            h.clienteid,
            sum(h.importe) AS importe_galan,
            sum(h.cantidad) AS cantidad_galan
           FROM historial_base h
             JOIN dwh.vw_dimruta r ON h.clienteid = r.clientegalan
          WHERE h.origen = 'factura_galan'::text
          GROUP BY h.mes, h.productoid_prov, h.clienteid
        ), galan_general AS (
         SELECT h.mes,
            h.productoid_prov,
            sum(h.importe) AS importe_galan_gen,
            sum(h.cantidad) AS cantidad_galan_gen
           FROM historial_base h
          WHERE h.origen = 'factura_galan'::text
          GROUP BY h.mes, h.productoid_prov
        ), combinaciones AS (
         SELECT m.mes,
            m.productoid_prov,
            r.clientegalan
           FROM (SELECT DISTINCT historial_base.mes, historial_base.productoid_prov FROM historial_base) m
             CROSS JOIN (SELECT DISTINCT vw_dimruta.clientegalan FROM dwh.vw_dimruta WHERE vw_dimruta.clientegalan IS NOT NULL) r
        ), costos_crudos AS (
         SELECT c.mes,
            c.productoid_prov,
            c.clientegalan,
            CASE 
                WHEN c.clientegalan = -1 THEN
                    ((COALESCE(a.importe_alper, (0)::numeric) + COALESCE(gg.importe_galan_gen, (0)::numeric)) / 
                     NULLIF((COALESCE(a.cantidad_alper, (0)::numeric) + COALESCE(gg.cantidad_galan_gen, (0)::numeric)), (0)::numeric))
                ELSE
                    ((COALESCE(a.importe_alper, (0)::numeric) + COALESCE(g.importe_galan, (0)::numeric)) / 
                     NULLIF((COALESCE(a.cantidad_alper, (0)::numeric) + COALESCE(g.cantidad_galan, (0)::numeric)), (0)::numeric))
            END AS costo_unitario
           FROM combinaciones c
             LEFT JOIN alper a ON c.mes = a.mes AND c.productoid_prov = a.productoid_prov
             LEFT JOIN galan g ON c.mes = g.mes AND c.productoid_prov = g.productoid_prov AND c.clientegalan = g.clienteid
             LEFT JOIN galan_general gg ON c.mes = gg.mes AND c.productoid_prov = gg.productoid_prov
        ), locf_step1 AS (
         SELECT costos_crudos.mes,
            costos_crudos.productoid_prov,
            costos_crudos.clientegalan,
            costos_crudos.costo_unitario,
            count(costos_crudos.costo_unitario) OVER (PARTITION BY costos_crudos.productoid_prov, costos_crudos.clientegalan ORDER BY costos_crudos.mes) AS grp
           FROM costos_crudos
        ), locf_step2 AS (
         SELECT locf_step1.mes,
            locf_step1.productoid_prov,
            locf_step1.clientegalan,
            first_value(locf_step1.costo_unitario) OVER (PARTITION BY locf_step1.productoid_prov, locf_step1.clientegalan, locf_step1.grp ORDER BY locf_step1.mes) AS costo_final
           FROM locf_step1
        )
 SELECT mes,
    productoid_prov,
    clientegalan,
    costo_final
   FROM locf_step2
  WHERE (costo_final IS NOT NULL)
  WITH DATA;

ALTER MATERIALIZED VIEW dwh.mat_costo_ponderado_mensual OWNER TO postgres;

CREATE INDEX idx_matcosto_cli ON dwh.mat_costo_ponderado_mensual USING btree (clientegalan);
CREATE INDEX idx_matcosto_mes ON dwh.mat_costo_ponderado_mensual USING btree (mes);
CREATE INDEX idx_matcosto_prod ON dwh.mat_costo_ponderado_mensual USING btree (productoid_prov);
CREATE INDEX idx_matcosto_lookup ON dwh.mat_costo_ponderado_mensual USING btree (mes, clientegalan, productoid_prov);

-- -----------------------------------------------------------------------------
-- 2. VIEW: dwh.vw_facturadetalle_rentabilidad
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW dwh.vw_facturadetalle_rentabilidad AS
 WITH costo_agrupado AS (
         SELECT cm.productoid_join AS productoid_alper,
            c.mes,
            c.clientegalan,
            avg(c.costo_final) AS costo_final_unitario
           FROM dwh.mat_productocrossmap cm
             JOIN dwh.mat_costo_ponderado_mensual c ON cm.productoid_prov = c.productoid_prov
          GROUP BY cm.productoid_join, c.mes, c.clientegalan
        )
 SELECT fd.facturaid_comp,
    fd.origen,
    fd.fecha_insercion,
    fd.facturaid,
    fd.facturadetalleid,
    fd.productoid,
    fd.facturadetallecantidad,
    fd."Cantidad",
    fd."Peso",
    fd.facturadetallevrunitario,
    fd.facturadetalletasaiva,
    fd."Total",
    fd."Obsequios",
    fd."Valor Obsequios",
    fd."Devoluciones",
    fd."Valor Devoluciones",
    fd."Total General",
    fd."Iva General",
    fd.facturadetallenotalong,
    fd."Causal",
    fd."Total_preciobase",
    COALESCE(ca.costo_final_unitario, cp.costo_final, ca_gen.costo_final_unitario, cp_gen.costo_final, (0)::numeric) AS costo_unitario_mes,
    COALESCE(p.galanproductoequiv, (1)::numeric) AS factor_equivalencia,
    ((fd."Cantidad" * COALESCE(p.galanproductoequiv, (1)::numeric)) * COALESCE(ca.costo_final_unitario, cp.costo_final, ca_gen.costo_final_unitario, cp_gen.costo_final, (0)::numeric)) AS costo_neto_historico
   FROM dwh.vw_facturadetalle fd
     LEFT JOIN dwh.factura f ON fd.facturaid = f.facturaid AND fd.origen::text = f.origen::text
     LEFT JOIN dwh.cliente cli ON f.clienteid = cli.clienteid
     LEFT JOIN dwh.vw_dimruta r ON cli.clienterutaid = r.rutaid
     LEFT JOIN costo_agrupado ca ON TRIM(BOTH FROM fd.productoid) = ca.productoid_alper AND to_char(f.facturafecha, 'YYYY-MM'::text) = ca.mes AND r.clientegalan = ca.clientegalan
     LEFT JOIN dwh.mat_costo_ponderado_mensual cp ON TRIM(BOTH FROM fd.productoid) = cp.productoid_prov AND to_char(f.facturafecha, 'YYYY-MM'::text) = cp.mes AND r.clientegalan = cp.clientegalan
     LEFT JOIN costo_agrupado ca_gen ON TRIM(BOTH FROM fd.productoid) = ca_gen.productoid_alper AND to_char(f.facturafecha, 'YYYY-MM'::text) = ca_gen.mes AND ca_gen.clientegalan = -1
     LEFT JOIN dwh.mat_costo_ponderado_mensual cp_gen ON TRIM(BOTH FROM fd.productoid) = cp_gen.productoid_prov AND to_char(f.facturafecha, 'YYYY-MM'::text) = cp_gen.mes AND cp_gen.clientegalan = -1
     LEFT JOIN arcoerp_alpererp.producto p ON TRIM(BOTH FROM fd.productoid) = TRIM(BOTH FROM p.productoid);

ALTER VIEW dwh.vw_facturadetalle_rentabilidad OWNER TO postgres;

-- -----------------------------------------------------------------------------
-- 3. VIEW: dwh.vw_notacreddetalle_rentabilidad
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW dwh.vw_notacreddetalle_rentabilidad AS
 WITH costo_agrupado AS (
         SELECT cm.productoid_join AS productoid_alper,
            c.mes,
            c.clientegalan,
            avg(c.costo_final) AS costo_final_unitario
           FROM dwh.mat_productocrossmap cm
             JOIN dwh.mat_costo_ponderado_mensual c ON cm.productoid_prov = c.productoid_prov
          GROUP BY cm.productoid_join, c.mes, c.clientegalan
        )
 SELECT nc.notacredid_comp,
    nc.facturaid_comp,
    nc.fecha_filtro,
    nc.notacredfecha_real,
    nc.origen,
    nc.clienteid,
    nc.productoid,
    nc.notacredcantidad,
    nc."Peso",
    nc."Total",
    COALESCE(ca.costo_final_unitario, cp.costo_final, ca_gen.costo_final_unitario, cp_gen.costo_final, (0)::numeric) AS costo_unitario_mes,
    COALESCE(p.galanproductoequiv, (1)::numeric) AS factor_equivalencia,
    ((nc.notacredcantidad * COALESCE(p.galanproductoequiv, (1)::numeric)) * COALESCE(ca.costo_final_unitario, cp.costo_final, ca_gen.costo_final_unitario, cp_gen.costo_final, (0)::numeric)) AS costo_neto_nc_historico
   FROM dwh.vw_notacreddetalle_flat nc
     LEFT JOIN dwh.cliente cli ON nc.clienteid = cli.clienteid
     LEFT JOIN dwh.vw_dimruta r ON cli.clienterutaid = r.rutaid
     LEFT JOIN costo_agrupado ca ON TRIM(BOTH FROM nc.productoid) = ca.productoid_alper AND to_char(nc.fecha_filtro, 'YYYY-MM'::text) = ca.mes AND r.clientegalan = ca.clientegalan
     LEFT JOIN dwh.mat_costo_ponderado_mensual cp ON TRIM(BOTH FROM nc.productoid) = cp.productoid_prov AND to_char(nc.fecha_filtro, 'YYYY-MM'::text) = cp.mes AND r.clientegalan = cp.clientegalan
     LEFT JOIN costo_agrupado ca_gen ON TRIM(BOTH FROM nc.productoid) = ca_gen.productoid_alper AND to_char(nc.fecha_filtro, 'YYYY-MM'::text) = ca_gen.mes AND ca_gen.clientegalan = -1
     LEFT JOIN dwh.mat_costo_ponderado_mensual cp_gen ON TRIM(BOTH FROM nc.productoid) = cp_gen.productoid_prov AND to_char(nc.fecha_filtro, 'YYYY-MM'::text) = cp_gen.mes AND cp_gen.clientegalan = -1
     LEFT JOIN arcoerp_alpererp.producto p ON TRIM(BOTH FROM nc.productoid) = TRIM(BOTH FROM p.productoid);

ALTER VIEW dwh.vw_notacreddetalle_rentabilidad OWNER TO postgres;

-- -----------------------------------------------------------------------------
-- 4. VIEW: dwh.vw_notacreddetalle_sin_factura_rentabilidad
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW dwh.vw_notacreddetalle_sin_factura_rentabilidad AS
 WITH costo_agrupado AS (
         SELECT cm.productoid_join AS productoid_alper,
            c.mes,
            c.clientegalan,
            avg(c.costo_final) AS costo_final_unitario
           FROM dwh.mat_productocrossmap cm
             JOIN dwh.mat_costo_ponderado_mensual c ON cm.productoid_prov = c.productoid_prov
          GROUP BY cm.productoid_join, c.mes, c.clientegalan
        )
 SELECT ncsf.notacredid_comp,
    ncsf.fecha_filtro,
    ncsf.origen,
    ncsf.clienteid,
    ncsf.productoid,
    ncsf.notacredcantidad,
    ncsf."Peso",
    ncsf."Total",
    COALESCE(ca.costo_final_unitario, cp.costo_final, ca_gen.costo_final_unitario, cp_gen.costo_final, (0)::numeric) AS costo_unitario_mes,
    COALESCE(p.galanproductoequiv, (1)::numeric) AS factor_equivalencia,
    ((ncsf.notacredcantidad * COALESCE(p.galanproductoequiv, (1)::numeric)) * COALESCE(ca.costo_final_unitario, cp.costo_final, ca_gen.costo_final_unitario, cp_gen.costo_final, (0)::numeric)) AS costo_neto_nc_historico
   FROM dwh.vw_notacreddetalle_sin_factura_flat ncsf
     LEFT JOIN dwh.cliente cli ON ncsf.clienteid = cli.clienteid
     LEFT JOIN dwh.vw_dimruta r ON cli.clienterutaid = r.rutaid
     LEFT JOIN costo_agrupado ca ON TRIM(BOTH FROM ncsf.productoid) = ca.productoid_alper AND to_char(ncsf.fecha_filtro, 'YYYY-MM'::text) = ca.mes AND r.clientegalan = ca.clientegalan
     LEFT JOIN dwh.mat_costo_ponderado_mensual cp ON TRIM(BOTH FROM ncsf.productoid) = cp.productoid_prov AND to_char(ncsf.fecha_filtro, 'YYYY-MM'::text) = cp.mes AND r.clientegalan = cp.clientegalan
     LEFT JOIN costo_agrupado ca_gen ON TRIM(BOTH FROM ncsf.productoid) = ca_gen.productoid_alper AND to_char(ncsf.fecha_filtro, 'YYYY-MM'::text) = ca_gen.mes AND ca_gen.clientegalan = -1
     LEFT JOIN dwh.mat_costo_ponderado_mensual cp_gen ON TRIM(BOTH FROM ncsf.productoid) = cp_gen.productoid_prov AND to_char(ncsf.fecha_filtro, 'YYYY-MM'::text) = cp_gen.mes AND cp_gen.clientegalan = -1
     LEFT JOIN arcoerp_alpererp.producto p ON TRIM(BOTH FROM ncsf.productoid) = TRIM(BOTH FROM p.productoid);

ALTER VIEW dwh.vw_notacreddetalle_sin_factura_rentabilidad OWNER TO postgres;

COMMIT;
