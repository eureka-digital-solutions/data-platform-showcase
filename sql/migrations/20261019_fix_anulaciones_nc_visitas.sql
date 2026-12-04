-- Migration: 20261019_fix_anulaciones_nc_visitas.sql
-- Description:
-- 1. Normaliza dwh.vw_visitas_detalle para reclasificar facturas anuladas al 100% mediante Nota Crédito
--    (ej. cliente 3264 en R06 y 4603 en R11) como 'SIN VENTA'.
--    Esto preserva la asistencia física del vendedor pero garantiza 0% de efectividad comercial.
-- 2. Normaliza dwh.vw_visitas_auditoria reclasificando dichas facturas como 'SIN VENTA'
--    preservando el documento_soporte para trazabilidad.

BEGIN;

CREATE OR REPLACE VIEW dwh.vw_visitas_detalle AS
 WITH facturas_anuladas_nc AS (
         SELECT nc.facturaid
           FROM dwh.notacred nc
           JOIN arcoerp_alpererp.factura f ON nc.facturaid = f.facturaid
          GROUP BY nc.facturaid, f.facturavrapagar
         HAVING SUM(COALESCE(nc.notacredtotal, 0)) >= COALESCE(f.facturavrapagar, 0)
 ),
 ventas AS (
         SELECT (f.facturafecha)::date AS fecha,
            f.vendedorid,
            f.clienteid,
            'VENTA'::text AS tipo_visita
           FROM arcoerp_alpererp.factura f
          WHERE f.facturaestado <> ALL (ARRAY['ANULADA'::bpchar, '1'::bpchar])
            AND (COALESCE(f.facturavrapagar, 0) > 0 OR COALESCE(f.facturavrsuma, 0) > 0)
            AND NOT EXISTS (
                SELECT 1 FROM facturas_anuladas_nc anc WHERE anc.facturaid = f.facturaid
            )
 ),
 facturas_cero AS (
         SELECT (f.facturafecha)::date AS fecha,
            f.vendedorid,
            f.clienteid,
            'SIN VENTA'::text AS tipo_visita
           FROM arcoerp_alpererp.factura f
          WHERE f.facturaestado <> ALL (ARRAY['ANULADA'::bpchar, '1'::bpchar])
            AND (
                (COALESCE(f.facturavrapagar, 0) <= 0 AND COALESCE(f.facturavrsuma, 0) <= 0)
                OR EXISTS (SELECT 1 FROM facturas_anuladas_nc anc WHERE anc.facturaid = f.facturaid)
            )
            AND NOT EXISTS (
                SELECT 1 FROM ventas v 
                WHERE v.fecha = (f.facturafecha)::date AND v.clienteid = f.clienteid
            )
 )
 SELECT ventas.fecha,
    ventas.vendedorid,
    ventas.clienteid,
    ventas.tipo_visita
   FROM ventas
UNION ALL
 SELECT facturas_cero.fecha,
    facturas_cero.vendedorid,
    facturas_cero.clienteid,
    facturas_cero.tipo_visita
   FROM facturas_cero
UNION ALL
 SELECT (r.ruvisitahora)::date AS fecha,
    r.vendedorid,
    r.clienteid,
    'SIN VENTA'::text AS tipo_visita
   FROM arcoerp_alpererp.ruvisita r
  WHERE NOT EXISTS (
            SELECT 1 FROM ventas v
            WHERE v.fecha = (r.ruvisitahora)::date AND v.clienteid = r.clienteid
        )
    AND NOT EXISTS (
            SELECT 1 FROM facturas_cero fc
            WHERE fc.fecha = (r.ruvisitahora)::date AND fc.clienteid = r.clienteid
        );

ALTER VIEW dwh.vw_visitas_detalle OWNER TO postgres;

CREATE OR REPLACE VIEW dwh.vw_visitas_auditoria AS
 WITH facturas_anuladas_nc AS (
         SELECT nc.facturaid
           FROM dwh.notacred nc
           JOIN arcoerp_alpererp.factura f ON nc.facturaid = f.facturaid
          GROUP BY nc.facturaid, f.facturavrapagar
         HAVING SUM(COALESCE(nc.notacredtotal, 0)) >= COALESCE(f.facturavrapagar, 0)
 )
 SELECT (f.facturafecha)::date AS fecha_evento,
    c.clienteid,
    c.clienterutaid AS rutaid,
    CASE 
        WHEN (COALESCE(f.facturavrapagar, 0) > 0 OR COALESCE(f.facturavrsuma, 0) > 0)
             AND NOT EXISTS (SELECT 1 FROM facturas_anuladas_nc anc WHERE anc.facturaid = f.facturaid)
        THEN 'VENTA'::text 
        ELSE 'SIN VENTA'::text 
    END AS tipo_evento,
    f.facturaid2 AS documento_soporte,
    CASE
        WHEN EXISTS (SELECT 1 FROM facturas_anuladas_nc anc WHERE anc.facturaid = f.facturaid) THEN 0
        ELSE f.facturavrapagar
    END AS valor_venta
   FROM arcoerp_alpererp.factura f
     JOIN dwh.cliente c ON f.clienteid = c.clienteid
  WHERE f.facturaestado::text <> ALL (ARRAY['ANULADA'::text, '1'::text])
UNION ALL
 SELECT (r.ruvisitahora)::date AS fecha_evento,
    r.clienteid,
    c.clienterutaid AS rutaid,
    'SIN VENTA'::text AS tipo_evento,
    NULL::character varying AS documento_soporte,
    0 AS valor_venta
   FROM arcoerp_alpererp.ruvisita r
     JOIN dwh.cliente c ON r.clienteid = c.clienteid;

ALTER VIEW dwh.vw_visitas_auditoria OWNER TO postgres;

COMMIT;
