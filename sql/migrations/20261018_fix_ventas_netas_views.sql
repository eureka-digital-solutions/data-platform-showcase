-- =============================================================================
-- Migration: 20261018_fix_ventas_netas_views.sql
-- Scope   : Alper DWH (dwh_galanalper) - Power BI "Finanzas: Ventas Netas"
-- Author  : data_platform
--
-- Problems fixed
--   1) dwh.vw_notacreddetalle_flat LEFT JOINed dwh.factura without requiring an
--      invoice. Credit notes WITHOUT invoice (facturaid IS NULL) leaked into the
--      view with clienteid = NULL, so they were subtracted twice in [Ventas Netas]
--      (once here -> "blank route" row, once in vw_notacreddetalle_sin_factura_flat).
--      Jun-2026 impact: -$82.521.360 / -8.584 kg.
--   2) The same view did not exclude credit notes of cancelled invoices
--      (facturaestado <> '0'), unlike the legacy model (Aug-2026: 3 NC, $1.133.495).
--   3) dwh.vw_dimalmacen used INNER JOINs against arcoerp_alpererp.cliente /
--      terceros, dropping the 2.240 HISTORICO customers (714k invoices 2015-2024)
--      that the legacy model kept through dwh.cliente -> blank route in history/YoY.
--
-- Column names, order and types are unchanged (CREATE OR REPLACE compatible),
-- so Power BI only needs a refresh. Dependent views:
--   dwh.vw_notacreddetalle_rentabilidad (reads vw_notacreddetalle_flat)
--   dwh.vw_eficiencia_vendedores_diaria (reads vw_dimalmacen)
-- =============================================================================

BEGIN;

CREATE OR REPLACE VIEW dwh.vw_notacreddetalle_flat AS
SELECT (((d.notacredid)::text || '-'::text) || (d.origen)::text) AS notacredid_comp,
    (((h.facturaid)::text || '-'::text) || (h.origen)::text) AS facturaid_comp,
    COALESCE(f.facturafecha, h.notacredfecha) AS fecha_filtro,
    h.notacredfecha AS notacredfecha_real,
    d.origen,
    f.clienteid,
    d.productoid,
    d.notacredcantidad,
    ((d.notacredcantidad * COALESCE(p.productopeso, (0)::numeric)) / 1000.0) AS "Peso",
    (d.notacredcantidad * (d.notacredvrunitario * ((1)::numeric + (d.notacredtasaiva / 100.0)))) AS "Total"
FROM dwh.notacreddetalle d
JOIN dwh.notacred h
  ON d.notacredid = h.notacredid AND (d.origen)::text = (h.origen)::text
-- INNER JOIN: only credit notes tied to a valid (non-cancelled) invoice.
-- Credit notes without invoice live in dwh.vw_notacreddetalle_sin_factura_flat.
JOIN (
    SELECT factura.facturaid,
           factura.origen,
           max(factura.clienteid) AS clienteid,
           max(factura.facturafecha) AS facturafecha
    FROM dwh.factura
    GROUP BY factura.facturaid, factura.origen
    HAVING max(factura.facturaestado) = '0'
) f ON h.facturaid = f.facturaid AND (h.origen)::text = (f.origen)::text
LEFT JOIN arcoerp_alpererp.producto p ON (d.productoid)::bpchar = p.productoid
WHERE h.facturaid IS NOT NULL;


CREATE OR REPLACE VIEW dwh.vw_dimalmacen AS
SELECT c.clienteid,
    c.clientealmacen,
    c.clienterutaid,
    c.clienteterceroid,
    -- HISTORICO customers have no tercero: fall back to the store name so that
    -- downstream "!~* 'AVERI' / 'CONTAD'" filters keep working (NULL would drop rows).
    CASE
        WHEN t.nombrefull IS NULL THEN (c.clientealmacen)::text
        ELSE (((c.clientealmacen)::text || ' - '::text) || (t.nombrefull)::text)
    END AS mix_almacen_tercero,
    (c.clienteupdated)::date AS alta_cliente,
    c.clienteupdated,
    c.fecha_insercion,
    CASE
        WHEN ((c.clientealmacen)::text ~~ '%EMPLEADO%'::text) THEN 'E'::character(1)
        ELSE 'C'::character(1)
    END AS tipo_cli,
    t.nit AS clientenit,
    COALESCE(NULLIF(TRIM(BOTH FROM e5.extdatavalue), ''::text), 'Todos dias/Operaciones'::text) AS frecuencia_visita,
    (NULLIF(TRIM(BOTH FROM e6.extdatavalue), ''::text))::numeric AS frecuencia_mensual,
    ac.clienteestado,
    -- HISTORICO customers (no ERP record) resolve to false -> active universe unchanged.
    CASE
        WHEN ((ac.clienteestado = '1'::bpchar) AND (upper((r.rutanombre)::text) !~~ '%INACTIVO%'::text) AND (r.prefijoruta <> 'INA'::text)) THEN true
        ELSE false
    END AS es_activo
FROM dwh.cliente c
LEFT JOIN arcoerp_alpererp.terceros t ON t.terceroid = c.clienteterceroid
LEFT JOIN arcoerp_alpererp.cliente ac ON ac.clienteid = c.clienteid
LEFT JOIN dwh.vw_dimruta r ON r.rutaid = c.clienterutaid
LEFT JOIN arcoerp_alpererp.extdata e5 ON (e5.extdatatabla)::text = 'Cliente'::text AND e5.extfieldid = 5 AND (e5.extdatatablapk)::text = (c.clienteid)::text
LEFT JOIN arcoerp_alpererp.extdata e6 ON (e6.extdatatabla)::text = 'Cliente'::text AND e6.extfieldid = 6 AND (e6.extdatatablapk)::text = (c.clienteid)::text;

COMMIT;


-- =============================================================================
-- ROLLBACK (previous definitions, run manually only if needed)
-- =============================================================================
-- BEGIN;
-- CREATE OR REPLACE VIEW dwh.vw_notacreddetalle_flat AS
-- SELECT (((d.notacredid)::text || '-'::text) || (d.origen)::text) AS notacredid_comp,
--     (((h.facturaid)::text || '-'::text) || (h.origen)::text) AS facturaid_comp,
--     COALESCE(f.facturafecha, h.notacredfecha) AS fecha_filtro,
--     h.notacredfecha AS notacredfecha_real, d.origen, f.clienteid, d.productoid, d.notacredcantidad,
--     ((d.notacredcantidad * COALESCE(p.productopeso, (0)::numeric)) / 1000.0) AS "Peso",
--     (d.notacredcantidad * (d.notacredvrunitario * ((1)::numeric + (d.notacredtasaiva / 100.0)))) AS "Total"
-- FROM dwh.notacreddetalle d
-- JOIN dwh.notacred h ON d.notacredid = h.notacredid AND (d.origen)::text = (h.origen)::text
-- LEFT JOIN (SELECT facturaid, origen, max(clienteid) AS clienteid, max(facturafecha) AS facturafecha
--            FROM dwh.factura GROUP BY facturaid, origen) f
--   ON h.facturaid = f.facturaid AND (h.origen)::text = (f.origen)::text
-- LEFT JOIN arcoerp_alpererp.producto p ON (d.productoid)::bpchar = p.productoid;
--
-- CREATE OR REPLACE VIEW dwh.vw_dimalmacen AS
-- SELECT c.clienteid, c.clientealmacen, c.clienterutaid, c.clienteterceroid,
--     (((c.clientealmacen)::text || ' - '::text) || (t.nombrefull)::text) AS mix_almacen_tercero,
--     (c.clienteupdated)::date AS alta_cliente, c.clienteupdated, c.fecha_insercion,
--     CASE WHEN ((c.clientealmacen)::text ~~ '%EMPLEADO%'::text) THEN 'E'::character(1) ELSE 'C'::character(1) END AS tipo_cli,
--     t.nit AS clientenit,
--     COALESCE(NULLIF(TRIM(BOTH FROM e5.extdatavalue), ''::text), 'Todos dias/Operaciones'::text) AS frecuencia_visita,
--     (NULLIF(TRIM(BOTH FROM e6.extdatavalue), ''::text))::numeric AS frecuencia_mensual,
--     ac.clienteestado,
--     CASE WHEN ((ac.clienteestado = '1'::bpchar) AND (upper((r.rutanombre)::text) !~~ '%INACTIVO%'::text) AND (r.prefijoruta <> 'INA'::text)) THEN true ELSE false END AS es_activo
-- FROM dwh.cliente c
-- JOIN arcoerp_alpererp.terceros t ON t.terceroid = c.clienteterceroid
-- JOIN arcoerp_alpererp.cliente ac ON ac.clienteid = c.clienteid
-- LEFT JOIN dwh.vw_dimruta r ON r.rutaid = c.clienterutaid
-- LEFT JOIN arcoerp_alpererp.extdata e5 ON (e5.extdatatabla)::text = 'Cliente'::text AND e5.extfieldid = 5 AND (e5.extdatatablapk)::text = (c.clienteid)::text
-- LEFT JOIN arcoerp_alpererp.extdata e6 ON (e6.extdatatabla)::text = 'Cliente'::text AND e6.extfieldid = 6 AND (e6.extdatatablapk)::text = (c.clienteid)::text;
-- COMMIT;
