CREATE OR REPLACE VIEW dwh_galan.vw_rendimiento_consola_ejecutiva AS
 WITH prod_diaria AS (
         SELECT vp.fecha_entrada::date AS fecha,
            vp.tipo_leche,
            sum(vp.total_kg_teorico) AS prod_kg_teorico,
            sum(vp.total_kg_real) AS prod_kg_real,
            sum(vp.desviacion_total_kg) AS prod_desviacion_kg,
            sum(vp.total_lts_teorico) AS prod_lts_teorico,
            string_agg(DISTINCT vp.documento::text, ', '::text) AS documentos_produccion_leche
           FROM dwh_galan.vw_produccion vp
          GROUP BY (vp.fecha_entrada::date), vp.tipo_leche
        UNION ALL
         SELECT vclc.fecha,
            'Leche Cruda'::text AS tipo_leche,
            vclc.prod_kg_teorico,
            vclc.prod_kg_teorico AS prod_kg_real,
            0::numeric AS prod_desviacion_kg,
            vclc.consumo_real_lts AS prod_lts_teorico,
            NULL::text AS documentos_produccion_leche
           FROM dwh_galan.vw_comercializacion_leche_cruda vclc
        ), cons_leche_diario AS (
         SELECT vlc.fecha_entrada::date AS fecha,
            vlc.tipo_leche,
            sum(vlc.entrada_lts) AS consumo_real_leche_lts,
            string_agg(DISTINCT vlc.documento::text, ', '::text) AS documentos_leche_estandarizada
           FROM dwh_galan.vw_leche_consumida vlc
          GROUP BY (vlc.fecha_entrada::date), vlc.tipo_leche
        UNION ALL
         SELECT vclc.fecha,
            'Leche Cruda'::text AS tipo_leche,
            vclc.consumo_real_lts AS consumo_real_leche_lts,
            NULL::text AS documentos_leche_estandarizada
           FROM dwh_galan.vw_comercializacion_leche_cruda vclc
        ), cons_crema_diario AS (
         SELECT vcc.fecha_entrada::date AS fecha,
            vcc.tipo_crema,
            tc.sublinea_id,
            sum(vcc.entrada_kgs) AS consumo_real_crema_kg,
            string_agg(DISTINCT vcc.documento::text, ', '::text) AS documentos_crema
           FROM dwh_galan.vw_crema_consumida vcc
             LEFT JOIN dwh_galan.tipo_crema_historica tc ON upper(translate(TRIM(BOTH FROM vcc.tipo_crema), 'ÁÉÍÓÚáéíóú'::text, 'AEIOUAEIOU'::text)) = upper(translate(TRIM(BOTH FROM tc.tipo_crema), 'ÁÉÍÓÚáéíóú'::text, 'AEIOUAEIOU'::text)) AND vcc.fecha_entrada::date >= tc.fecha_inicio_vigencia::date AND vcc.fecha_entrada::date <= tc.fecha_fin_vigencia::date
          GROUP BY (vcc.fecha_entrada::date), vcc.tipo_crema, tc.sublinea_id
        ), recortes_generados_diarios AS (
         SELECT k.kardexfecha::date AS fecha,
            rm.sublinea_id,
            sum(COALESCE(kp.kardexproductoentradas, 0::numeric)) AS recortes_netos_kg
           FROM arcoerp_galanerp.kardex k
             JOIN arcoerp_galanerp.kardexproducto kp ON k.kardexid = kp.kardexid
             JOIN dwh_galan.dim_recortes_mapeo rm ON TRIM(BOTH FROM kp.productoid) = rm.productoid
          WHERE k.kardexestado <> '1'::bpchar
            AND kp.kardexbodegaid = '80'
            AND (k.fuentekardexid = ANY (ARRAY['ER'::bpchar, 'TZ'::bpchar]))
            AND kp.kardexproductoentradas > 0::numeric
          GROUP BY (k.kardexfecha::date), rm.sublinea_id
        ), consumos_recortes_diarios AS (
         SELECT k.kardexfecha::date AS fecha,
            drm.producto_destino_id,
            227::bigint AS sublinea_id,
            sum(
                CASE
                    WHEN p_dim.peso_teorico IS NULL OR p_dim.peso_teorico = 0::numeric THEN kp.kardexproductosalidas
                    ELSE kp.kardexproductosalidas * p_dim.peso_teorico / 1000.0
                END) AS recortes_consumidos_kg,
            string_agg(DISTINCT k.kardexid2::text, ', '::text) AS documentos_recortes
           FROM arcoerp_galanerp.kardexproducto kp
             JOIN arcoerp_galanerp.kardex k ON k.kardexid = kp.kardexid
             JOIN dwh_galan.dim_recortes_mapeo drm ON TRIM(BOTH FROM kp.productoid) = drm.productoid
             LEFT JOIN dwh_galan.vw_dim_producto p_dim ON TRIM(BOTH FROM kp.productoid) = p_dim.productoid
          WHERE k.kardexestado <> '1'::bpchar 
            AND kp.kardexbodegaid = '80'
            AND (k.fuentekardexid = ANY (ARRAY['ER'::bpchar, 'TZ'::bpchar]))
            AND kp.kardexproductosalidas > 0::numeric 
            AND drm.producto_destino_id IS NOT NULL
          GROUP BY (k.kardexfecha::date), drm.producto_destino_id
        ), produccion_recortes_diarios AS (
         SELECT k.kardexfecha::date AS fecha,
            TRIM(BOTH FROM kp.productoid) AS producto_destino_id,
            227::bigint AS sublinea_id,
            sum(kp.kardexproductoentradas * COALESCE(spc.x_barra_movil, p_dim.peso_teorico, 1000::numeric) / 1000.0) AS producto_obtenido_kg_recortes,
            string_agg(DISTINCT k.kardexid2::text, ', '::text) AS documentos_produccion_recortes
           FROM arcoerp_galanerp.kardexproducto kp
             JOIN arcoerp_galanerp.kardex k ON k.kardexid = kp.kardexid
             LEFT JOIN dwh_galan.vw_dim_producto p_dim ON TRIM(BOTH FROM kp.productoid) = p_dim.productoid
             LEFT JOIN LATERAL ( SELECT w.x_barra_movil
                   FROM dwh_galan.vw_estabilidad_spc w
                  WHERE w.productoid = TRIM(BOTH FROM kp.productoid) AND w.fecha <= k.kardexfecha::date
                  ORDER BY w.fecha_registro DESC, w.id DESC
                 LIMIT 1) spc ON true
          WHERE k.kardexestado <> '1'::bpchar AND kp.kardexproductoentradas > 0::numeric AND k.kardexprefijo = 'PT'::bpchar AND (k.fuentekardexid = ANY (ARRAY['ER'::bpchar, 'TZ'::bpchar])) AND (TRIM(BOTH FROM kp.productoid) IN ( SELECT DISTINCT dim_recortes_mapeo.producto_destino_id
                   FROM dwh_galan.dim_recortes_mapeo
                  WHERE dim_recortes_mapeo.producto_destino_id IS NOT NULL))
          GROUP BY (k.kardexfecha::date), (TRIM(BOTH FROM kp.productoid))
        ), base_leche AS (
         SELECT COALESCE(p.fecha, c.fecha) AS fecha,
            COALESCE(p.tipo_leche, c.tipo_leche::text) AS tipo_leche,
            COALESCE(c.consumo_real_leche_lts, 0::numeric) AS consumo_real_leche_lts,
            COALESCE(p.prod_lts_teorico, 0::numeric) AS consumo_teorico_leche_lts,
            COALESCE(p.prod_kg_teorico, 0::numeric) AS prod_kg_teorico,
            COALESCE(p.prod_kg_real, 0::numeric) AS prod_kg_real,
            COALESCE(p.prod_desviacion_kg, 0::numeric) AS prod_desviacion_kg,
            p.documentos_produccion_leche,
            c.documentos_leche_estandarizada
           FROM prod_diaria p
             FULL JOIN cons_leche_diario c ON p.fecha = c.fecha AND upper(translate(TRIM(BOTH FROM p.tipo_leche), 'ÁÉÍÓÚáéíóú'::text, 'AEIOUAEIOU'::text)) = upper(translate(TRIM(BOTH FROM c.tipo_leche::text), 'ÁÉÍÓÚáéíóú'::text, 'AEIOUAEIOU'::text))
        ), base_leche_sublinea AS (
         SELECT bl.fecha,
            bl.tipo_leche,
            bl.consumo_real_leche_lts,
            bl.consumo_teorico_leche_lts,
            bl.prod_kg_teorico,
            bl.prod_kg_real,
            bl.prod_desviacion_kg,
                CASE
                    WHEN upper(translate(TRIM(BOTH FROM bl.tipo_leche), 'ÁÉÍÓÚáéíóú'::text, 'AEIOUAEIOU'::text)) = 'LECHE CRUDA'::text THEN 214
                    ELSE tl.sublinea_id
                END AS sublinea_id,
            bl.documentos_produccion_leche,
            bl.documentos_leche_estandarizada
           FROM base_leche bl
             LEFT JOIN dwh_galan.tipo_leche_historica tl ON upper(translate(TRIM(BOTH FROM bl.tipo_leche), 'ÁÉÍÓÚáéíóú'::text, 'AEIOUAEIOU'::text)) = upper(translate(TRIM(BOTH FROM tl.producto_nombre::text), 'ÁÉÍÓÚáéíóú'::text, 'AEIOUAEIOU'::text)) AND bl.fecha >= tl.fecha_inicio_vigencia::date AND bl.fecha <= tl.fecha_fin_vigencia::date
        ), base_balance_diario AS (
         SELECT COALESCE(bl.fecha, cr.fecha, rg.fecha, cr_rec.fecha, pr_rec.fecha) AS fecha,
            COALESCE(bl.sublinea_id::bigint, cr.sublinea_id::bigint, rg.sublinea_id, cr_rec.sublinea_id, pr_rec.sublinea_id) AS sublinea_id,
            bl.tipo_leche,
            COALESCE(bl.consumo_real_leche_lts, 0::numeric) AS consumo_real_leche_lts,
            COALESCE(bl.consumo_teorico_leche_lts, 0::numeric) AS consumo_teorico_leche_lts,
            COALESCE(bl.prod_kg_teorico, 0::numeric) AS prod_kg_teorico_leche,
            COALESCE(bl.prod_kg_real, 0::numeric) AS prod_kg_real_leche,
            COALESCE(bl.prod_desviacion_kg, 0::numeric) AS prod_desviacion_kg_leche,
            COALESCE(rg.recortes_netos_kg, 0::numeric) AS recortes_netos_kg,
            COALESCE(bl.prod_kg_real, 0::numeric) + COALESCE(rg.recortes_netos_kg, 0::numeric) AS prod_kg_real_con_recortes,
            round(COALESCE(bl.prod_kg_real, 0::numeric) / NULLIF(bl.consumo_real_leche_lts, 0::numeric), 4) AS rendimiento_leche_real_ratio,
            round(COALESCE(bl.prod_kg_teorico, 0::numeric) / NULLIF(bl.consumo_real_leche_lts, 0::numeric), 4) AS rendimiento_leche_teorico_ratio,
            round(COALESCE(bl.consumo_real_leche_lts, 0::numeric) / NULLIF(COALESCE(bl.prod_kg_real, 0::numeric) + COALESCE(rg.recortes_netos_kg, 0::numeric), 0::numeric), 4) AS lts_x_kg_real,
            round((COALESCE(bl.consumo_real_leche_lts, 0::numeric) - COALESCE(bl.consumo_teorico_leche_lts, 0::numeric)) / NULLIF(bl.consumo_real_leche_lts, 0::numeric), 4) AS merma_leche_pct,
            bl.documentos_leche_estandarizada,
            bl.documentos_produccion_leche,
            cr.tipo_crema,
            COALESCE(cr.consumo_real_crema_kg, 0::numeric) AS consumo_real_crema_kg,
            round(COALESCE(bl.prod_kg_real, 0::numeric) / NULLIF(cr.consumo_real_crema_kg, 0::numeric), 4) AS rendimiento_crema_real_ratio,
            cr.documentos_crema,
            COALESCE(cr_rec.recortes_consumidos_kg, 0::numeric) AS recortes_consumidos_kg,
            COALESCE(pr_rec.producto_obtenido_kg_recortes, 0::numeric) AS producto_obtenido_kg_recortes,
                CASE
                    WHEN COALESCE(cr_rec.recortes_consumidos_kg, 0::numeric) > 0::numeric THEN round(COALESCE(pr_rec.producto_obtenido_kg_recortes, 0::numeric) / cr_rec.recortes_consumidos_kg, 4)
                    ELSE NULL::numeric
                END AS rendimiento_recortes_real_ratio,
            cr_rec.documentos_recortes,
            pr_rec.documentos_produccion_recortes
           FROM base_leche_sublinea bl
             FULL JOIN cons_crema_diario cr ON bl.fecha = cr.fecha AND bl.sublinea_id = cr.sublinea_id
             FULL JOIN recortes_generados_diarios rg ON COALESCE(bl.fecha, cr.fecha) = rg.fecha AND COALESCE(bl.sublinea_id, cr.sublinea_id) = rg.sublinea_id
             FULL JOIN consumos_recortes_diarios cr_rec ON COALESCE(bl.fecha, cr.fecha, rg.fecha) = cr_rec.fecha AND COALESCE(bl.sublinea_id::bigint, cr.sublinea_id::bigint, rg.sublinea_id) = cr_rec.sublinea_id
             FULL JOIN produccion_recortes_diarios pr_rec ON COALESCE(bl.fecha, cr.fecha, rg.fecha, cr_rec.fecha) = pr_rec.fecha AND COALESCE(bl.sublinea_id::bigint, cr.sublinea_id::bigint, rg.sublinea_id, cr_rec.sublinea_id) = pr_rec.sublinea_id
        )
 SELECT b.fecha,
    b.sublinea_id::character varying(50) AS maestro_id,
    COALESCE(s.sublinea_nombre,
        CASE
            WHEN b.sublinea_id = 214 THEN 'Leche Cruda'::text
            ELSE 'Sublinea '::text || COALESCE(b.sublinea_id::text, 'Desconocida'::text)
        END) AS sublinea_nombre,
        CASE
            WHEN b.sublinea_id = ANY (ARRAY[204::bigint, 205::bigint, 208::bigint, 209::bigint, 210::bigint, 214::bigint, 215::bigint, 216::bigint, 217::bigint, 218::bigint, 219::bigint, 220::bigint, 222::bigint, 223::bigint, 225::bigint, 226::bigint, 227::bigint, 230::bigint]) THEN true
            ELSE false
        END AS is_activo_operativo,
        CASE
            WHEN b.sublinea_id = ANY (ARRAY[204::bigint, 205::bigint, 208::bigint, 209::bigint, 210::bigint, 214::bigint, 215::bigint, 216::bigint, 217::bigint, 218::bigint, 219::bigint, 222::bigint, 223::bigint, 225::bigint, 226::bigint, 227::bigint, 230::bigint]) THEN true
            ELSE false
        END AS aplica_rendimiento_leche,
        CASE
            WHEN b.sublinea_id = ANY (ARRAY[208::bigint, 220::bigint, 226::bigint]) THEN true
            ELSE false
        END AS aplica_rendimiento_crema,
        CASE
            WHEN b.sublinea_id = ANY (ARRAY[209::bigint, 222::bigint, 225::bigint, 227::bigint]) THEN true
            ELSE false
        END AS aplica_rendimiento_recortes,
    b.consumo_real_leche_lts,
    b.consumo_teorico_leche_lts,
    b.prod_kg_real_leche,
    b.prod_kg_teorico_leche,
    b.prod_desviacion_kg_leche,
    b.recortes_netos_kg,
    b.prod_kg_real_con_recortes,
    COALESCE(b.rendimiento_leche_real_ratio, 0::numeric) AS rendimiento_leche_real_ratio,
    b.rendimiento_leche_teorico_ratio,
    b.lts_x_kg_real,
    b.merma_leche_pct,
        CASE
            WHEN b.sublinea_id = 220 THEN 0
            WHEN (b.consumo_real_leche_lts > 0::numeric OR b.prod_kg_real_leche > 0::numeric OR b.recortes_netos_kg <> 0::numeric) AND (b.consumo_real_leche_lts = 0::numeric OR b.prod_kg_real_leche = 0::numeric) THEN 1
            ELSE 0
        END AS is_leche_faltante,
        CASE
            WHEN b.consumo_real_leche_lts = 0::numeric OR b.prod_kg_real_leche = 0::numeric THEN 0
            WHEN stats.n_leche_30d >= 5 
                 AND (b.rendimiento_leche_real_ratio::double precision < (stats.q1_leche_30d - 1.5::double precision * (stats.q3_leche_30d - stats.q1_leche_30d)) OR b.rendimiento_leche_real_ratio::double precision > (stats.q3_leche_30d + 1.5::double precision * (stats.q3_leche_30d - stats.q1_leche_30d)))
                 AND (abs(b.rendimiento_leche_real_ratio::double precision - stats.med_leche_30d) / NULLIF(stats.med_leche_30d, 0::double precision) >= 0.02) THEN 1
            ELSE 0
        END AS is_leche_outlier,
    round(
        CASE
            WHEN b.consumo_real_leche_lts = 0::numeric OR b.prod_kg_real_leche = 0::numeric THEN 0::double precision
            WHEN stats.n_leche_30d >= 5 
                 AND (b.rendimiento_leche_real_ratio::double precision < (stats.q1_leche_30d - 1.5::double precision * (stats.q3_leche_30d - stats.q1_leche_30d)) OR b.rendimiento_leche_real_ratio::double precision > (stats.q3_leche_30d + 1.5::double precision * (stats.q3_leche_30d - stats.q1_leche_30d)))
                 AND (abs(b.rendimiento_leche_real_ratio::double precision - stats.med_leche_30d) / NULLIF(stats.med_leche_30d, 0::double precision) >= 0.02) THEN stats.med_leche_30d
            ELSE b.rendimiento_leche_real_ratio::double precision
        END::numeric, 4) AS rendimiento_leche_corregido_ratio,
    b.documentos_leche_estandarizada,
    b.documentos_produccion_leche,
    b.tipo_crema,
    b.consumo_real_crema_kg,
    COALESCE(b.rendimiento_crema_real_ratio, 0::numeric) AS rendimiento_crema_real_ratio,
        CASE
            WHEN (b.sublinea_id = ANY (ARRAY[208::bigint, 220::bigint, 226::bigint])) AND b.fecha >= '2026-07-14'::date THEN
            CASE
                WHEN b.consumo_real_crema_kg = 0::numeric OR b.prod_kg_real_leche = 0::numeric THEN 1
                ELSE 0
            END
            ELSE 0
        END AS is_crema_faltante,
        CASE
            WHEN b.consumo_real_crema_kg = 0::numeric OR b.prod_kg_real_leche = 0::numeric THEN 0
            WHEN stats.n_crema_30d >= 5 
                 AND (b.rendimiento_crema_real_ratio::double precision < (stats.q1_crema_30d - 1.5::double precision * (stats.q3_crema_30d - stats.q1_crema_30d)) OR b.rendimiento_crema_real_ratio::double precision > (stats.q3_crema_30d + 1.5::double precision * (stats.q3_crema_30d - stats.q1_crema_30d)))
                 AND (abs(b.rendimiento_crema_real_ratio::double precision - stats.med_crema_30d) / NULLIF(stats.med_crema_30d, 0::double precision) >= 0.02) THEN 1
            ELSE 0
        END AS is_crema_outlier,
    round(
        CASE
            WHEN b.consumo_real_crema_kg = 0::numeric OR b.prod_kg_real_leche = 0::numeric THEN 0::double precision
            WHEN stats.n_crema_30d >= 5 
                 AND (b.rendimiento_crema_real_ratio::double precision < (stats.q1_crema_30d - 1.5::double precision * (stats.q3_crema_30d - stats.q1_crema_30d)) OR b.rendimiento_crema_real_ratio::double precision > (stats.q3_crema_30d + 1.5::double precision * (stats.q3_crema_30d - stats.q1_crema_30d)))
                 AND (abs(b.rendimiento_crema_real_ratio::double precision - stats.med_crema_30d) / NULLIF(stats.med_crema_30d, 0::double precision) >= 0.02) THEN stats.med_crema_30d
            ELSE b.rendimiento_crema_real_ratio::double precision
        END::numeric, 4) AS rendimiento_crema_corregido_ratio,
    b.documentos_crema,
    b.recortes_consumidos_kg,
    b.producto_obtenido_kg_recortes,
    COALESCE(b.rendimiento_recortes_real_ratio, 0::numeric) AS rendimiento_recortes_real_ratio,
        CASE
            WHEN (b.recortes_consumidos_kg > 0::numeric OR b.producto_obtenido_kg_recortes > 0::numeric) AND (b.recortes_consumidos_kg = 0::numeric OR b.producto_obtenido_kg_recortes = 0::numeric) THEN 1
            ELSE 0
        END AS is_recortes_faltante,
        CASE
            WHEN b.recortes_consumidos_kg = 0::numeric OR b.producto_obtenido_kg_recortes = 0::numeric THEN 0
            WHEN b.rendimiento_recortes_real_ratio < 0.50 OR b.rendimiento_recortes_ratio_outlier_check > 1.30 THEN 1
            WHEN stats.n_recortes_30d >= 5 
                 AND (b.rendimiento_recortes_real_ratio::double precision < (stats.q1_recortes_30d - 1.5::double precision * (stats.q3_recortes_30d - stats.q1_recortes_30d)) OR b.rendimiento_recortes_real_ratio::double precision > (stats.q3_recortes_30d + 1.5::double precision * (stats.q3_recortes_30d - stats.q1_recortes_30d)))
                 AND (abs(b.rendimiento_recortes_real_ratio::double precision - stats.med_recortes_30d) / NULLIF(stats.med_recortes_30d, 0::double precision) >= 0.02) THEN 1
            ELSE 0
        END AS is_recortes_outlier,
    round(
        CASE
            WHEN b.recortes_consumidos_kg = 0::numeric OR b.producto_obtenido_kg_recortes = 0::numeric THEN 0::double precision
            WHEN b.rendimiento_recortes_real_ratio < 0.50 OR b.rendimiento_recortes_ratio_outlier_check > 1.30 
                 OR (stats.n_recortes_30d >= 5 
                     AND (b.rendimiento_recortes_real_ratio::double precision < (stats.q1_recortes_30d - 1.5::double precision * (stats.q3_recortes_30d - stats.q1_recortes_30d)) OR b.rendimiento_recortes_real_ratio::double precision > (stats.q3_recortes_30d + 1.5::double precision * (stats.q3_recortes_30d - stats.q1_recortes_30d)))
                     AND (abs(b.rendimiento_recortes_real_ratio::double precision - stats.med_recortes_30d) / NULLIF(stats.med_recortes_30d, 0::double precision) >= 0.02)) THEN COALESCE(stats.med_recortes_30d, 1.0000::double precision)
            ELSE b.rendimiento_recortes_real_ratio::double precision
        END::numeric, 4) AS rendimiento_recortes_corregido_ratio,
    b.documentos_recortes,
    b.documentos_produccion_recortes,
    COALESCE(jr.is_justificado_leche, 0) AS is_justificado_leche,
    COALESCE(jr.is_pendiente_erp_leche, 0) AS is_pendiente_erp_leche,
    jr.justificacion_texto_leche,
    COALESCE(jr.is_justificado_crema, 0) AS is_justificado_crema,
    COALESCE(jr.is_pendiente_erp_crema, 0) AS is_pendiente_erp_crema,
    jr.justificacion_texto_crema,
    COALESCE(jr.is_justificado_recortes, 0) AS is_justificado_recortes,
    COALESCE(jr.is_pendiente_erp_recortes, 0) AS is_pendiente_erp_recortes,
    jr.justificacion_texto_recortes
   FROM ( SELECT bb.fecha,
            bb.sublinea_id,
            bb.tipo_leche,
            bb.consumo_real_leche_lts,
            bb.consumo_teorico_leche_lts,
            bb.prod_kg_teorico_leche,
            bb.prod_kg_real_leche,
            bb.prod_desviacion_kg_leche,
            bb.recortes_netos_kg,
            bb.prod_kg_real_con_recortes,
            bb.rendimiento_leche_real_ratio,
            bb.rendimiento_leche_teorico_ratio,
            bb.lts_x_kg_real,
            bb.merma_leche_pct,
            bb.documentos_leche_estandarizada,
            bb.documentos_produccion_leche,
            bb.tipo_crema,
            bb.consumo_real_crema_kg,
            bb.rendimiento_crema_real_ratio,
            bb.documentos_crema,
            bb.recortes_consumidos_kg,
            bb.producto_obtenido_kg_recortes,
            bb.rendimiento_recortes_real_ratio,
            bb.documentos_recortes,
            bb.documentos_produccion_recortes,
            bb.rendimiento_recortes_real_ratio AS rendimiento_recortes_ratio_outlier_check
           FROM base_balance_diario bb) b
     LEFT JOIN dwh_galan.vw_dim_sublineas s ON b.sublinea_id = s.sublinea_id
     LEFT JOIN LATERAL ( SELECT count(r.rendimiento_leche_real_ratio) FILTER (WHERE r.rendimiento_leche_real_ratio > 0::numeric) AS n_leche_30d,
            percentile_cont(0.5::double precision) WITHIN GROUP (ORDER BY (r.rendimiento_leche_real_ratio::double precision)) FILTER (WHERE r.rendimiento_leche_real_ratio > 0::numeric) AS med_leche_30d,
            percentile_cont(0.25::double precision) WITHIN GROUP (ORDER BY (r.rendimiento_leche_real_ratio::double precision)) FILTER (WHERE r.rendimiento_leche_real_ratio > 0::numeric) AS q1_leche_30d,
            percentile_cont(0.75::double precision) WITHIN GROUP (ORDER BY (r.rendimiento_leche_real_ratio::double precision)) FILTER (WHERE r.rendimiento_leche_real_ratio > 0::numeric) AS q3_leche_30d,
            count(r.rendimiento_crema_real_ratio) FILTER (WHERE r.rendimiento_crema_real_ratio > 0::numeric) AS n_crema_30d,
            percentile_cont(0.5::double precision) WITHIN GROUP (ORDER BY (r.rendimiento_crema_real_ratio::double precision)) FILTER (WHERE r.rendimiento_crema_real_ratio > 0::numeric) AS med_crema_30d,
            percentile_cont(0.25::double precision) WITHIN GROUP (ORDER BY (r.rendimiento_crema_real_ratio::double precision)) FILTER (WHERE r.rendimiento_crema_real_ratio > 0::numeric) AS q1_crema_30d,
            percentile_cont(0.75::double precision) WITHIN GROUP (ORDER BY (r.rendimiento_crema_real_ratio::double precision)) FILTER (WHERE r.rendimiento_crema_real_ratio > 0::numeric) AS q3_crema_30d,
            count(r.rendimiento_recortes_real_ratio) FILTER (WHERE r.rendimiento_recortes_real_ratio >= 0.50 AND r.rendimiento_recortes_real_ratio <= 1.30) AS n_recortes_30d,
            percentile_cont(0.5::double precision) WITHIN GROUP (ORDER BY (r.rendimiento_recortes_real_ratio::double precision)) FILTER (WHERE r.rendimiento_recortes_real_ratio >= 0.50 AND r.rendimiento_recortes_real_ratio <= 1.30) AS med_recortes_30d,
            percentile_cont(0.25::double precision) WITHIN GROUP (ORDER BY (r.rendimiento_recortes_real_ratio::double precision)) FILTER (WHERE r.rendimiento_recortes_real_ratio >= 0.50 AND r.rendimiento_recortes_real_ratio <= 1.30) AS q1_recortes_30d,
            percentile_cont(0.75::double precision) WITHIN GROUP (ORDER BY (r.rendimiento_recortes_real_ratio::double precision)) FILTER (WHERE r.rendimiento_recortes_real_ratio >= 0.50 AND r.rendimiento_recortes_real_ratio <= 1.30) AS q3_recortes_30d
           FROM base_balance_diario r
          WHERE r.sublinea_id = b.sublinea_id AND r.fecha >= (b.fecha - 29) AND r.fecha <= b.fecha) stats ON true
     LEFT JOIN ( SELECT justificacion_rendimientos.fecha,
            justificacion_rendimientos.maestro_id,
            max(
                CASE
                    WHEN justificacion_rendimientos.base_rendimiento::text = 'LECHE'::text AND justificacion_rendimientos.tipo::text = 'Es normal'::text THEN 1
                    ELSE 0
                END) AS is_justificado_leche,
            max(
                CASE
                    WHEN justificacion_rendimientos.base_rendimiento::text = 'LECHE'::text AND justificacion_rendimientos.estado::text = 'Pendiente ERP'::text THEN 1
                    ELSE 0
                END) AS is_pendiente_erp_leche,
            max(
                CASE
                    WHEN justificacion_rendimientos.base_rendimiento::text = 'LECHE'::text THEN justificacion_rendimientos.texto
                    ELSE NULL::text
                END) AS justificacion_texto_leche,
            max(
                CASE
                    WHEN justificacion_rendimientos.base_rendimiento::text = 'CREMA'::text AND justificacion_rendimientos.tipo::text = 'Es normal'::text THEN 1
                    ELSE 0
                END) AS is_justificado_crema,
            max(
                CASE
                    WHEN justificacion_rendimientos.base_rendimiento::text = 'CREMA'::text AND justificacion_rendimientos.estado::text = 'Pendiente ERP'::text THEN 1
                    ELSE 0
                END) AS is_pendiente_erp_crema,
            max(
                CASE
                    WHEN justificacion_rendimientos.base_rendimiento::text = 'CREMA'::text THEN justificacion_rendimientos.texto
                    ELSE NULL::text
                END) AS justificacion_texto_crema,
            max(
                CASE
                    WHEN justificacion_rendimientos.base_rendimiento::text = 'RECORTES'::text AND justificacion_rendimientos.tipo::text = 'Es normal'::text THEN 1
                    ELSE 0
                END) AS is_justificado_recortes,
            max(
                CASE
                    WHEN justificacion_rendimientos.base_rendimiento::text = 'RECORTES'::text AND justificacion_rendimientos.estado::text = 'Pendiente ERP'::text THEN 1
                    ELSE 0
                END) AS is_pendiente_erp_recortes,
            max(
                CASE
                    WHEN justificacion_rendimientos.base_rendimiento::text = 'RECORTES'::text THEN justificacion_rendimientos.texto
                    ELSE NULL::text
                END) AS justificacion_texto_recortes
           FROM dwh_galan.justificacion_rendimientos
          GROUP BY justificacion_rendimientos.fecha, justificacion_rendimientos.maestro_id) jr ON b.fecha = jr.fecha AND b.sublinea_id::text = jr.maestro_id::text
  ORDER BY b.fecha DESC, b.sublinea_id;