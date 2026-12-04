from prefect import serve
from flows.ingestion.flow_master_ingestion import flow_master_ingestion
from flows.validation.flow_data_quality import flow_data_quality_check
from prefect.client.schemas.schedules import CronSchedule
from flows.transformations.flow_galan_update_invoice_status import flow_galan_update_invoice_status
from flows.transformations.flow_galan_load_movements import flow_galan_load_movements
from flows.transformations.flow_galan_update_costs import flow_galan_cost_updater
from flows.google_workspace.flow_sync_liquidaciones_gsheets import flow_sync_liquidaciones_gsheets
from flows.google_workspace.flow_report_generator_gdrive import flow_report_generator_gdrive
from flows.google_workspace.flow_sync_parametros_costos_referencias import flow_sync_maestros_parametros
from flows.google_workspace.flow_pull_production_bom import flow_pull_production_bom
from flows.ingestion.flow_on_demand_sync import flow_on_demand_sync
from flows.google_workspace.flow_sync_ficha_producto import flow_sync_ficha_producto
from flows.google_workspace.flow_sync_pesajes_produccion import flow_sync_pesajes_produccion
from flows.sharepoint.flow_sync_rendimientos_material_empaque import flow_sync_rendimientos_material_empaque
from flows.google_workspace.flow_push_google_workspace_masters import flow_push_google_workspace_masters
from flows.google_workspace.flow_sync_tablas_auxiliares_costos import flow_sync_tablas_auxiliares_costos
from flows.forecasting.flow_galan_balance_lowess import flow_galan_balance_lowess
from flows.google_workspace.flow_sync_auditoria_gsheets import flow_sync_maestro_gsheets, flow_sync_audit_logs_gsheets
from flows.google_workspace.flow_sync_distribuidores_gsheets import flow_sync_distribuidores_gsheets
from flows.google_workspace.flow_sync_vendedores_maestro_gsheets import flow_sync_vendedores_maestro_gsheets
from flows.ingestion.flow_sync_festivos import flow_sync_dim_festivos
from flows.forecasting.flow_galan_balance_sma import flow_galan_balance_sma
from flows.forecasting.flow_galan_abast_proyeccion import flow_galan_abast_proyeccion
from flows.google_workspace.flow_sync_rutas_personal_gsheets import flow_sync_rutas_personal_gsheets
from flows.google_workspace.flow_push_catalogos_comisiones import flow_push_catalogos_comisiones
from flows.google_workspace.flow_sync_conceptos_nomina import flow_sync_conceptos_nomina
from flows.google_workspace.flow_sync_cartera_dificil_cobro import flow_sync_cartera_dificil_cobro
from flows.google_workspace.flow_sync_config_alertas import flow_sync_config_alertas
from flows.telegram.flow_send_telegram_alerts import flow_send_telegram_alerts
from flows.google_workspace.flow_sync_parametros_salud_rutas import flow_sync_parametros_salud_rutas
from flows.google_workspace.flow_sync_alper_puc_clases import flow_sync_alper_puc_clases
from flows.transformations.flow_alper_sync_dim_cliente_scd2 import flow_alper_sync_dim_cliente_scd2
from flows.clustering.flow_clustering_activo import flow_clustering_activo
from flows.custom_logic.flow_evaluacion_visitas_activa import flow_evaluacion_visitas_activa
from flows.custom_logic.flow_logistica_autoventa_activa import flow_logistica_autoventa_activa
from flows.google_workspace.flow_sync_comentarios_cartera import flow_sync_comentarios_cartera
from flows.custom_logic.cost_tasks import flow_refresh_costos_ponderados

if __name__ == "__main__":
    print("🔧 Configurando servicios de ingestión ETL (Alper, Galán, GalánPrueba)...")

    # --- DESPLIEGUE 1: ALPER (En punto :00) ---
    deployment_alper = flow_master_ingestion.to_deployment(
        name="schedule-alper-2h",
        version="1.0",
        tags=["produccion", "alper"],
        schedule=CronSchedule(cron="0 */2 * * *", timezone="America/Bogota"),
        parameters={
            "modo": "2h",
            "empresa": "ALPER",
            "force_full_refresh_flow": False
        },
        description="Ingestión incremental para Industrias Alper"
    )

    # --- DESPLIEGUE 2: GALAN (Y cuarto :15) ---
    deployment_galan = flow_master_ingestion.to_deployment(
        name="schedule-galan-2h",
        version="1.0",
        tags=["produccion", "galan"],
        schedule=CronSchedule(cron="15 */2 * * *", timezone="America/Bogota"),
        parameters={
            "modo": "2h",
            "empresa": "GALAN",
            "force_full_refresh_flow": False
        },
        description="Ingestión incremental para Lácteos El Galán"
    )

    # --- DESPLIEGUE 3: GALAN PRUEBA (Y media :30) ---
    deployment_galan_prueba = flow_master_ingestion.to_deployment(
        name="schedule-galan-prueba-2h",
        version="1.0",
        tags=["pruebas", "galan_prueba"],
        schedule=CronSchedule(cron="30 */2 * * *", timezone="America/Bogota"),
        parameters={
            "modo": "2h",
            "empresa": "GALANPRUEBA",
            "force_full_refresh_flow": False
        },
        description="Ingestión incremental para Galán (Ambiente Pruebas)"
    )

    # --- DESPLIEGUE 4: AUDITORÍA NOCTURNA (1:00 AM) ---
    deployment_validator = flow_data_quality_check.to_deployment(
        name="schedule-data-quality-nightly",
        version="1.0",
        tags=["calidad", "auditoria"],
        schedule=CronSchedule(cron="0 1 * * *", timezone="America/Bogota"),
        parameters={},
        description="Auditoría Financiera y de Volumen (SQL vs Postgres)"
    )

    # --- DEPLIEGUE 5: GSHEETS (AUDIT LOGS) (*/5) ---
    deployment_gs_logs = flow_sync_audit_logs_gsheets.to_deployment(
        name="schedule-gs-logs-5min",
        version="1.0",
        tags=["gsheets", "produccion"],
        schedule=CronSchedule(cron="*/5 6-19 * * *", timezone="America/Bogota"),
        description="Sincronización Logs Auditoría (6AM - 7PM)"
    )

    # --- DEPLIEGUE 6: GSHEETS (MAESTRO) (0 */2) ---
    deployment_gs_maestro = flow_sync_maestro_gsheets.to_deployment(
        name="schedule-gs-maestro-2h",
        version="1.0",
        tags=["gsheets", "produccion"],
        schedule=CronSchedule(cron="0 */2 * * *", timezone="America/Bogota"),
        description="Sincronización Maestro Cuentas"
    )

    # --- DESPLIEGUE 8: GALAN NOCTURNO (FULL REFRESH & SCD2 ORIGINAL) ---
    deployment_galan_nightly = flow_master_ingestion.to_deployment(
        name="schedule-galan-nightly",
        version="1.0",
        tags=["produccion", "galan", "hr", "daily"],
        schedule=CronSchedule(cron="0 23 * * *", timezone="America/Bogota"),
        parameters={
            "modo": "daily",
            "empresa": "GALAN",
            "force_full_refresh_flow": False
        },
        description="Carga Diaria y Procesos SCD2 (Busca etiqueta 'daily')"
    )

    # --- DESPLIEGUE 9: SHAREPOINT (DISTRIBUIDORES) (DIARIO 5:00 AM) ---
    deployment_gs_distribuidores = flow_sync_distribuidores_gsheets.to_deployment(
        name="schedule-gs-distribuidores-daily",
        version="1.0",
        tags=["sharepoint", "produccion", "maestros"],
        schedule=CronSchedule(cron="0 5 * * *", timezone="America/Bogota"),
        description="Sincronización diaria de Distribuidores (Vendedores)"
    )

    # -- DESPLIEGUE 10: FULL REFRESH NOCTURNO FORZADO (00:30 AM)
    deployment_nightly_full_refresh = flow_master_ingestion.to_deployment(
        name="schedule-galan-nightly-full-refresh",
        version="2.0",
        tags=["produccion", "galan", "full_refresh"],
        schedule=CronSchedule(cron="30 0 * * *", timezone="America/Bogota"),
        parameters={
            "modo": "daily_full_refresh",
            "empresa": "ALL",
            "force_full_refresh_flow": True
        },
        description="Full refresh nocturno forzado para Facturas, Planillas, etc."
    )

    # =========================================================================
    #            ORQUESTACIÓN FINANCIERA (NRT: Lunes a Domingo, 7 AM a 7 PM)
    # =========================================================================

    # [PASO 0] Minutos: 0, 5, 10... (Sincronizar GSHEETS)
    deployment_gs_liquidaciones = flow_sync_liquidaciones_gsheets.to_deployment(
        name="schedule-gs-liquidaciones-5min-bizhours",
        version="1.2",
        tags=["gsheets", "produccion", "financiero", "nrt"],
        schedule=CronSchedule(cron="*/5 7-19 * * *", timezone="America/Bogota"),
        description="Paso 0: Sincronización GS (Cabeceras, Cobros, Parches)."
    )

    # [PASO 1] Minutos: 1, 6, 11... (Actualizar Estados y Parches)
    deployment_galan_status = flow_galan_update_invoice_status.to_deployment(
        name="schedule-galan-invoice-status-5min-bizhours",
        version="1.2",
        tags=["produccion", "galan", "financiero", "transformacion", "nrt"],
        schedule=CronSchedule(cron="1,6,11,16,21,26,31,36,41,46,51,56 7-19 * * *", timezone="America/Bogota"),
        description="Paso 1: Actualización Estados Factura (Aplica parches)."
    )

    # [PASO 2] Minutos: 2, 7, 12... (Cargar Movimientos)
    deployment_galan_movements = flow_galan_load_movements.to_deployment(
        name="schedule-galan-movements-5min-bizhours",
        version="1.2",
        tags=["produccion", "galan", "financiero", "transformacion", "nrt"],
        schedule=CronSchedule(cron="2,7,12,17,22,27,32,37,42,47,52,57 7-19 * * *", timezone="America/Bogota"),
        description="Paso 2: Carga de líneas (Inmutables) de Facturas, NC y Ajustes."
    )

    # [PASO 3] Minutos: 3, 8, 13... (Robot de Costos)
    deployment_galan_costs = flow_galan_cost_updater.to_deployment(
        name="schedule-galan-cost-robot-5min-bizhours",
        version="1.2",
        tags=["produccion", "galan", "financiero", "api", "nrt"],
        schedule=CronSchedule(cron="3,8,13,18,23,28,33,38,43,48,53,58 7-19 * * *", timezone="America/Bogota"),
        description="Paso 3: Robot consulta API ERP y calcula Utilidad Neta."
    )

    # [PASO 4] Minutos: 4, 9, 14... (Informes)
    deployment_report_generator = flow_report_generator_gdrive.to_deployment(
        name="schedule-report-generator-5min",
        version="1.0",
        tags=["sharepoint", "produccion", "reportes"],
        schedule=CronSchedule(cron="4,9,14,19,24,29,34,39,44,49,54,59 7-19 * * *", timezone="America/Bogota"),
        description="Generación de reportes con offset de 4 min entre 7:00 AM y 7:59 PM"
    )

    # --- DESPLIEGUE 16: MAESTRO VENDEDORES PARA AUDITORÍA (GSHEETS) ---
    deployment_gs_vendedores_maestro = flow_sync_vendedores_maestro_gsheets.to_deployment(
        name="schedule-gs-vendedores-maestro-daily",
        version="1.0",
        tags=["google_sheets", "auditoria", "maestros"],
        schedule=CronSchedule(cron="10 5 * * *", timezone="America/Bogota"),
        description="Sincronización completa de vendedores desde GSheets para auditoría contra ERP."
    )

    # --- DESPLIEGUE 17: Sincronización diaria Rutas Mercaderistas ---
    deployment_gw_rutas_personal = flow_sync_rutas_personal_gsheets.to_deployment(
        name="schedule-gw-rutas-personal-daily",
        version="1.0",
        tags=["google_workspace", "produccion", "rrhh"],
        schedule=CronSchedule(cron="0 4 * * *", timezone="America/Bogota"),
        description="Sincronización diaria de Rutas de Personal a las 04:00 AM"
    )

    # --- DESPLIEGUE 18 y 19: GOOGLE WORKSPACE (PARAMETROS Y ESTANDARIZACION COSTOS) (DIARIO 4:00 AM) ---
    deployment_gw_parametros_estandarizacion = flow_sync_maestros_parametros.to_deployment(
        name="schedule-gw-parametros-estandarizacion-daily",
        version="1.0",
        tags=["google_workspace", "produccion", "maestros", "financiero"],
        schedule=CronSchedule(cron="0 4 * * *", timezone="America/Bogota"),
        description="Sincronización diaria de parámetros generales y tipos de leche desde GSheets"
    )

    # --- DESPLIEGUE 21: PULL - RECETAS (BOM) A DWH (4:05 AM) ---
    deployment_pull_bom = flow_pull_production_bom.to_deployment(
        name="schedule-pull-production-bom-daily",
        version="1.0",
        tags=["sharepoint", "produccion", "bom"],
        schedule=CronSchedule(cron="5 4 * * *", timezone="America/Bogota"),
        description="Extracción de las fichas técnicas (recetas) definidas por el cliente en SharePoint."
    )

    # --- DESPLIEGUE 23: Inicialización de Tablas On-Demand ---
    deployment_manual = flow_on_demand_sync.to_deployment(
        name="on-demand-table-sync",
        tags=["mantenimiento", "manual"],
        parameters={
            "table_name": "Terceros",
            "company": "GALAN"
        },
        description="Inicializa tablas nuevas o fuerza la carga de una tabla específica."
    )

    # --- DESPLIEGUE 25: PULL - FICHA TECNICA EMPAQUE (5:00 AM) ---
    deployment_pull_ficha_producto = flow_sync_ficha_producto.to_deployment(
        name="schedule-pull-ficha-producto-daily",
        version="1.0",
        tags=["sharepoint", "produccion", "bom"],
        schedule=CronSchedule(cron="0 5 * * *", timezone="America/Bogota"),
        description="Extracción diaria de la ficha técnica de productos desde SharePoint a DWH."
    )

    # --- DESPLIEGUE 31: PULL - TABLAS AUXILIARES COSTOS (GSHEETS) (4:15 AM) ---
    deployment_pull_auxiliares_costos = flow_sync_tablas_auxiliares_costos.to_deployment(
        name="schedule-pull-auxiliares-costos-daily",
        version="1.0",
        tags=["google_workspace", "produccion", "financiero", "maquila", "costos"],
        schedule=CronSchedule(cron="15 4 * * *", timezone="America/Bogota"),
        description="Extracción unificada de Categorías, Áreas Producción y Maquila desde GSheets."
    )

    # --- DESPLIEGUE 28: PULL - RENDIMIENTOS MATERIAL EMPAQUE (4:10 AM) ---
    # deployment_pull_rendimientos_empaque = flow_sync_rendimientos_material_empaque.to_deployment(
    #     name="schedule-pull-rendimientos-empaque-daily",
    #     version="1.0",
    #     tags=["sharepoint", "produccion", "bom", "rendimientos"],
    #     schedule=CronSchedule(cron="10 4 * * *", timezone="America/Bogota"),
    #     description="Extracción diaria (04:10 AM) de rendimientos de material de empaque desde SharePoint."
    # )

    # --- DESPLIEGUE 29: PUSH - MAESTROS A GOOGLE WORKSPACE (4:20 AM) ---
    deployment_push_gw_masters = flow_push_google_workspace_masters.to_deployment(
        name="schedule-push-gw-masters-daily",
        version="1.0",
        tags=["google_workspace", "maestros", "reverse-etl"],
        schedule=CronSchedule(cron="20 4 * * *", timezone="America/Bogota"),
        description="Push diario (04:20 AM) de Sublíneas, Productos y Componentes hacia Google Sheets."
    )

    # --- DESPLIEGUE 30: SYNC PESAJES PRODUCCION (4:30 AM) ---
    deployment_pesajes_produccion = flow_sync_pesajes_produccion.to_deployment(
        name="sync-pesajes-produccion-gsheets",
        version="1.0",
        tags=["google_sheets", "produccion", "pesajes"],
        schedule=CronSchedule(cron="30 4 * * *", timezone="America/Bogota"),
        description="Sincroniza pesajes desde Google Sheets y refresca MV ELT."
    )

    # --- DESPLIEGUE 32: GALAN LOWESS FORECASTING (5:25 AM) ---
    deployment_lowess = flow_galan_balance_lowess.to_deployment(
        name="schedule-galan-balance-lowess-daily",
        version="1.0",
        tags=["forecasting", "produccion", "galan", "lowess"],
        schedule=CronSchedule(cron="25 5 * * *", timezone="America/Bogota"),
        description="Cálculo tensorial multiescala LOWESS para balance de abastecimiento diario."
    )

    # --- DESPLIEGUE 33: FESTIVOS Y EXCEPCIONES (DIARIO 4:25 AM) ---
    deployment_festivos_co_daily = flow_sync_dim_festivos.to_deployment(
        name="schedule-festivos-co-daily",
        version="1.1",
        tags=["parametros", "produccion", "calendario"],
        schedule=CronSchedule(cron="25 4 * * *", timezone="America/Bogota"),
        description="Sincronización diaria (04:25 AM) de festivos y excepciones (GSheets)."
    )
    # --- DESPLIEGUE 34: GALAN SMA FORECASTING (5:25 AM) ---
    deployment_sma = flow_galan_balance_sma.to_deployment(
        name="schedule-galan-balance-sma-daily",
        version="1.0",
        tags=["forecasting", "produccion", "galan", "sma"],
        schedule=CronSchedule(cron="25 5 * * *", timezone="America/Bogota"),
        description="Cálculo Simple Moving Average (SMA) para balance de abastecimiento."
    )

    # --- DESPLIEGUE 35: PUSH - CATALOGOS COMISIONES (3:00 AM) ---
    deployment_push_catalogos = flow_push_catalogos_comisiones.to_deployment(
        name="schedule-push-catalogos-comisiones-daily",
        version="1.0",
        tags=["google_sheets", "reverse-etl", "comisiones"],
        schedule=CronSchedule(cron="0 3 * * *", timezone="America/Bogota"),
        description="Push diario (03:00 AM) de catálogos (Sublíneas, Marcas) a GSheets para comisiones."
    )

    # --- DESPLIEGUE 36: PULL - CONCEPTOS NOMINA (GSHEETS) (4:35 AM) ---
    deployment_pull_conceptos_nomina = flow_sync_conceptos_nomina.to_deployment(
        name="schedule-pull-conceptos-nomina-daily",
        version="1.0",
        tags=["google_workspace", "produccion", "nomina", "costos"],
        schedule=CronSchedule(cron="35 4 * * *", timezone="America/Bogota"),
        description="Extracción diaria (04:35 AM) de DimConceptosNómina desde GSheets a DWH."
    )

    deployment_cartera_dificil_cobro = flow_sync_cartera_dificil_cobro.to_deployment(
        name="schedule-cartera-dificil-cobro-daily",
        version="1.0",
        cron="15 3 * * *",
        tags=["gsheets", "cartera", "daily"]
    )

    deployment_sync_config_alertas = flow_sync_config_alertas.to_deployment(
        name="schedule-pull-config-alertas-cep",
        version="1.0",
        tags=["google_workspace", "telegram", "alertas", "produccion"],
        schedule=CronSchedule(cron="0 6 * * *", timezone="America/Bogota"),
        description="Extracción diaria (06:00 AM) de la parametrización de Bots, Destinatarios y Queries desde GSheets."
    )

    deployment_send_telegram_alerts = flow_send_telegram_alerts.to_deployment(
        name="schedule-push-telegram-alertas-cep",
        version="1.0",
        tags=["telegram", "produccion", "alertas", "push"],
        # Ajustado: El 1-5 al final indica de Lunes a Viernes
        schedule=CronSchedule(cron="0 7 * * 1-5", timezone="America/Bogota"),
        description="Evaluación del motor SQL y disparo multicast a las 7:00 AM (Lunes a Viernes)."
    )


    deployment_sync_alper_puc_clases = flow_sync_alper_puc_clases.to_deployment(
        name="google-sheets-alper-puc-clases-sync",
        schedule=CronSchedule(cron="0 6 * * *", timezone="America/Bogota"),
        tags=["google_sheets", "parametros", "alper", "finanzas"],
        description="Sincroniza diariamente el maestro y clasificacion PUC Alper desde GSheets a DWH."
    )

    deployment_sync_parametros_salud_rutas = flow_sync_parametros_salud_rutas.to_deployment(
        name="google-sheets-parametros-salud-rutas-sync",
        schedule=CronSchedule(cron="0 6 * * *", timezone="America/Bogota"),
        tags=["google_sheets", "parametros", "alper"],
        description="Sincroniza diariamente los parametros y escalas del Indice de Salud de Rutas desde GSheets."
    )

    deployment_clustering_activo = flow_clustering_activo.to_deployment(
        name="schedule-alper-clustering-activo-daily",
        version="1.0",
        tags=["alper", "clustering", "produccion", "daily"],
        schedule=CronSchedule(cron="15 6 * * *", timezone="America/Bogota"),
        description="Clustering K-Means 2D y segmentación de clientes autoventa de calle para el mes en curso (MTD)."
    )

    deployment_evaluacion_visitas_activa = flow_evaluacion_visitas_activa.to_deployment(
        name="schedule-alper-evaluacion-visitas-activa-daily",
        version="1.0",
        tags=["alper", "visitas", "produccion", "daily"],
        schedule=CronSchedule(cron="15 6 * * *", timezone="America/Bogota"),
        description="Cálculo diario de cuotas fraccionales y evaluación de visitas efectivas para el mes en curso (MTD)."
    )

    # --- DESPLIEGUE: SCD TIPO 2 CLIENTES ALPER (Diario 6:00 AM) ---
    deployment_sync_dim_cliente_scd2 = flow_alper_sync_dim_cliente_scd2.to_deployment(
        name="schedule-alper-sync-dim-cliente-scd2-daily",
        version="1.0",
        tags=["alper", "scd2", "clientes", "produccion", "daily"],
        schedule=CronSchedule(cron="0 6 * * *", timezone="America/Bogota"),
        description="Sincronización diaria SCD Tipo 2 para la Dimensión Clientes Alper."
    )

    deployment_alper_logistica_activa = flow_logistica_autoventa_activa.to_deployment(
        name="schedule-alper-logistica-autoventa-mtd",
        version="1.0",
        tags=["alper", "logistica", "produccion", "mtd", "daily"],
        schedule=CronSchedule(cron="30 6 * * *", timezone="America/Bogota"),
        description="Consolidación logística diaria MTD con concentración de bloques (L-M, J-V) para Rutas Viajeras y Medellín."
    )

    # --- DESPLIEGUE 35: GSHEETS (COMENTARIOS CARTERA GALÁN) (Diario 6:30 AM) ---
    deployment_comentarios_cartera = flow_sync_comentarios_cartera.to_deployment(
        name="schedule-comentarios-cartera-2h",
        version="1.0",
        tags=["gsheets", "produccion", "cartera", "galan"],
        schedule=CronSchedule(cron="30 6 * * *", timezone="America/Bogota"),
        description="Sincronización Comentarios de Cartera Galán (Google Sheets) - Diario 6:30 AM"
    )

    # --- DESPLIEGUE 36: REFRESH COSTOS Y RENTABILIDAD DWH (ON-DEMAND) ---
    deployment_costos_dwh = flow_refresh_costos_ponderados.to_deployment(
        name="on-demand-refresh-costos-ponderados-dwh",
        version="1.0",
        tags=["costos", "rentabilidad", "dwh", "manual"],
        description="Refresco bajo demanda de dwh.mat_costo_ponderado_mensual y dwh.mat_productocrossmap."
    )


    # --- DESPLIEGUE: GALAN ABASTECIMIENTO PILAR PROYECCION DIARIA (5:30 AM) ---
    deployment_galan_abast_proyeccion = flow_galan_abast_proyeccion.to_deployment(
        name="schedule-galan-abast-proyeccion-daily",
        version="1.0",
        tags=["produccion", "galan", "abastecimiento", "forecasting", "daily"],
        schedule=CronSchedule(cron="30 5 * * *", timezone="America/Bogota"),
        description="Recálculo diario causal de dwh_galan.fact_abast_proyeccion (h=1..28) tras ingesta y vistas Pilar."
    )

    # --- ACTIVAR SERVICIOS ---
    print("🛰️  Levantando proceso de escucha unificado...")
    serve(
        deployment_alper,
        deployment_galan,
        deployment_galan_prueba,
        deployment_validator,
        deployment_gs_logs,
        deployment_gs_maestro,
        deployment_galan_nightly,
        deployment_gs_distribuidores,
        deployment_nightly_full_refresh,
        deployment_gs_liquidaciones,
        deployment_galan_status,
        deployment_galan_movements,
        deployment_galan_costs,
        deployment_report_generator,
        deployment_gs_vendedores_maestro,
        deployment_gw_rutas_personal,
        deployment_gw_parametros_estandarizacion,
        deployment_manual,
        deployment_pull_bom,
        deployment_pull_ficha_producto,
        deployment_pull_auxiliares_costos,
        deployment_push_gw_masters,
        deployment_pesajes_produccion,
        deployment_lowess,
        deployment_festivos_co_daily,
        deployment_sma,
        deployment_push_catalogos,
        deployment_pull_conceptos_nomina,
        deployment_cartera_dificil_cobro,
        deployment_sync_config_alertas,
        deployment_send_telegram_alerts,
        deployment_sync_alper_puc_clases,
        deployment_sync_parametros_salud_rutas,
        deployment_clustering_activo,
        deployment_evaluacion_visitas_activa,
        deployment_alper_logistica_activa,
        deployment_sync_dim_cliente_scd2,
        deployment_comentarios_cartera,
        deployment_costos_dwh,
        deployment_galan_abast_proyeccion
    )
