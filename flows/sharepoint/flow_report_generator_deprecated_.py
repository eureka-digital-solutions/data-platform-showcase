import os
import io
import pandas as pd
from datetime import datetime
from sqlalchemy import text
from prefect import flow, task, get_run_logger
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential
from openpyxl.utils import get_column_letter
from openpyxl.styles import Font, Alignment
from openpyxl.drawing.image import Image as OpenpyxlImage
from PIL import Image as PILImage
from dotenv import load_dotenv

from src.extraction.database import get_dwh_engine

load_dotenv()

# --- CONFIGURACIÓN SHAREPOINT ---
CLIENT_ID = os.getenv("SP_CLIENT_ID")
CLIENT_SECRET = os.getenv("SP_CLIENT_SECRET")
SITE_URL = os.getenv("SP_SITE_URL")
SP_TARGET_FOLDER = "/sites/BI_Fuentes_Datos/Documentos compartidos/Informes_Liquidacion"


@task(name="1. Buscar Liquidaciones Pendientes")
def get_pending_liquidations():
    logger = get_run_logger()
    engine = get_dwh_engine()

    sql_lock = text("""
        WITH candidatos AS (
            SELECT 
                mv.consecutivo_liquidacion, 
                mv.distribuidor_nombre,
                mv.id_estado_liquidacion
            FROM dwh_galan.vw_pbi_dim_liquidaciones mv
            LEFT JOIN dwh_galan.control_informes_liquidaciones ctrl 
                ON mv.consecutivo_liquidacion = ctrl.consecutivo_liquidacion
            WHERE mv.id_estado_liquidacion IN (2, 3, 4, 5)
              AND (
                  ctrl.estado_informe IS NULL 
                  OR ctrl.estado_informe = 'ERROR'
                  OR (mv.id_estado_liquidacion IN (2, 3, 4) AND ctrl.estado_informe != 'GENERANDO')
                  OR (mv.id_estado_liquidacion = 5 AND ctrl.estado_informe != 'DEFINITIVO' AND ctrl.estado_informe != 'GENERANDO')
              )
            LIMIT 5
        )
        INSERT INTO dwh_galan.control_informes_liquidaciones (consecutivo_liquidacion, estado_informe)
        SELECT consecutivo_liquidacion, 'GENERANDO' FROM candidatos
        ON CONFLICT (consecutivo_liquidacion) 
        DO UPDATE SET estado_informe = 'GENERANDO'
        RETURNING consecutivo_liquidacion, 
                  (SELECT distribuidor_nombre FROM candidatos c WHERE c.consecutivo_liquidacion = dwh_galan.control_informes_liquidaciones.consecutivo_liquidacion),
                  (SELECT id_estado_liquidacion FROM candidatos c WHERE c.consecutivo_liquidacion = dwh_galan.control_informes_liquidaciones.consecutivo_liquidacion);
    """)

    pendientes = []
    with engine.begin() as conn:
        result = conn.execute(sql_lock).fetchall()
        for row in result:
            pendientes.append({"consecutivo": row[0], "distribuidor": row[1], "id_estado": row[2]})

    logger.info(f"🔍 Encontrados {len(pendientes)} informes para procesar.")
    return pendientes


@task(name="2. Generar Body y Sobrescribir en SP")
def generate_and_upload(pendientes: list):
    if not pendientes: return []

    logger = get_run_logger()
    engine = get_dwh_engine()
    ctx = ClientContext(SITE_URL).with_credentials(ClientCredential(CLIENT_ID, CLIENT_SECRET))

    sql_body = text("""
        SELECT 
            utl.factura_codigo as "Documento", 
            t.razonsocial as "Cliente", 
            utl.fecha_movimiento::DATE as "Fecha", 
            p.productonombre as "Producto", 
            utl.valor_neto_total as "Total Valor", 
            utl.utilidad as "Total Utilidad" 
        FROM dwh_galan.vw_pbi_utilidad_asignada utl
        LEFT JOIN arcoerp_galanerp.producto p ON p.productoid = utl.producto_id
        LEFT JOIN arcoerp_galanerp.cliente clt ON clt.clienteid = utl.cliente_id
        LEFT JOIN arcoerp_galanerp.terceros t ON t.terceroid = clt.clienteterceroid
        WHERE consecutivo_liquidacion = :consecutivo
        ORDER BY utl.fecha_movimiento ASC;
    """)

    # Definición de estilos restaurada
    bold_font = Font(bold=True)
    title_font = Font(bold=True, size=14)
    right_align = Alignment(horizontal='right')
    currency_format = '$ #,##0.00'
    pct_format = '0.00%'

    project_root = os.path.dirname(os.path.dirname(os.path.dirname(__file__)))
    logo_path = os.path.join(project_root, "assets", "logo_galan.jpg")

    resultados = []
    for item in pendientes:
        consecutivo = item["consecutivo"]
        id_estado = item["id_estado"]
        nombre_original = str(item["distribuidor"])
        distribuidor_archivo = nombre_original.replace(" ", "_").replace("/", "_")
        etiqueta = "DEFINITIVO" if id_estado == 5 else "BORRADOR"

        try:
            with engine.connect() as conn:
                df_body = pd.read_sql(sql_body, conn, params={"consecutivo": consecutivo})

            if df_body.empty: raise ValueError("Consulta sin datos.")

            df_body['Fecha'] = pd.to_datetime(df_body['Fecha']).dt.strftime('%Y-%m-%d')
            suma_total_valor = df_body["Total Valor"].sum()
            suma_total_utilidad = df_body["Total Utilidad"].sum()
            porcentaje_utilidad = (suma_total_utilidad / suma_total_valor) if suma_total_valor > 0 else 0

            output = io.BytesIO()
            with pd.ExcelWriter(output, engine='openpyxl') as writer:
                df_body.to_excel(writer, index=False, sheet_name='Liquidacion', startrow=6)
                worksheet = writer.sheets['Liquidacion']

                # --- DISEÑO DEL ENCABEZADO RESTAURADO ---
                worksheet['A1'] = f"Lácteos El Galán S.A. - {etiqueta}"
                worksheet['A1'].font = title_font
                worksheet['E1'] = "Liquidación No."
                worksheet['E1'].font = title_font
                worksheet['E1'].alignment = right_align
                worksheet['F1'] = consecutivo
                worksheet['F1'].font = title_font
                worksheet['F1'].alignment = right_align

                worksheet.merge_cells('A2:A5')

                # Restaurar lógica de logo con margen
                if os.path.exists(logo_path):
                    original_img = PILImage.open(logo_path).convert("RGBA")
                    margen_izq = int(original_img.width * 0.15)
                    img_con_margen = PILImage.new("RGBA", (original_img.width + margen_izq, original_img.height),
                                                  (255, 255, 255, 0))
                    img_con_margen.paste(original_img, (margen_izq, 0))
                    img_bytes = io.BytesIO()
                    img_con_margen.save(img_bytes, format="PNG")
                    img_bytes.seek(0)
                    img = OpenpyxlImage(img_bytes)
                    img.height, img.width = 80, 80 + (80 * 0.15)
                    worksheet.add_image(img, 'A2')

                # Metadatos y Totales con Formato
                worksheet['B2'], worksheet['C2'] = "NIT", "900.062.741-1"
                worksheet['B2'].font = bold_font
                worksheet['B3'], worksheet['C3'] = "Fecha Rep.", datetime.now().strftime('%d/%m/%Y %H:%M')
                worksheet['B4'], worksheet['C4'] = "Tercero", nombre_original

                worksheet['E3'], worksheet['F3'] = "Total", suma_total_valor
                worksheet['F3'].number_format = currency_format
                worksheet['E4'], worksheet['F4'] = "Utilidad", suma_total_utilidad
                worksheet['F4'].number_format = currency_format
                worksheet['E5'], worksheet['F5'] = "% Utilidad", porcentaje_utilidad
                worksheet['F5'].number_format = pct_format
                for cell in ['E3', 'E4', 'E5']: worksheet[cell].font = bold_font

                # --- FORMATEO DE TABLA Y AUTO-AJUSTE RESTAURADO ---
                for col_num in range(1, 7):
                    worksheet.cell(row=7, column=col_num).font = bold_font

                for row_num in range(8, 8 + len(df_body)):
                    worksheet.cell(row=row_num, column=5).number_format = currency_format
                    worksheet.cell(row=row_num, column=6).number_format = currency_format

                for idx, col in enumerate(df_body.columns):
                    max_len = max(df_body[col].astype(str).map(len).max(), len(str(col))) + 2
                    worksheet.column_dimensions[get_column_letter(idx + 1)].width = min(max_len, 50)

                worksheet.column_dimensions['A'].width = 18
                worksheet.column_dimensions['E'].width = 18
                worksheet.column_dimensions['F'].width = 20

            # Sobrescritura en SharePoint
            file_name = f"Liquidacion_{str(consecutivo).zfill(3)}_{distribuidor_archivo}.xlsx"
            target_folder = ctx.web.get_folder_by_server_relative_url(SP_TARGET_FOLDER)
            uploaded_file = target_folder.upload_file(file_name, output.getvalue())
            ctx.execute_query()

            resultados.append({
                "consecutivo": consecutivo, "estado_informe": etiqueta,
                "url": f"https://elgalan.sharepoint.com{uploaded_file.serverRelativeUrl}?web=1", "error": None
            })
        except Exception as e:
            logger.error(f"❌ Error en cons. {consecutivo}: {e}")
            resultados.append({"consecutivo": consecutivo, "estado_informe": "ERROR", "url": None, "error": str(e)})
    return resultados


@task(name="3. Actualizar Estado Final")
def update_final_status(resultados: list):
    if not resultados: return
    engine = get_dwh_engine()
    with engine.begin() as conn:
        for res in resultados:
            conn.execute(text("""
                UPDATE dwh_galan.control_informes_liquidaciones
                SET estado_informe = :est, url_sharepoint = :url, fecha_generacion = NOW(), mensaje_error = :err
                WHERE consecutivo_liquidacion = :cons
            """), {"est": res["estado_informe"], "url": res["url"], "err": res["error"], "cons": res["consecutivo"]})


@flow(name="Reportes: Generador de Informes (Corregido)")
def flow_report_generator():
    pendientes = get_pending_liquidations()
    resultados = generate_and_upload(pendientes)
    update_final_status(resultados)


if __name__ == "__main__":
    flow_report_generator()