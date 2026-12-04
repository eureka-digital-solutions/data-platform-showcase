import os
import io
import pandas as pd
from datetime import datetime
from sqlalchemy import text
from prefect import flow, task, get_run_logger
from openpyxl.utils import get_column_letter
from openpyxl.styles import Font, Alignment
from openpyxl.drawing.image import Image as OpenpyxlImage
from PIL import Image as PILImage
from dotenv import load_dotenv, find_dotenv

from src.extraction.database import get_dwh_engine

# --- CONFIGURACIÓN GOOGLE DRIVE ---
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseUpload

env_path = find_dotenv()
load_dotenv(env_path)

PROJECT_ROOT = os.path.dirname(env_path) if env_path else os.path.dirname(os.path.dirname(os.path.dirname(__file__)))
OAUTH_CLIENT_SECRET_FILE = os.path.join(PROJECT_ROOT, "credentials", "client_secret.json")
OAUTH_TOKEN_FILE = os.path.join(PROJECT_ROOT, "credentials", "token.json")
GDRIVE_TARGET_FOLDER_ID = "1rakAAw7Dj8esrti1rsAIIGEis_cyQ2Cw"


def get_gdrive_service():
    SCOPES = ['https://www.googleapis.com/auth/drive']
    creds = None

    # 1. Intentar cargar el token previamente guardado
    if os.path.exists(OAUTH_TOKEN_FILE):
        creds = Credentials.from_authorized_user_file(OAUTH_TOKEN_FILE, SCOPES)

    # 2. Si no hay credenciales válidas, autorizar
    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            if not os.path.exists(OAUTH_CLIENT_SECRET_FILE):
                raise FileNotFoundError(f"¡Atención! No se encontró el archivo: {OAUTH_CLIENT_SECRET_FILE}")

            flow = InstalledAppFlow.from_client_secrets_file(OAUTH_CLIENT_SECRET_FILE, SCOPES)
            creds = flow.run_local_server(port=0)

        # 3. Guardar las credenciales para la próxima ejecución
        with open(OAUTH_TOKEN_FILE, 'w') as token:
            token.write(creds.to_json())

    return build('drive', 'v3', credentials=creds)


@task(name="1. Buscar Liquidaciones Pendientes")
def get_pending_liquidations():
    logger = get_run_logger()
    engine = get_dwh_engine()

    # Modificado para incluir el backfill de SharePoint o links nulos/errores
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
                  OR ctrl.url_sharepoint LIKE '%sharepoint.com%'
                  OR (mv.id_estado_liquidacion IN (2, 3, 4) AND ctrl.estado_informe != 'GENERANDO')
                  OR (mv.id_estado_liquidacion = 5 AND ctrl.estado_informe != 'DEFINITIVO' AND ctrl.estado_informe != 'GENERANDO')
              )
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


@task(name="2. Generar Body y Sobrescribir en GDrive")
def generate_and_upload(pendientes: list):
    if not pendientes: return []

    logger = get_run_logger()
    engine = get_dwh_engine()

    try:
        drive_service = get_gdrive_service()
    except Exception as e:
        logger.error(f"❌ Error al autenticar con Google Drive: {e}")
        return [{"consecutivo": p["consecutivo"], "estado_informe": "ERROR", "url": None,
                 "error": f"Drive Auth Error: {str(e)}"} for p in pendientes]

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

    bold_font = Font(bold=True)
    title_font = Font(bold=True, size=14)
    right_align = Alignment(horizontal='right')
    currency_format = '$ #,##0.00'
    pct_format = '0.00%'

    logo_path = os.path.join(PROJECT_ROOT, "assets", "logo_galan.jpg")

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

                worksheet['A1'] = f"Lácteos El Galán S.A. - {etiqueta}"
                worksheet['A1'].font = title_font
                worksheet['E1'] = "Liquidación No."
                worksheet['E1'].font = title_font
                worksheet['E1'].alignment = right_align
                worksheet['F1'] = consecutivo
                worksheet['F1'].font = title_font
                worksheet['F1'].alignment = right_align

                worksheet.merge_cells('A2:A5')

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

            # Subir a Google Drive
            file_name = f"Liquidacion_{str(consecutivo).zfill(3)}_{distribuidor_archivo}.xlsx"
            logger.info(f"Subiendo {file_name} a Google Drive...")

            output.seek(0)
            file_metadata = {
                'name': file_name,
                'parents': [GDRIVE_TARGET_FOLDER_ID]
            }
            media = MediaIoBaseUpload(output,
                                      mimetype='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                                      resumable=True)

            # Buscar si el archivo ya existe en esa carpeta para sobreescribirlo o crear uno nuevo
            query = f"name='{file_name}' and '{GDRIVE_TARGET_FOLDER_ID}' in parents and trashed=false"
            existing_files = drive_service.files().list(q=query, fields='files(id)', supportsAllDrives=True,
                                                        includeItemsFromAllDrives=True).execute().get('files', [])

            if existing_files:
                file_id = existing_files[0]['id']
                uploaded_file = drive_service.files().update(
                    fileId=file_id,
                    media_body=media,
                    fields='id, webViewLink',
                    supportsAllDrives=True
                ).execute()
            else:
                uploaded_file = drive_service.files().create(
                    body=file_metadata,
                    media_body=media,
                    fields='id, webViewLink',
                    supportsAllDrives=True
                ).execute()

            url_drive = uploaded_file.get('webViewLink')

            resultados.append({
                "consecutivo": consecutivo, "estado_informe": etiqueta,
                "url": url_drive, "error": None
            })
            logger.info(f"✅ Subido exitosamente: {url_drive}")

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
            # Reutilizamos url_sharepoint para alojar el link de Google Drive (manteniendo el esquema de BD)
            conn.execute(text("""
                UPDATE dwh_galan.control_informes_liquidaciones
                SET estado_informe = :est, url_sharepoint = :url, fecha_generacion = NOW(), mensaje_error = :err
                WHERE consecutivo_liquidacion = :cons
            """), {"est": res["estado_informe"], "url": res["url"], "err": res["error"], "cons": res["consecutivo"]})


@flow(name="Reportes: Generador de Informes (GDrive)")
def flow_report_generator_gdrive():
    pendientes = get_pending_liquidations()
    resultados = generate_and_upload(pendientes)
    update_final_status(resultados)


if __name__ == "__main__":
    flow_report_generator_gdrive()
