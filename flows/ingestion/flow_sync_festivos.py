import io
import os
import pandas as pd
import holidays
from datetime import datetime
from prefect import flow, task, get_run_logger
from googleapiclient.discovery import build
from google.oauth2.credentials import Credentials
from google.oauth2 import service_account
from googleapiclient.http import MediaIoBaseDownload
from dotenv import load_dotenv, find_dotenv

# Búsqueda automática del .env en la raíz
env_path = find_dotenv()
load_dotenv(env_path)
PROJECT_ROOT = os.path.dirname(env_path)
GCP_SERVICE_ACCOUNT_FILE = os.path.join(PROJECT_ROOT, os.getenv("GCP_SERVICE_ACCOUNT_FILE"))

# Importaciones de tu arquitectura existente
from src.extraction.database import get_dwh_engine
from src.loading.loaders import overwrite_data


@task(name="Generar Listado de Festivos (2025-Actual)")
def generate_holidays_data():
    """
    Genera los días festivos de Colombia desde 2025 hasta el año en curso
    utilizando la librería holidays.
    """
    logger = get_run_logger()
    anio_actual = datetime.now().year
    anios_a_procesar = list(range(2025, anio_actual + 1))

    logger.info(f"📅 Calculando festivos para Colombia en el rango: {anios_a_procesar}")

    # Instanciar festivos de Colombia para el rango definido
    co_holidays = holidays.Colombia(years=anios_a_procesar)

    # Crear la lista con la estructura exacta de la tabla (fecha, descripcion)
    data = []
    for fecha_obj, nombre in sorted(co_holidays.items()):
        data.append({
            "fecha": fecha_obj,
            "descripcion": nombre
        })

    df = pd.DataFrame(data)
    logger.info(f"✅ Se generaron {len(df)} registros para la dimensión.")
    return df


@task(name="Ingestar Excepciones de Días Hábiles (Google Sheets)")
def ingest_excepciones_habiles(sheet_id: str):
    """
    Descarga el archivo de Excepciones desde Google Sheets y lo prepara para DWH.
    """
    logger = get_run_logger()

    logger.info("🔑 Autenticando con Google Drive API usando Service Account")
    creds = service_account.Credentials.from_service_account_file(
        GCP_SERVICE_ACCOUNT_FILE, scopes=['https://www.googleapis.com/auth/drive']
    )
    service = build('drive', 'v3', credentials=creds)

    logger.info(f"📥 Descargando Google Sheet {sheet_id} como CSV...")
    request = service.files().export_media(fileId=sheet_id, mimeType='text/csv')
    fh = io.BytesIO()
    downloader = MediaIoBaseDownload(fh, request)
    done = False
    while done is False:
        status, done = downloader.next_chunk()

    fh.seek(0)
    df = pd.read_csv(fh)
    logger.info(f"📊 Archivo descargado. Filas encontradas: {len(df)}")

    # Limpieza de datos (renombrar y parsear a los tipos correctos)
    df.columns = ['descripcion', 'fecha', 'fraccion_habil']

    # Función robusta para parsear tanto strings (DD/MM/YYYY, ISO) como seriales de Excel/Sheets (ej: 46216)
    def parse_flexible_date(val):
        if pd.isna(val):
            return None
        val_str = str(val).strip()
        if val_str.replace('.', '', 1).isdigit() and len(val_str.split('.')[0]) in (5, 6):
            try:
                serial_num = float(val_str)
                return (pd.to_datetime('1899-12-30') + pd.to_timedelta(serial_num, unit='D')).date()
            except Exception:
                pass
        try:
            return pd.to_datetime(val_str, dayfirst=True, format='mixed').date()
        except Exception:
            return pd.to_datetime(val_str, errors='coerce').date()

    df['fecha'] = df['fecha'].apply(parse_flexible_date)

    # Castear fraccion_habil a float (reemplazando comas por puntos si vienen en formato es-CO)
    df['fraccion_habil'] = df['fraccion_habil'].astype(str).str.replace(',', '.').astype(float)

    logger.info("✅ Datos limpios y listos para carga.")
    return df


@flow(name="Sync: Dimensión de Calendario y Festivos")
def flow_sync_dim_festivos():
    """
    Orquestador para actualizar dwh_params.dim_festivos_co y dwh_params.excepciones_dias_habiles.
    Aplica una estrategia de Full Refresh (Truncate + Insert).
    """
    logger = get_run_logger()
    engine = get_dwh_engine()

    # 1. Festivos
    df_festivos = generate_holidays_data()
    overwrite_data(
        engine=engine,
        df=df_festivos,
        schema="dwh_params",
        table_name="dim_festivos_co"
    )
    logger.info("🎉 dim_festivos_co actualizada exitosamente.")

    # 2. Excepciones Galán
    df_excepciones_galan = ingest_excepciones_habiles('1VyL0uY99Nc81YOZC8efe-L6uY2qQcJL-qG7FOBfs6hQ')
    overwrite_data(
        engine=engine,
        df=df_excepciones_galan,
        schema="dwh_galan",
        table_name="excepciones_dias_habiles"
    )
    logger.info("🎉 excepciones_dias_habiles (Galán) actualizada exitosamente.")

    # 3. Excepciones Alper
    df_excepciones_alper = ingest_excepciones_habiles('1HwM6rU69hPgGZXxC3Z4VLWkuD7KBXOhXMVe_epBv7d0')
    overwrite_data(
        engine=engine,
        df=df_excepciones_alper,
        schema="dwh",
        table_name="excepciones_dias_habiles"
    )
    logger.info("🎉 excepciones_dias_habiles (Alper) actualizada exitosamente.")


if __name__ == "__main__":
    flow_sync_dim_festivos()