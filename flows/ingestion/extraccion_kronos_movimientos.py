import os
import json
import logging
from datetime import datetime
from pathlib import Path
import pandas as pd
import requests
from dotenv import load_dotenv

# 1. Búsqueda inteligente del directorio raíz (data_platform)
current_dir = Path(__file__).resolve().parent
BASE_DIR = current_dir

# Sube niveles automáticamente hasta encontrar el archivo .env o la carpeta raíz
while not (BASE_DIR / '.env').exists() and BASE_DIR.name != 'data_platform' and BASE_DIR.parent != BASE_DIR:
    BASE_DIR = BASE_DIR.parent

dotenv_path = BASE_DIR / '.env'
load_dotenv(dotenv_path)

# Convertir de nuevo a string para mantener compatibilidad
BASE_DIR = str(BASE_DIR)

# Configuración de logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Configuraciones
MOCK_MODE = False  # Ejecución real en producción

# 2. Localización de los Backups (Dinámica para cualquier servidor)
BACKUP_DIR = os.path.join(BASE_DIR, "data", "backups", "kronos")
JSON_DIR = os.path.join(BACKUP_DIR, "json")
PARQUET_DIR = os.path.join(BACKUP_DIR, "parquet")

# Credenciales desde variables de entorno (.env)
KRONOS_USER = os.environ.get("KRONOS_USER")
KRONOS_PASSWORD = os.environ.get("KRONOS_PASSWORD")
COMPANY_GROUP_ID = "5623B650-EDAA-41AA-A695-033D76B63F85"

# Endpoints
TOKEN_URL = "https://seguridad.api.elogytec.com/api/Account"
DATA_URL = "http://kronos.api.interfaces.vadalin.com/BI/inventariomovimiento"

HEADERS_DATA = {
    'Accept': '*/*',
    'Companyid': '8D4BC8D2-4B3D-43B8-927D-08C8DF5CD037',
    'Datasourceidentifier': 'CnKronos',
    'Environmentid': '2AFCB62C-BBA3-45CE-A58C-2FDA59C7D7D2',
    'Idcedi': '60',
    'Station': 'JESCOBAR',
    'Systemid': 'fa6965c0-4019-40ef-a049-1aa75a40ae35'
}


def ensure_dirs():
    os.makedirs(JSON_DIR, exist_ok=True)
    os.makedirs(PARQUET_DIR, exist_ok=True)


def test_credentials():
    logger.info("=== Test de Variables de Entorno (.env) ===")
    logger.info(f"Ruta .env leída: {dotenv_path}")
    if KRONOS_USER and KRONOS_PASSWORD:
        logger.info(f"Usuario cargado: {KRONOS_USER}")
        # Enmascarar contraseña por seguridad
        masked_pwd = f"{KRONOS_PASSWORD[:2]}***{KRONOS_PASSWORD[-2:]}" if len(KRONOS_PASSWORD) > 4 else "***"
        logger.info(f"Contraseña cargada: {masked_pwd}")
        logger.info("Test OK: Credenciales leídas exitosamente.")
    else:
        logger.warning("Test FALLIDO: KRONOS_USER o KRONOS_PASSWORD no se encontraron en el .env")
    logger.info("===========================================")


def get_token():
    logger.info("Obteniendo token de autenticación (API Real)...")

    # Forzamos la petición POST real siempre
    payload = {
        "user": KRONOS_USER.strip() if KRONOS_USER else "",
        "password": KRONOS_PASSWORD.strip() if KRONOS_PASSWORD else "",
        "companyGroupId": COMPANY_GROUP_ID
    }
    headers = {
        'Content-Type': 'application/json',
        'Accept': '*/*'
    }

    response = requests.post(TOKEN_URL, json=payload, headers=headers)

    # Imprimir el error exacto de la API si falla
    if response.status_code != 200:
        logger.error(f"El servidor rechazó la petición ({response.status_code}): {response.text}")

    response.raise_for_status()
    data = response.json()
    logger.info("Token obtenido exitosamente.")
    return data.get("token")


def fetch_data(token):
    logger.info("Consultando movimientos de inventario...")
    if MOCK_MODE:
        logger.info("[MOCK] Simulando respuesta de la API de Kronos para no vaciar la cola...")
        return [
            {
                "Motivo": "Separacion de Pedidos",
                "DocumentoInventario": 56643,
                "Tercero": "* Sin Tercero *",
                "Vehiculo": "* Sin Vehiculo *",
                "FechaDocumento": "2026-09-18T10:00:00",
                "Pedido": "P119276",
                "Bodega": "UHT Entrerrios",
                "CodBarContenedor": "1268222",
                "CodigoAuxiliarSKU": 630,
                "CodBarSKU": "7707130200876",
                "DescripcionSKU": "AVENA UHT X 200 ML",
                "Lote": "0409BA6A",
                "FechaLote": "2026-09-04T00:00:00",
                "Cantidad": -90,
                "Operacion": "-"
            }
        ]

    headers = HEADERS_DATA.copy()
    headers['Authorization'] = f'Bearer {token}'

    response = requests.get(DATA_URL, headers=headers)
    response.raise_for_status()
    return response.json()


def run_flow():
    logger.info("Iniciando flujo de extracción de Movimientos de Inventario (Kronos).")
    test_credentials()
    ensure_dirs()
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    try:
        token = get_token()
        data = fetch_data(token)

        if not data:
            logger.info("No hay datos nuevos para procesar.")
            return

        # 1. Volcado Inmediato a JSON (Crudo)
        json_path = os.path.join(JSON_DIR, f"movimientos_{timestamp}.json")
        with open(json_path, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        logger.info(f"Copia de seguridad en JSON guardada en: {json_path}")

        # 2. Conversión y Volcado a Parquet (Ajustado)
        if isinstance(data, dict) and "resultado" in data:
            # Decodificamos el "Doble JSON" de Kronos
            registros = json.loads(data.get("resultado", "[]"))
        else:
            # Fallback por si en Mock Mode devuelve la lista, o si la API cambia a futuro
            registros = data

        df = pd.DataFrame(registros)

        if not df.empty:
            if 'FechaDocumento' in df.columns:
                df['FechaDocumento'] = pd.to_datetime(df['FechaDocumento'], format='ISO8601', errors='coerce')
            if 'FechaLote' in df.columns:
                df['FechaLote'] = pd.to_datetime(df['FechaLote'], format='ISO8601', errors='coerce')

            parquet_path = os.path.join(PARQUET_DIR, f"movimientos_{timestamp}.parquet")
            df.to_parquet(parquet_path, index=False)
            logger.info(f"Copia de seguridad en Parquet guardada en: {parquet_path}")
            logger.info(f"Extracción finalizada. Registros procesados: {len(df)}.")
        else:
            logger.info("El JSON se extrajo y procesó, pero la lista de registros estaba vacía.")

    except Exception as e:
        logger.error(f"Error crítico en el flujo de extracción: {e}")


if __name__ == "__main__":
    run_flow()