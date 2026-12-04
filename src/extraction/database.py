import os
from prefect_sqlalchemy import SqlAlchemyConnector
from sqlalchemy.engine import Engine
from sqlalchemy import create_engine
from dotenv import load_dotenv, find_dotenv

load_dotenv(find_dotenv())


def get_engine(block_name: str) -> Engine:
    """
    Solicita a Prefect el motor de base de datos configurado en el bloque.
    Si el bloque o servidor no responde, aplica fallback transparente para DWH.
    """
    try:
        connector = SqlAlchemyConnector.load(block_name)
        return connector.get_engine()
    except Exception as e:
        if block_name == "dwh-postgres-pool":
            user = os.getenv("DWH_USER", "postgres")
            pwd = os.getenv("DWH_PASSWORD", os.getenv("PG_PASSWORD", "Optiplex.2026.Lab"))
            host = os.getenv("DWH_HOST", "localhost")
            port = os.getenv("DWH_PORT", "5432")
            db = os.getenv("DWH_DB", "dwh_galanalper")
            return create_engine(
                f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}",
                pool_size=10,
                max_overflow=20,
                pool_pre_ping=True
            )
        raise e


def get_source_engine(empresa: str) -> Engine:
    """
    Factory Pattern: Devuelve la conexión correcta según la empresa solicitada.
    """
    empresa = empresa.upper().strip()

    if empresa == 'ALPER':
        return get_engine("source-alper-mssql")

    elif empresa == 'GALAN':
        return get_engine("source-galan-mssql")

    elif empresa == 'GALANPRUEBA':
        return get_engine("source-galan-prueba-mssql")

    else:
        raise ValueError(f"❌ Error de Arquitectura: La empresa '{empresa}' no tiene un Bloque de conexión definido.")


def get_dwh_engine() -> Engine:
    """Acceso directo al Data Warehouse (PostgreSQL)"""
    return get_engine("dwh-postgres-pool")
