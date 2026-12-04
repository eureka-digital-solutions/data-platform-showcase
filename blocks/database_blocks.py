import os
from dotenv import load_dotenv
from prefect_sqlalchemy import SqlAlchemyConnector

# 1. Cargar las variables del archivo .env
load_dotenv()

def crear_bloques_infraestructura():
    print("🚧 Iniciando configuración de Bloques en Prefect...")

    # 2. Recuperar contraseñas de forma segura
    pg_password = os.getenv("PG_PASSWORD")
    sql_password = os.getenv("SQL_PASSWORD")  # Asumimos que es la misma para las 3 bases de Azure

    # Validación de seguridad: Fallar rápido si faltan credenciales
    if not pg_password:
        raise ValueError("❌ Error Crítico: No se encontró la variable PG_PASSWORD en el archivo .env")
    if not sql_password:
        raise ValueError("❌ Error Crítico: No se encontró la variable SQL_PASSWORD en el archivo .env")

    # ---------------------------------------------------------
    # 1. DESTINO: Data Warehouse (PostgreSQL Local)
    # ---------------------------------------------------------
    pg_block = SqlAlchemyConnector(
        name="dwh-postgres-pool",
        connection_info={
            "driver": "postgresql+psycopg2",
            "username": "postgres",
            "password": pg_password,  # <--- Inyección segura
            "host": "localhost",
            "port": 5432,
            "database": "dwh_galanalper"
        },
        # Optimización: Pool de conexiones (Vital para rendimiento)
        sqlalchemy_kwargs={
            "pool_size": 10,
            "max_overflow": 20,
            "pool_pre_ping": True
        }
    )
    pg_block.save("dwh-postgres-pool", overwrite=True)
    print("✅ Bloque 'dwh-postgres-pool' registrado correctamente.")

    # ---------------------------------------------------------
    # 2. ORIGEN: ALPER (Azure SQL)
    # ---------------------------------------------------------
    mssql_alper = SqlAlchemyConnector(
        name="source-alper-mssql",
        connection_info={
            "driver": "mssql+pyodbc",
            "username": "galanerp",
            "password": sql_password, # <--- Inyección segura
            "host": "arcodbserver.database.windows.net",
            "database": "ArcoERP_alpererp",
            "query": {"driver": "ODBC Driver 17 for SQL Server"}
        },
        sqlalchemy_kwargs={
            "pool_pre_ping": True,
            "pool_recycle": 1800
        }
    )
    mssql_alper.save("source-alper-mssql", overwrite=True)
    print("✅ Bloque 'source-alper-mssql' registrado correctamente.")

    # ---------------------------------------------------------
    # 3. ORIGEN: GALAN (Azure SQL)
    # ---------------------------------------------------------
    mssql_galan = SqlAlchemyConnector(
        name="source-galan-mssql",
        connection_info={
            "driver": "mssql+pyodbc",
            "username": "galanerp",
            "password": sql_password, # <--- Inyección segura
            "host": "arcodbserver.database.windows.net",
            "database": "ArcoERP_galanerp",
            "query": {"driver": "ODBC Driver 17 for SQL Server"}
        },
        sqlalchemy_kwargs={
            "pool_pre_ping": True,
            "pool_recycle": 1800
        }
    )
    mssql_galan.save("source-galan-mssql", overwrite=True)
    print("✅ Bloque 'source-galan-mssql' registrado correctamente.")

    # ---------------------------------------------------------
    # 4. ORIGEN: GALAN PRUEBAS (Azure SQL)
    # ---------------------------------------------------------
    mssql_galan_test = SqlAlchemyConnector(
        name="source-galan-prueba-mssql",
        connection_info={
            "driver": "mssql+pyodbc",
            "username": "galanerp",
            "password": sql_password, # <--- Inyección segura
            "host": "arcodbserver.database.windows.net",
            "database": "ArcoERP_galanprueba",
            "query": {"driver": "ODBC Driver 17 for SQL Server"}
        },
        sqlalchemy_kwargs={
            "pool_pre_ping": True,
            "pool_recycle": 1800
        }
    )
    mssql_galan_test.save("source-galan-prueba-mssql", overwrite=True)
    print("✅ Bloque 'source-galan-prueba-mssql' registrado correctamente.")

if __name__ == "__main__":
    crear_bloques_infraestructura()