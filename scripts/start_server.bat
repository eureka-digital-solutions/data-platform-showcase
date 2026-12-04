@echo off
:: 1. Ir a la carpeta del proyecto
cd /d "C:\Users\USUARIO\PycharmProjects\data_platform"

:: 2. Crear carpeta de logs
if not exist "logs" mkdir logs

:: 3. Activar entorno
call .venv\Scripts\activate

:: 4. Variables
set PREFECT_API_DATABASE_CONNECTION_URL=postgresql+asyncpg://postgres:3lgalan*@localhost:5432/prefect
set PREFECT_API_URL=http://127.0.0.1:4200/api

:: 5. Iniciar Servidor con Logs
echo Iniciando Prefect Server...
prefect server start > logs\server_log.txt 2>&1