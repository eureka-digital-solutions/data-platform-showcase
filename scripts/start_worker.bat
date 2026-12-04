@echo off
cd /d "C:\Users\USUARIO\PycharmProjects\data_platform"

if not exist "logs" mkdir logs

call .venv\Scripts\activate

set PREFECT_API_URL=http://127.0.0.1:4200/api

:: --- CORRECCIÓN CRÍTICA PARA EMOJIS ---
set PYTHONUTF8=1
:: -------------------------------------

echo Iniciando Deployments...
python -u deploy_services.py > logs\worker_log.txt 2>&1