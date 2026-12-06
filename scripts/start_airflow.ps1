# Local Airflow (no Docker) for Task 7 — SequentialExecutor + SQLite metadata.
# Requires: pip install -r requirements.txt, local PostgreSQL for the retail DW.
# On native Windows, prefer WSL2 if Airflow fails to start.

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
$AirflowHome = Join-Path $ProjectRoot "airflow_home"

$env:AIRFLOW_HOME = $AirflowHome
$env:AIRFLOW__CORE__LOAD_EXAMPLES = "False"
$env:AIRFLOW__CORE__DAGS_FOLDER = Join-Path $ProjectRoot "dags"
$env:AIRFLOW__CORE__PLUGINS_FOLDER = Join-Path $ProjectRoot "plugins"
$env:AIRFLOW__CORE__EXECUTOR = "SequentialExecutor"
$env:AIRFLOW__DATABASE__SQL_ALCHEMY_CONN = "sqlite:///" + ((Join-Path $AirflowHome "airflow.db") -replace "\\", "/")
$env:PYTHONPATH = $ProjectRoot

# Load .env into process for ETL DB connection
$EnvFile = Join-Path $ProjectRoot ".env"
if (Test-Path $EnvFile) {
    Get-Content $EnvFile | ForEach-Object {
        if ($_ -match "^\s*#" -or $_ -match "^\s*$") { return }
        $name, $value = $_.Split("=", 2)
        Set-Item -Path "Env:$name" -Value $value
    }
}

New-Item -ItemType Directory -Force -Path $AirflowHome | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $ProjectRoot "logs") | Out-Null

Write-Host "AIRFLOW_HOME=$env:AIRFLOW_HOME"
Write-Host "DAGS_FOLDER=$env:AIRFLOW__CORE__DAGS_FOLDER"

airflow db migrate
airflow users create `
    --username admin `
    --password admin `
    --firstname Admin `
    --lastname User `
    --role Admin `
    --email admin@example.com 2>$null

Write-Host "Starting Airflow standalone (UI http://localhost:8080) ..."
airflow standalone
