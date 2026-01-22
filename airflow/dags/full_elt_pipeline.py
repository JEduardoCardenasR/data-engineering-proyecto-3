from __future__ import annotations

import sys
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from cosmos import DbtTaskGroup
from cosmos.config import ProjectConfig, ProfileConfig

# RenderConfig y TestBehavior: ejecutan dbt test después de todos los modelos (AFTER_ALL).
# Si no existen en esta versión de Cosmos, se usa el default (AFTER_EACH = test tras cada modelo).
try:
    from cosmos.config import RenderConfig
    from cosmos.constants import TestBehavior
    _RENDER_CONFIG = RenderConfig(test_behavior=TestBehavior.AFTER_ALL)
except (ImportError, AttributeError):
    _RENDER_CONFIG = None

# Agregamos la raíz del proyecto para que Python encuentre 'src'
sys.path.append("/opt/airflow")

# Importamos las funciones principales de tus scripts
from src.extraction.extract_data import run_extraction_pipeline
from src.load.load_data import run_pipeline as run_load_to_sql_pipeline

# Reintentos y demora entre ellos para fallos transitorios (red, APIs, GCS, BigQuery)
_DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="full_elt_pipeline",
    schedule="0 9 * * *",
    start_date=pendulum.datetime(2025, 9, 1, tz="UTC"),
    catchup=False,
    default_args=_DEFAULT_ARGS,
    tags=["elt", "dbt", "mysql", "gcs"],
) as dag:

    # 1. Tarea de Extracción (E)
    extract_data_task = PythonOperator(
        task_id="extract_data_from_sources",
        python_callable=run_extraction_pipeline,
    )

    # 3. Tarea de Carga a BigQuery (L)
    load_to_mysql_task = PythonOperator(
        task_id="load_raw_data_to_bigquery",
        python_callable=run_load_to_sql_pipeline,
    )

    # 4. Tareas de Transformación (T) y Validación (dbt test) con dbt usando Cosmos.
    # Cosmos ejecuta dbt run y dbt test; con AFTER_ALL: primero todos los modelos, luego todos los tests.
    _dbt_kw = {
        "group_id": "dbt_project",
        "project_config": ProjectConfig(Path("/opt/airflow/src/transformation")),
        "profile_config": ProfileConfig(
            profiles_yml_filepath=Path("/opt/airflow/dbt_profiles/profiles.yml"),
            profile_name="nyc_data_warehouse",
            target_name="dev",
        ),
        "operator_args": {
            "dbt_executable_path": "/usr/bin/dbt",
            "retries": _DEFAULT_ARGS["retries"],
            "retry_delay": _DEFAULT_ARGS["retry_delay"],
        },
    }
    if _RENDER_CONFIG is not None:
        _dbt_kw["render_config"] = _RENDER_CONFIG
    dbt_task_group = DbtTaskGroup(**_dbt_kw)

    # Orquestación del Pipeline
    extract_data_task >> load_to_mysql_task >> dbt_task_group
