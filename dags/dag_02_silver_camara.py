"""DAG 02 (Silver): Transformação Bronze -> Silver disparada por Airflow Dataset."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from common.config import CAMARA_BRONZE_DATASET, CAMARA_SILVER_DATASET
from common.db import dw_cursor, execute_sql_file, log_pipeline_run, resolve_downstream_period
from common.telegram import telegram_failure_callback

SQL_SILVER_PATH = Path("/opt/airflow/sql/silver_transform.sql")

DEFAULT_ARGS = {
    "owner": "medallion-pipeline",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": telegram_failure_callback,
}


@dag(
    dag_id="02_silver_camara_transform",
    description="Limpa, tipa e deduplica os dados da Bronze para a camada Silver.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule=[CAMARA_BRONZE_DATASET],
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "silver", "camara", "dataset-triggered"],
)
def silver_camara_transform():
    @task
    def resolve_period() -> dict[str, int]:
        context = get_current_context()
        dag_run = context.get("dag_run")
        conf = (dag_run.conf or {}) if dag_run else {}
        return resolve_downstream_period(conf=conf, upstream_layer="bronze")

    @task
    def transform_bronze_to_silver(period: dict[str, int]) -> dict[str, int]:
        execute_sql_file(SQL_SILVER_PATH, params=period)
        return period

    @task(outlets=[CAMARA_SILVER_DATASET])
    def validate_silver_quality(period: dict[str, int]) -> dict[str, Any]:
        context = get_current_context()
        run_id = context["run_id"]
        ano = period["ano"]
        mes = period["mes"]

        with dw_cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM silver.dim_deputados;")
            qtd_deputados = int(cur.fetchone()[0])

            cur.execute(
                "SELECT COUNT(*) FROM silver.fato_despesas WHERE ano = %s AND mes = %s;",
                (ano, mes),
            )
            qtd_despesas = int(cur.fetchone()[0])

        if qtd_deputados == 0:
            raise ValueError("Validação Silver falhou: silver.dim_deputados está vazia.")

        log_pipeline_run(
            dag_id="02_silver_camara_transform",
            run_id=run_id,
            layer="silver",
            ano=ano,
            mes=mes,
            status="SUCCESS",
            records_processed=qtd_despesas,
            details={"silver_deputados": qtd_deputados, "silver_despesas": qtd_despesas},
        )
        return {"ano": ano, "mes": mes, "silver_deputados": qtd_deputados, "silver_despesas": qtd_despesas}

    period_data = resolve_period()
    transformed = transform_bronze_to_silver(period_data)
    validate_silver_quality(transformed)


silver_camara_transform()
