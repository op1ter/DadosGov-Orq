"""DAG 03 (Gold): Consolidação de marts analíticos e envio de resumo no Telegram."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from common.config import CAMARA_GOLD_DATASET, CAMARA_SILVER_DATASET
from common.db import execute_sql_file, fetch_gold_summary, log_pipeline_run, resolve_downstream_period
from common.telegram import send_gold_summary_notification, telegram_failure_callback

SQL_GOLD_PATH = Path("/opt/airflow/sql/gold_marts.sql")

DEFAULT_ARGS = {
    "owner": "medallion-pipeline",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": telegram_failure_callback,
}


@dag(
    dag_id="03_gold_camara_marts",
    description="Agrega marts Gold a partir da Silver e envia resumo no Telegram.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule=[CAMARA_SILVER_DATASET],
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "gold", "camara", "dataset-triggered"],
)
def gold_camara_marts():
    @task
    def resolve_period() -> dict[str, int]:
        context = get_current_context()
        dag_run = context.get("dag_run")
        conf = (dag_run.conf or {}) if dag_run else {}
        return resolve_downstream_period(conf=conf, upstream_layer="silver")

    @task
    def build_gold_marts(period: dict[str, int]) -> dict[str, int]:
        execute_sql_file(SQL_GOLD_PATH, params=period)
        return period

    @task(outlets=[CAMARA_GOLD_DATASET])
    def audit_and_notify_telegram(period: dict[str, int]) -> dict[str, Any]:
        context = get_current_context()
        run_id = context["run_id"]
        ano = period["ano"]
        mes = period["mes"]

        summary = fetch_gold_summary(ano=ano, mes=mes)
        silver_despesas = int((summary.get("counts") or {}).get("silver_despesas", 0))

        log_pipeline_run(
            dag_id="03_gold_camara_marts",
            run_id=run_id,
            layer="gold",
            ano=ano,
            mes=mes,
            status="SUCCESS",
            records_processed=silver_despesas,
            details=summary,
        )
        notified = send_gold_summary_notification(summary=summary, run_id=run_id)
        return {"ano": ano, "mes": mes, "telegram_notified": notified, "summary": summary}

    period_data = resolve_period()
    marts = build_gold_marts(period_data)
    audit_and_notify_telegram(marts)


gold_camara_marts()
