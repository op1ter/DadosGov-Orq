"""DAG 01 (Bronze): Ingestão da API da Câmara dos Deputados para PostgreSQL Bronze."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from airflow.providers.http.sensors.http import HttpSensor

from common.camara_client import CamaraAPIClient
from common.config import CAMARA_BRONZE_DATASET, get_env_int, resolve_ingestion_params
from common.db import log_pipeline_run, upsert_raw_deputados, upsert_raw_despesas
from common.telegram import telegram_failure_callback

DEFAULT_ARGS = {
    "owner": "medallion-pipeline",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "on_failure_callback": telegram_failure_callback,
}


@dag(
    dag_id="01_bronze_camara_ingest",
    description="Extrai deputados e despesas CEAP da API da Câmara para a camada Bronze.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["medallion", "bronze", "camara", "trigger"],
    params={
        "ano": Param(get_env_int("CAMARA_DEFAULT_ANO", 2025), type="integer", minimum=2008),
        "mes": Param(get_env_int("CAMARA_DEFAULT_MES", 1), type="integer", minimum=1, maximum=12),
        "max_deputados": Param(get_env_int("CAMARA_MAX_DEPUTADOS", 25), type="integer", minimum=0),
    },
)
def bronze_camara_ingest():
    check_api_health = HttpSensor(
        task_id="check_camara_api_health",
        http_conn_id="camara_api_http",
        endpoint="api/v2/deputados?itens=1",
        request_params={},
        # Sem `response_check`: no provider HTTP, um response_check (callable não serializável)
        # força o modo síncrono. O HttpHook já trata respostas não-2xx como "ainda indisponível".
        poke_interval=20,
        timeout=120,
        deferrable=True,
    )

    @task
    def ingest_deputados_bronze() -> dict[str, Any]:
        context = get_current_context()
        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run else {}
        params = resolve_ingestion_params(conf)
        run_id = context["run_id"]

        client = CamaraAPIClient()
        deputados = client.fetch_deputados(max_deputados=params.max_deputados)
        upserted = upsert_raw_deputados(
            deputados=deputados,
            run_id=run_id,
            source_url=f"{client.base_url}/deputados",
        )
        deputado_ids = [int(d["id"]) for d in deputados if d.get("id") is not None]

        return {
            "ano": params.ano,
            "mes": params.mes,
            "max_deputados": params.max_deputados,
            "deputados_upserted": upserted,
            "deputado_ids": deputado_ids,
        }

    @task(outlets=[CAMARA_BRONZE_DATASET])
    def ingest_despesas_bronze(ingestion_info: dict[str, Any]) -> dict[str, Any]:
        context = get_current_context()
        run_id = context["run_id"]
        ano = int(ingestion_info["ano"])
        mes = int(ingestion_info["mes"])
        deputado_ids: list[int] = ingestion_info["deputado_ids"]

        client = CamaraAPIClient()
        total_despesas = 0

        for dep_id in deputado_ids:
            despesas = client.fetch_despesas_deputado(deputado_id=dep_id, ano=ano, mes=mes)
            if despesas:
                total_despesas += upsert_raw_despesas(
                    despesas=despesas,
                    deputado_id=dep_id,
                    ano=ano,
                    mes=mes,
                    run_id=run_id,
                    source_url=f"{client.base_url}/deputados/{dep_id}/despesas?ano={ano}&mes={mes}",
                )

        log_pipeline_run(
            dag_id="01_bronze_camara_ingest",
            run_id=run_id,
            layer="bronze",
            ano=ano,
            mes=mes,
            status="SUCCESS",
            records_processed=total_despesas,
            details={
                "deputados_processados": len(deputado_ids),
                "despesas_upserted": total_despesas,
            },
        )
        return {
            "ano": ano,
            "mes": mes,
            "deputados_processados": len(deputado_ids),
            "despesas_upserted": total_despesas,
        }

    info = ingest_deputados_bronze()
    check_api_health >> info >> ingest_despesas_bronze(info)


bronze_camara_ingest()
