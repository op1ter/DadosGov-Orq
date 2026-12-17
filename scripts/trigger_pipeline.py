"""Script auxiliar para disparar a DAG Bronze via Airflow REST API (Trigger externo)."""

from __future__ import annotations

import argparse
import os
import sys

import requests


def main() -> int:
    parser = argparse.ArgumentParser(description="Dispara a DAG 01_bronze_camara_ingest via REST API.")
    parser.add_argument("--ano", type=int, default=2025, help="Ano de competência (ex: 2025)")
    parser.add_argument("--mes", type=int, default=1, help="Mês de competência (1 a 12)")
    parser.add_argument(
        "--max-deputados",
        type=int,
        default=25,
        help="Quantidade máxima de deputados (0 = todos os 513)",
    )
    parser.add_argument(
        "--host",
        default=os.getenv("AIRFLOW_BASE_URL", "http://localhost:8080"),
        help="URL base do Airflow Webserver",
    )
    parser.add_argument("--user", default=os.getenv("AIRFLOW_ADMIN_USER", "airflow"))
    parser.add_argument("--password", default=os.getenv("AIRFLOW_ADMIN_PASSWORD", "airflow"))
    args = parser.parse_args()

    endpoint = f"{args.host.rstrip('/')}/api/v1/dags/01_bronze_camara_ingest/dagRuns"
    payload = {
        "conf": {
            "ano": args.ano,
            "mes": args.mes,
            "max_deputados": args.max_deputados,
        }
    }

    response = requests.post(
        endpoint,
        json=payload,
        auth=(args.user, args.password),
        timeout=15,
    )
    if response.status_code not in (200, 201):
        print(f"Erro ao disparar DAG ({response.status_code}): {response.text}", file=sys.stderr)
        return 1

    data = response.json()
    print(f"DAG disparada com sucesso! dag_run_id={data.get('dag_run_id')} | state={data.get('state')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
