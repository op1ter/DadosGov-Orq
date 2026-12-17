"""Testes de integridade de carga e encadeamento das DAGs Airflow."""

from __future__ import annotations

from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402

DAGS_FOLDER = str(Path(__file__).resolve().parents[1] / "dags")


def test_all_medallion_dags_load_without_errors() -> None:
    dag_bag = DagBag(dag_folder=DAGS_FOLDER, include_examples=False)
    assert dag_bag.import_errors == {}, f"Erros ao importar DAGs: {dag_bag.import_errors}"

    expected_dags = {
        "01_bronze_camara_ingest",
        "02_silver_camara_transform",
        "03_gold_camara_marts",
    }
    assert expected_dags.issubset(set(dag_bag.dag_ids))

    for dag_id in expected_dags:
        dag = dag_bag.get_dag(dag_id)
        assert dag is not None
        assert dag.default_args.get("on_failure_callback") is not None
