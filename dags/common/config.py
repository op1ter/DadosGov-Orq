"""Configurações centrais e Datasets compartilhados entre as DAGs Medalhão."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

from airflow.datasets import Dataset

CAMARA_BRONZE_DATASET = Dataset("postgres://postgres-dw:5432/medallion_dw/bronze/raw_despesas")
CAMARA_SILVER_DATASET = Dataset("postgres://postgres-dw:5432/medallion_dw/silver/fato_despesas")
CAMARA_GOLD_DATASET = Dataset("postgres://postgres-dw:5432/medallion_dw/gold/agg_gastos_partido_uf")


@dataclass(frozen=True)
class IngestionParams:
    """Parâmetros de competência e volume para ingestão na API da Câmara."""

    ano: int
    mes: int
    max_deputados: int


def get_env_int(name: str, default: int) -> int:
    """Lê uma variável de ambiente inteira com fallback seguro."""
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def resolve_ingestion_params(conf: dict[str, Any] | None = None) -> IngestionParams:
    """Resolve parâmetros de ingestão priorizando dag_run.conf sobre variáveis de ambiente."""
    conf = conf or {}
    default_ano = get_env_int("CAMARA_DEFAULT_ANO", 2025)
    default_mes = get_env_int("CAMARA_DEFAULT_MES", 1)
    default_max = get_env_int("CAMARA_MAX_DEPUTADOS", 25)

    ano = int(conf.get("ano", default_ano))
    mes = int(conf.get("mes", default_mes))
    max_deputados = int(conf.get("max_deputados", default_max))

    if not 1 <= mes <= 12:
        raise ValueError(f"Mês inválido: {mes}. Deve estar entre 1 e 12.")
    if max_deputados < 0:
        raise ValueError(f"max_deputados inválido: {max_deputados}. Use >= 0 (0 = todos).")

    return IngestionParams(ano=ano, mes=mes, max_deputados=max_deputados)
