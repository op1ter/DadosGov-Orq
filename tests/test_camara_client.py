"""Testes unitários para o cliente HTTP da Câmara, idempotência e utilitários."""

from __future__ import annotations

import json
import sys
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

from common.camara_client import CamaraAPIClient, compute_despesa_hash  # noqa: E402
from common.config import resolve_ingestion_params  # noqa: E402
from common.db import to_json_safe  # noqa: E402
from common.telegram import send_telegram_message  # noqa: E402


def test_compute_despesa_hash_is_deterministic_and_unique_without_cod_documento() -> None:
    despesa_a = {
        "ano": 2025,
        "mes": 1,
        "codDocumento": 0,
        "numDocumento": "101",
        "tipoDespesa": "PASSAGEM AÉREA",
        "dataDocumento": "2025-01-10",
        "valorDocumento": 1200.50,
        "valorLiquido": 1200.50,
        "cnpjCpfFornecedor": "12345678000199",
        "parcela": 0,
    }
    despesa_b = {**despesa_a, "numDocumento": "102"}

    assert compute_despesa_hash(204535, despesa_a) == compute_despesa_hash(204535, dict(despesa_a))
    assert compute_despesa_hash(204535, despesa_a) != compute_despesa_hash(204535, despesa_b)
    assert compute_despesa_hash(204535, despesa_a) != compute_despesa_hash(999999, despesa_a)


def test_resolve_ingestion_params_validation() -> None:
    params = resolve_ingestion_params({"ano": 2025, "mes": 3, "max_deputados": 10})
    assert params.ano == 2025
    assert params.mes == 3
    assert params.max_deputados == 10

    with pytest.raises(ValueError):
        resolve_ingestion_params({"ano": 2025, "mes": 13})

    with pytest.raises(ValueError):
        resolve_ingestion_params({"ano": 2025, "mes": 1, "max_deputados": -1})


def test_camara_client_pagination_and_limit() -> None:
    mock_session = MagicMock()
    page_1 = MagicMock()
    page_1.json.return_value = {
        "dados": [{"id": 1, "nome": "Dep 1"}, {"id": 2, "nome": "Dep 2"}],
        "links": [{"rel": "next", "href": "https://api.test/deputados?pagina=2"}],
    }
    page_2 = MagicMock()
    page_2.json.return_value = {
        "dados": [{"id": 3, "nome": "Dep 3"}],
        "links": [],
    }
    mock_session.get.side_effect = [page_1, page_2]

    client = CamaraAPIClient(base_url="https://api.test", session=mock_session)
    deputados = client.fetch_deputados(max_deputados=0)
    assert [d["id"] for d in deputados] == [1, 2, 3]

    mock_session.get.side_effect = [page_1]
    deputados_limit = client.fetch_deputados(max_deputados=1)
    assert [d["id"] for d in deputados_limit] == [1]


def test_telegram_graceful_skip_without_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)
    assert send_telegram_message("Teste") is False


def test_to_json_safe_converts_nested_decimals() -> None:
    payload = {
        "counts": {"total_liquido": Decimal("12345.67"), "bronze_despesas": 42},
        "top_partido": [{"percentual": Decimal("18.50")}],
    }
    converted = to_json_safe(payload)
    serialized = json.dumps(converted)
    assert "12345.67" in serialized
    assert isinstance(converted["counts"]["total_liquido"], float)
