"""Cliente HTTP resiliente para a API de Dados Abertos da Câmara dos Deputados."""

from __future__ import annotations

import hashlib
import json
import os
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


def compute_payload_hash(payload: dict[str, Any]) -> str:
    """Gera hash SHA-256 determinístico para um dicionário JSON arbitrário."""
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_despesa_hash(deputado_id: int, despesa: dict[str, Any]) -> str:
    """Gera chave determinística para despesas, evitando duplicidade mesmo sem codDocumento."""
    key_fields = {
        "deputado_id": int(deputado_id),
        "ano": despesa.get("ano"),
        "mes": despesa.get("mes"),
        "codDocumento": despesa.get("codDocumento"),
        "numDocumento": str(despesa.get("numDocumento") or "").strip(),
        "tipoDespesa": str(despesa.get("tipoDespesa") or "").strip(),
        "dataDocumento": str(despesa.get("dataDocumento") or "").strip(),
        "valorDocumento": str(despesa.get("valorDocumento") or ""),
        "valorLiquido": str(despesa.get("valorLiquido") or ""),
        "cnpjCpfFornecedor": str(despesa.get("cnpjCpfFornecedor") or "").strip(),
        "parcela": despesa.get("parcela", 0),
    }
    return compute_payload_hash(key_fields)


class CamaraAPIClient:
    """Cliente HTTP paginado com retry exponencial para a API v2 da Câmara."""

    def __init__(
        self,
        base_url: str | None = None,
        timeout: int | None = None,
        session: requests.Session | None = None,
    ) -> None:
        self.base_url = (
            base_url or os.getenv("CAMARA_API_BASE_URL", "https://dadosabertos.camara.leg.br/api/v2")
        ).rstrip("/")
        self.timeout = timeout or int(os.getenv("CAMARA_REQUEST_TIMEOUT", "20"))
        self.session = session or self._build_resilient_session()

    @staticmethod
    def _build_resilient_session() -> requests.Session:
        session = requests.Session()
        retry = Retry(
            total=4,
            backoff_factor=1.0,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        session.headers.update({"Accept": "application/json", "User-Agent": "medallion-airflow-pipeline/1.0"})
        return session

    def _get_paginated(self, url: str, params: dict[str, Any] | None = None, limit: int = 0) -> list[dict[str, Any]]:
        """Percorre páginas seguindo o link `next` até esgotar os dados ou atingir `limit`."""
        items: list[dict[str, Any]] = []
        next_url: str | None = url
        current_params = dict(params or {})

        while next_url:
            response = self.session.get(next_url, params=current_params, timeout=self.timeout)
            response.raise_for_status()
            body = response.json()
            page_data = body.get("dados") or []
            items.extend(page_data)

            if limit > 0 and len(items) >= limit:
                return items[:limit]

            next_url = self._extract_next_link(body.get("links") or [])
            # Os links de paginação já trazem todos os query params codificados.
            current_params = {}

        return items

    @staticmethod
    def _extract_next_link(links: list[dict[str, Any]]) -> str | None:
        for link in links:
            if link.get("rel") == "next" and link.get("href"):
                return str(link["href"])
        return None

    def fetch_deputados(self, max_deputados: int = 0) -> list[dict[str, Any]]:
        """Busca deputados em exercício paginados (0 = todos)."""
        url = f"{self.base_url}/deputados"
        params = {"ordem": "ASC", "ordenarPor": "nome", "itens": 100}
        return self._get_paginated(url=url, params=params, limit=max_deputados)

    def fetch_despesas_deputado(self, deputado_id: int, ano: int, mes: int) -> list[dict[str, Any]]:
        """Busca todas as despesas de um deputado para um ano e mês específicos."""
        url = f"{self.base_url}/deputados/{deputado_id}/despesas"
        params = {"ano": ano, "mes": mes, "itens": 100, "ordem": "ASC", "ordenarPor": "dataDocumento"}
        return self._get_paginated(url=url, params=params)
