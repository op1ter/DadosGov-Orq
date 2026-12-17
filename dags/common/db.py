"""Utilitários de persistência idempotente e auditoria no PostgreSQL DW."""

from __future__ import annotations

import json
import os
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterator

import psycopg2
from psycopg2.extras import Json, RealDictCursor, execute_values

from common.camara_client import compute_despesa_hash, compute_payload_hash
from common.config import resolve_ingestion_params


def get_dw_connection() -> psycopg2.extensions.connection:
    """Abre conexão com o PostgreSQL do Data Warehouse Medalhão."""
    return psycopg2.connect(
        host=os.getenv("DW_DB_HOST", "postgres-dw"),
        port=int(os.getenv("DW_DB_PORT", "5432")),
        dbname=os.getenv("DW_DB_NAME", "medallion_dw"),
        user=os.getenv("DW_DB_USER", "dw_user"),
        password=os.getenv("DW_DB_PASSWORD", "dw_password"),
    )


@contextmanager
def dw_cursor(dict_cursor: bool = False) -> Iterator[psycopg2.extensions.cursor]:
    """Context manager transacional com commit automático ou rollback em exceção."""
    conn = get_dw_connection()
    cursor_factory = RealDictCursor if dict_cursor else None
    try:
        with conn:
            with conn.cursor(cursor_factory=cursor_factory) as cur:
                yield cur
    finally:
        conn.close()


def upsert_raw_deputados(
    deputados: list[dict[str, Any]],
    run_id: str,
    source_url: str,
) -> int:
    """Insere ou atualiza deputados brutos em bronze.raw_deputados sem duplicar registros."""
    if not deputados:
        return 0

    rows = [
        (
            int(dep["id"]),
            Json(dep),
            compute_payload_hash(dep),
            source_url,
            run_id,
        )
        for dep in deputados
        if dep.get("id") is not None
    ]

    query = """
        INSERT INTO bronze.raw_deputados (deputado_id, payload, payload_hash, source_url, run_id)
        VALUES %s
        ON CONFLICT (deputado_id) DO UPDATE SET
            payload = EXCLUDED.payload,
            payload_hash = EXCLUDED.payload_hash,
            source_url = EXCLUDED.source_url,
            run_id = EXCLUDED.run_id,
            updated_at = NOW()
        WHERE bronze.raw_deputados.payload_hash IS DISTINCT FROM EXCLUDED.payload_hash;
    """

    with dw_cursor() as cur:
        execute_values(cur, query, rows, page_size=200)
    return len(rows)


def upsert_raw_despesas(
    despesas: list[dict[str, Any]],
    deputado_id: int,
    ano: int,
    mes: int,
    run_id: str,
    source_url: str,
) -> int:
    """Insere ou atualiza despesas brutas em bronze.raw_despesas de forma idempotente."""
    if not despesas:
        return 0

    # Deduplica no próprio lote antes do upsert para evitar erro de mesma chave no mesmo INSERT.
    deduped: dict[str, tuple[Any, ...]] = {}
    for item in despesas:
        rec_hash = compute_despesa_hash(deputado_id=deputado_id, despesa=item)
        cod_doc = item.get("codDocumento")
        deduped[rec_hash] = (
            rec_hash,
            int(deputado_id),
            int(item.get("ano") or ano),
            int(item.get("mes") or mes),
            int(cod_doc) if cod_doc is not None else None,
            Json(item),
            source_url,
            run_id,
        )

    rows = list(deduped.values())
    query = """
        INSERT INTO bronze.raw_despesas (
            record_hash, deputado_id, ano, mes, cod_documento, payload, source_url, run_id
        )
        VALUES %s
        ON CONFLICT (record_hash) DO UPDATE SET
            payload = EXCLUDED.payload,
            source_url = EXCLUDED.source_url,
            run_id = EXCLUDED.run_id,
            updated_at = NOW();
    """

    with dw_cursor() as cur:
        execute_values(cur, query, rows, page_size=500)
    return len(rows)


def to_json_safe(value: Any) -> Any:
    """Converte tipos como Decimal para float recursivamente para JSON e XCom."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, dict):
        return {k: to_json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [to_json_safe(item) for item in value]
    return value


def log_pipeline_run(
    dag_id: str,
    run_id: str,
    layer: str,
    ano: int | None,
    mes: int | None,
    status: str,
    records_processed: int,
    details: dict[str, Any] | None = None,
) -> None:
    """Registra execução e volume processado na tabela audit.pipeline_runs."""
    query = """
        INSERT INTO audit.pipeline_runs (
            dag_id, run_id, layer, ano, mes, status, records_processed, details
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s);
    """
    safe_details = to_json_safe(details or {})
    with dw_cursor() as cur:
        cur.execute(
            query,
            (
                dag_id,
                run_id,
                layer,
                ano,
                mes,
                status,
                records_processed,
                Json(safe_details, dumps=lambda obj: json.dumps(obj, default=str)),
            ),
        )


def get_latest_period_for_layer(layer: str) -> tuple[int, int] | None:
    """Retorna a última competência (ano, mes) concluída com sucesso em `layer`."""
    query = """
        SELECT ano, mes
        FROM audit.pipeline_runs
        WHERE layer = %s AND status = 'SUCCESS' AND ano IS NOT NULL AND mes IS NOT NULL
        ORDER BY id DESC
        LIMIT 1;
    """
    with dw_cursor() as cur:
        cur.execute(query, (layer,))
        row = cur.fetchone()
    if not row:
        return None
    return int(row[0]), int(row[1])


def resolve_downstream_period(
    conf: dict[str, Any] | None,
    upstream_layer: str,
) -> dict[str, int]:
    """Resolve (ano, mes) via dag_run.conf ou pela última execução bem-sucedida da camada anterior."""
    conf = conf or {}
    if "ano" in conf and "mes" in conf:
        params = resolve_ingestion_params(conf)
        return {"ano": params.ano, "mes": params.mes}

    latest = get_latest_period_for_layer(upstream_layer)
    if latest:
        return {"ano": latest[0], "mes": latest[1]}

    params = resolve_ingestion_params()
    return {"ano": params.ano, "mes": params.mes}


def execute_sql_file(sql_path: str | Path, params: dict[str, Any] | None = None) -> None:
    """Executa um script SQL parametrizado em transação única."""
    sql_text = Path(sql_path).read_text(encoding="utf-8")
    with dw_cursor() as cur:
        cur.execute(sql_text, params or {})


def fetch_gold_summary(ano: int, mes: int) -> dict[str, Any]:
    """Coleta contagens das 3 camadas e destaques da Gold para notificação no Telegram."""
    with dw_cursor(dict_cursor=True) as cur:
        cur.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM bronze.raw_deputados) AS bronze_deputados,
                (SELECT COUNT(*) FROM bronze.raw_despesas WHERE ano = %(ano)s AND mes = %(mes)s) AS bronze_despesas,
                (SELECT COUNT(*) FROM silver.dim_deputados) AS silver_deputados,
                (SELECT COUNT(*) FROM silver.fato_despesas WHERE ano = %(ano)s AND mes = %(mes)s) AS silver_despesas,
                (SELECT COALESCE(SUM(total_valor_liquido), 0) FROM gold.agg_gastos_partido_uf WHERE ano = %(ano)s AND mes = %(mes)s) AS total_liquido
            """,
            {"ano": ano, "mes": mes},
        )
        counts = dict(cur.fetchone() or {})

        cur.execute(
            """
            SELECT sigla_partido, sigla_uf, total_valor_liquido, qtd_despesas
            FROM gold.agg_gastos_partido_uf
            WHERE ano = %(ano)s AND mes = %(mes)s
            ORDER BY total_valor_liquido DESC
            LIMIT 1
            """,
            {"ano": ano, "mes": mes},
        )
        top_partido = dict(cur.fetchone() or {})

        cur.execute(
            """
            SELECT tipo_despesa, total_valor_liquido, percentual_total
            FROM gold.agg_gastos_tipo_despesa
            WHERE ano = %(ano)s AND mes = %(mes)s
            ORDER BY total_valor_liquido DESC
            LIMIT 1
            """,
            {"ano": ano, "mes": mes},
        )
        top_categoria = dict(cur.fetchone() or {})

    return to_json_safe(
        {
            "ano": ano,
            "mes": mes,
            "counts": counts,
            "top_partido": top_partido,
            "top_categoria": top_categoria,
        }
    )
