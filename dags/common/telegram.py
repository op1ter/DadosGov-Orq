"""Notificações no Telegram para falhas de pipeline e resumo executivo da camada Gold."""

from __future__ import annotations

import html
import logging
import os
from typing import Any

import requests

logger = logging.getLogger(__name__)


def send_telegram_message(text: str) -> bool:
    """Envia mensagem HTML via Telegram Bot API; degrada de forma segura se não configurado."""
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip().strip("'\"")
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip().strip("'\"")
    if token.startswith("bot") and ":" in token:
        token = token[3:]

    if not token or not chat_id:
        logger.warning(
            "TELEGRAM_BOT_TOKEN ou TELEGRAM_CHAT_ID não configurado. Notificação ignorada."
        )
        return False

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }

    try:
        response = requests.post(url, json=payload, timeout=10)
        if not response.ok:
            logger.error(
                "Erro da API do Telegram (%s): %s",
                response.status_code,
                response.text,
            )
            return False
        return True
    except requests.RequestException as exc:
        logger.error("Falha ao enviar alerta para o Telegram: %s", exc)
        return False


def telegram_failure_callback(context: dict[str, Any]) -> None:
    """Callback de ciclo de vida (`on_failure_callback`) do Airflow para falhas em tasks."""
    ti = context.get("task_instance")
    dag_id = html.escape(str(getattr(ti, "dag_id", context.get("dag", "unknown"))))
    task_id = html.escape(str(getattr(ti, "task_id", "unknown")))
    run_id = html.escape(str(context.get("run_id", "unknown")))
    try_number = html.escape(str(getattr(ti, "try_number", "?")))
    exc = html.escape(str(context.get("exception", "Erro não especificado"))[:500])

    message = (
        "🚨 <b>FALHA NO PIPELINE MEDALHÃO</b>\n\n"
        f"<b>DAG:</b> <code>{dag_id}</code>\n"
        f"<b>Task:</b> <code>{task_id}</code> (tentativa {try_number})\n"
        f"<b>Run ID:</b> <code>{run_id}</code>\n"
        f"<b>Erro:</b> <pre>{exc}</pre>"
    )
    send_telegram_message(message)


def send_gold_summary_notification(summary: dict[str, Any], run_id: str) -> bool:
    """Envia resumo consolidado após conclusão da camada Gold."""
    ano = summary["ano"]
    mes = summary["mes"]
    counts = summary.get("counts") or {}
    top_partido = summary.get("top_partido") or {}
    top_categoria = summary.get("top_categoria") or {}

    total_brl = float(counts.get("total_liquido") or 0)
    total_fmt = f"R$ {total_brl:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

    partido_line = "N/A"
    if top_partido:
        p_val = float(top_partido.get("total_valor_liquido") or 0)
        p_fmt = f"R$ {p_val:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
        partido_line = (
            f"{html.escape(str(top_partido.get('sigla_partido')))}/"
            f"{html.escape(str(top_partido.get('sigla_uf')))} ({p_fmt})"
        )

    cat_line = "N/A"
    if top_categoria:
        c_pct = float(top_categoria.get("percentual_total") or 0)
        cat_line = f"{html.escape(str(top_categoria.get('tipo_despesa')))} ({c_pct:.1f}%)"

    message = (
        "✅ <b>PIPELINE MEDALHÃO CONCLUÍDO (GOLD)</b>\n\n"
        f"<b>Competência:</b> {mes:02d}/{ano}\n"
        f"<b>Run ID:</b> <code>{html.escape(run_id)}</code>\n\n"
        "<b>Volume por Camada:</b>\n"
        f"• Bronze: {counts.get('bronze_deputados', 0)} deputados | {counts.get('bronze_despesas', 0)} despesas\n"
        f"• Silver: {counts.get('silver_deputados', 0)} deputados | {counts.get('silver_despesas', 0)} despesas\n"
        f"• Gold Total Líquido: <b>{total_fmt}</b>\n\n"
        "<b>Destaques Analíticos:</b>\n"
        f"• Maior gasto Partido/UF: {partido_line}\n"
        f"• Principal categoria: {cat_line}"
    )
    return send_telegram_message(message)
