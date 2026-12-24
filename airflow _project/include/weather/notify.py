"""
Notifications: task-failure callbacks and extreme-weather alerts.

Every message is appended to data/alerts/alerts.log. If ALERT_WEBHOOK_URL is
set, it is also POSTed there as JSON (Slack / Teams incoming webhooks,
an Azure Logic App HTTP trigger, etc.).
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

import requests

from include.weather.config import ALERTS_DIR

log = logging.getLogger(__name__)


def send(kind: str, payload: dict) -> None:
    message = {"kind": kind, "sent_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **payload}

    ALERTS_DIR.mkdir(parents=True, exist_ok=True)
    with (ALERTS_DIR / "alerts.log").open("a", encoding="utf-8") as f:
        f.write(json.dumps(message, default=str) + "\n")
    log.warning("ALERT [%s]: %s", kind, json.dumps(payload, default=str))

    webhook = os.environ.get("ALERT_WEBHOOK_URL")
    if webhook:
        try:
            requests.post(webhook, json=message, timeout=10).raise_for_status()
        except requests.RequestException as exc:   # never let alerting break the pipeline
            log.error("Could not deliver alert to webhook: %s", exc)


def task_failure_callback(context) -> None:
    """Used as on_failure_callback in every DAG's default_args."""
    ti = context.get("task_instance")
    send("task_failure", {
        "dag_id": ti.dag_id if ti else None,
        "task_id": ti.task_id if ti else None,
        "map_index": getattr(ti, "map_index", None),
        "run_id": context.get("run_id"),
        "try_number": getattr(ti, "try_number", None),
        "error": str(context.get("exception")),
    })
