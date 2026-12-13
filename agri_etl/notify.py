"""Slack alerting via incoming webhook. No-op when SLACK_WEBHOOK_URL is unset,
so local runs stay quiet."""
from __future__ import annotations

from . import config, metrics


def send_slack(text: str) -> bool:
    """Post one message to the Slack incoming webhook.

    Returns True when the webhook accepted the message. Without a URL this
    is a deliberate no-op so local runs stay quiet. Any network/HTTP
    failure is logged and returned as False: alerting must never crash a
    pipeline run.
    """
    if not config.SLACK_WEBHOOK_URL:
        print("[notify] SLACK_WEBHOOK_URL not set — alert skipped")
        return False
    try:
        import requests

        r = requests.post(config.SLACK_WEBHOOK_URL, json={"text": text},
                          timeout=10)
        ok = r.status_code < 300
        metrics.incr("alerts_slack", status="sent" if ok else "failed")
        return ok
    except Exception as e:  # noqa: BLE001 — alerting must never crash a DAG
        print(f"[notify] Slack send failed: {e}")
        return False


def alert_failure(dag_id: str, task_id: str, run_id: str, exception: str,
                  log_url: str = "") -> bool:
    """Build a compact failure alert and send it.

    The exception is truncated to 600 chars so Slack message limits are
    respected; an optional task log URL is appended as a link.
    """
    msg = (f":red_circle: *Agri pipeline failed*\n"
           f"*dag:* `{dag_id}`  *task:* `{task_id}`  *run:* `{run_id}`\n"
           f"```{str(exception)[:600]}```")
    if log_url:
        msg += f"\n<{log_url}|task logs>"
    return send_slack(msg)
