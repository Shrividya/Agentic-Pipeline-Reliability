from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request
from collections.abc import Callable

from apr.core.evidence import scrub_text

log = logging.getLogger("apr.notify")

WEBHOOK_PREFIX = "https://hooks.slack.com/"
MAX_FIELD = 500


class NotificationError(Exception):
    """Slack rejected the message or could not be reached."""


def format_escalation(incident_id: str, reason: str, risk: str, root_cause: str, key: bytes) -> dict:
    def clean(text: str) -> str:
        return scrub_text(text, key)[:MAX_FIELD]

    return {
        "text": f":rotating_light: Incident {incident_id} escalated: {clean(reason)}",
        "blocks": [
            {"type": "header", "text": {"type": "plain_text", "text": "Pipeline incident needs a human"}},
            {"type": "section", "fields": [
                {"type": "mrkdwn", "text": f"*Incident*\n{clean(incident_id)}"},
                {"type": "mrkdwn", "text": f"*Risk*\n{risk}"},
                {"type": "mrkdwn", "text": f"*Reason*\n{clean(reason)}"},
                {"type": "mrkdwn", "text": f"*Root cause (agent's claim)*\n{clean(root_cause)}"},
            ]},
            {"type": "context", "elements": [
                {"type": "mrkdwn", "text": "No fix was applied. Review the `incident_triage` run in Airflow."}]},
        ],
    }


def send_slack(webhook_url: str, payload: dict, timeout: float = 5.0,
               opener: Callable = urllib.request.urlopen) -> None:
    if not webhook_url.startswith(WEBHOOK_PREFIX):
        raise NotificationError("webhook URL must start with " + WEBHOOK_PREFIX)
    req = urllib.request.Request(  # noqa: S310 - scheme and host are validated above
        webhook_url, data=json.dumps(payload).encode(), method="POST",
        headers={"Content-Type": "application/json"})
    try:
        with opener(req, timeout=timeout) as resp:
            body = resp.read().decode()
            if resp.status != 200 or body.strip() != "ok":
                raise NotificationError(f"Slack returned {resp.status}: {body[:100]}")
    except urllib.error.URLError as e:  # includes HTTPError
        raise NotificationError(f"Slack request failed: {e}") from e


def format_approval(incident_id: str, risk: str, reason: str, root_cause: str, fix_sql: str, review_url: str,
                    key: bytes) -> dict:
    def clean(text: str) -> str:
        return scrub_text(text, key)[:MAX_FIELD]

    return {
        "text": f":raised_hand: Incident {incident_id} needs your approval",
        "blocks": [
            {"type": "header", "text": {"type": "plain_text", "text": "Proposed pipeline fix awaiting approval"}},
            {"type": "section", "fields": [
                {"type": "mrkdwn", "text": f"*Incident*\n{clean(incident_id)}"},
                {"type": "mrkdwn", "text": f"*Risk*\n{risk}"},
                {"type": "mrkdwn", "text": f"*Why a human*\n{clean(reason)}"},
                {"type": "mrkdwn", "text": f"*Root cause (agent's claim)*\n{clean(root_cause)}"},
            ]},
            {"type": "section", "text": {"type": "mrkdwn", "text": f"*Proposed SQL*\n```{clean(fix_sql)}```"}},
            {"type": "section", "text": {"type": "mrkdwn", "text": f"<{review_url}|Review and approve in Airflow>"}},
        ],
    }


def _deliver(payload: dict, what: str, incident_id: str, webhook_url: str | None, opener: Callable) -> bool:
    """Send to Slack. Returns False (and logs) if no webhook is configured; raises on delivery failure."""
    url = webhook_url or os.environ.get("APR_SLACK_WEBHOOK_URL")
    if not url:
        log.warning("APR_SLACK_WEBHOOK_URL not set; %s for %s not sent to Slack", what, incident_id)
        print(f"{what.upper()} incident={incident_id} (Slack not configured)")
        return False
    send_slack(url, payload, opener=opener)
    return True



def notify_escalation(incident_id: str, reason: str, risk: str, root_cause: str, key: bytes,
                      webhook_url: str | None = None, opener: Callable = urllib.request.urlopen) -> bool:
    return _deliver(format_escalation(incident_id, reason, risk, root_cause, key), "escalation", incident_id,
                    webhook_url, opener)


def notify_approval(incident_id: str, risk: str, reason: str, root_cause: str, fix_sql: str, review_url: str,
                    key: bytes, webhook_url: str | None = None,
                    opener: Callable = urllib.request.urlopen) -> bool:
    return _deliver(format_approval(incident_id, risk, reason, root_cause, fix_sql, review_url, key),
                    "approval request", incident_id, webhook_url, opener)


def format_task_failure(dag_id: str, task_id: str, run_id: str, error: str, key: bytes, log_url: str = "") -> dict:
    def clean(text: str) -> str:
        return scrub_text(text, key)[:MAX_FIELD]

    elements = [{"type": "mrkdwn", "text": "The pipeline crashed before it could decide. Nothing was applied."}]
    if log_url:
        elements.append({"type": "mrkdwn", "text": f"<{log_url}|Task logs>"})
    return {
        "text": f":x: {clean(dag_id)}.{clean(task_id)} failed",
        "blocks": [
            {"type": "header", "text": {"type": "plain_text", "text": "Pipeline task failed"}},
            {"type": "section", "fields": [
                {"type": "mrkdwn", "text": f"*DAG*\n{clean(dag_id)}"},
                {"type": "mrkdwn", "text": f"*Task*\n{clean(task_id)}"},
                {"type": "mrkdwn", "text": f"*Run*\n{clean(run_id)}"},
                {"type": "mrkdwn", "text": f"*Error*\n{clean(error)}"},
            ]},
            {"type": "context", "elements": elements},
        ],
    }


def notify_task_failure(dag_id: str, task_id: str, run_id: str, error: str, key: bytes, log_url: str = "",
                        webhook_url: str | None = None, opener: Callable = urllib.request.urlopen) -> bool:
    return _deliver(format_task_failure(dag_id, task_id, run_id, error, key, log_url), "task failure",
                    f"{dag_id}/{task_id}", webhook_url, opener)
