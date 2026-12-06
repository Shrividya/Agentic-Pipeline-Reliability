import json
import urllib.error

import pytest

from apr.notify import NotificationError, format_escalation, notify_escalation

KEY = b"test-key"
URL = "https://hooks.slack.com/services/T000/B000/XXXX"


class FakeResponse:
    def __init__(self, status=200, body="ok"):
        self.status, self._body = status, body

    def read(self):
        return self._body.encode()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def opener_returning(resp, sent=None):
    def _open(req, timeout):
        if sent is not None:
            sent.append(json.loads(req.data))
        return resp
    return _open


def test_message_is_scrubbed_and_bounded():
    payload = format_escalation("inc-1", "contact bob@corp.com", "high", "x" * 5000, KEY)
    text = json.dumps(payload)
    assert "bob@corp.com" not in text
    assert len(text) < 3000


def test_sends_payload_to_slack():
    sent = []
    ok = notify_escalation("inc-1", "no fix proposed", "high", "null spike", KEY, webhook_url=URL,
                           opener=opener_returning(FakeResponse(), sent))
    assert ok is True and "inc-1" in sent[0]["text"]


def test_unconfigured_webhook_is_reported_not_raised(monkeypatch):
    monkeypatch.delenv("APR_SLACK_WEBHOOK_URL", raising=False)
    assert notify_escalation("inc-1", "r", "high", "c", KEY) is False


def test_delivery_failure_raises_so_the_task_fails():
    def boom(req, timeout):
        raise urllib.error.URLError("unreachable")

    with pytest.raises(NotificationError):
        notify_escalation("inc-1", "r", "high", "c", KEY, webhook_url=URL, opener=boom)


def test_non_ok_response_raises():
    with pytest.raises(NotificationError):
        notify_escalation("inc-1", "r", "high", "c", KEY, webhook_url=URL,
                          opener=opener_returning(FakeResponse(200, "invalid_payload")))


@pytest.mark.parametrize("url", ["http://hooks.slack.com/x", "https://evil.example.com/x",
                                 "https://hooks.slack.com.evil.com/x"])
def test_rejects_webhooks_outside_slack(url):
    with pytest.raises(NotificationError):
        notify_escalation("inc-1", "r", "high", "c", KEY, webhook_url=url,
                          opener=opener_returning(FakeResponse()))


def test_approval_message_has_link_sql_and_is_scrubbed():
    from apr.notify import format_approval

    url = "http://localhost:8080/dags/incident_triage/runs/r1/tasks/approve_fix/required_actions"
    payload = format_approval("inc-1", "medium", "verified but changes row set", "contact bob@corp.com",
                              'SELECT "a" FROM batch WHERE rowid IN (SELECT MIN(rowid) FROM batch)', url, KEY)
    text = json.dumps(payload)
    assert url in text and "SELECT" in text
    assert "bob@corp.com" not in text


def test_approval_is_sent_and_unconfigured_is_reported(monkeypatch):
    from apr.notify import notify_approval

    sent = []
    assert notify_approval("inc-1", "medium", "r", "c", "SELECT 1", "http://x", KEY, webhook_url=URL,
                           opener=opener_returning(FakeResponse(), sent))
    assert "approval" in sent[0]["text"]
    monkeypatch.delenv("APR_SLACK_WEBHOOK_URL", raising=False)
    assert notify_approval("inc-1", "medium", "r", "c", "SELECT 1", "http://x", KEY) is False


def test_approval_delivery_failure_raises():
    from apr.notify import notify_approval

    with pytest.raises(NotificationError):
        notify_approval("inc-1", "medium", "r", "c", "SELECT 1", "http://x", KEY, webhook_url=URL,
                        opener=opener_returning(FakeResponse(500, "oops")))


def test_task_failure_payload_scrubs_and_sends():
    from apr.notify import notify_task_failure
    sent = []

    class R:
        status = 200
        def read(self): return b"ok"
        def __enter__(self): return self
        def __exit__(self, *a): return False

    def opener(req, timeout):
        sent.append(json.loads(req.data))
        return R()

    assert notify_task_failure("d", "gate", "r1", "boom for bob@example.com", b"k" * 32, webhook_url=URL, opener=opener)
    text = json.dumps(sent[0])
    assert "gate" in text and "bob@example.com" not in text
