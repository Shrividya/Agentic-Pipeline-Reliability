
"""incident_triage: evidence -> sandboxed agent pod(s) -> deterministic gate -> HITL -> apply.

One KubernetesPodOperator pod per incident via dynamic task mapping. The pod gets only redacted
evidence, no data credentials, no service-account token, and a locked-down securityContext.
"""

from __future__ import annotations

import json
import os
from datetime import timedelta
from pathlib import Path

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.providers.cncf.kubernetes.secret import Secret
from airflow.providers.cncf.kubernetes.utils.xcom_sidecar import PodDefaults
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import Variable, dag, task
from kubernetes.client import models as k8s

from apr import cache as fix_cache
from apr.agent.config import AgentConfig
from apr.budget import BudgetLedger
from apr.core.contract import check_batch
from apr.core.evidence import build_evidence
from apr.core.heal import heal
from apr.core.policy import decide
from apr.core.schemas import AgentReport
from apr.core.synthetic import TRANSACTIONS_CONTRACT
from apr.core.verify import verify_fix
from apr.notify import NotificationError, notify_approval, notify_escalation, notify_task_failure

# The XCom sidecar Airflow injects has no securityContext, so the `restricted` Pod Security Standard
# rejects the pod. Give it the same restricted context as the agent container instead of weakening
# the namespace policy.
PodDefaults.SIDECAR_CONTAINER.security_context = k8s.V1SecurityContext(
    allow_privilege_escalation=False,
    read_only_root_filesystem=True,
    capabilities=k8s.V1Capabilities(drop=["ALL"]),
)

NAMESPACE = os.environ.get("APR_NAMESPACE", "apr-agents")
IMAGE = os.environ.get("APR_AGENT_IMAGE", "apr-agent:dev")
BACKEND = os.environ.get("APR_BACKEND", "offline")
# How long a human has to approve a fix. Same setting as the `transactions` run's wait for triage, so the
# approval does not stay open after the run waiting on it has already failed.
TRIAGE_TIMEOUT = timedelta(hours=float(os.environ.get("APR_TRIAGE_TIMEOUT_HOURS", "4")))


def _key() -> bytes:
    # No default on purpose: a guessable pseudonymization key defeats the redaction.
    key = Variable.get("apr_hmac_key", default=None)
    if not key:
        raise RuntimeError("Airflow Variable 'apr_hmac_key' is not set; refusing to build evidence")
    return key.encode()


def _ledger() -> BudgetLedger:
    """Daily spend ledger. Callers hold the one-slot `apr_budget` pool, which serializes access."""
    limit = float(Variable.get("apr_daily_budget_usd", default="1.0"))
    return BudgetLedger(lambda: Variable.get("apr_budget_ledger", default=None),
                        lambda s: Variable.set("apr_budget_ledger", s), limit)


def _max_incident_cost() -> float:
    """Worst-case spend for one incident; zero for the offline backend."""
    cfg = AgentConfig.from_env()
    return cfg.cost_usd(0, cfg.max_total_tokens) if BACKEND == "anthropic" else 0.0


def alert_task_failure(context: dict) -> None:
    """on_failure_callback: tell Slack when a task crashes, since escalate only runs if gate succeeds.

    Must never raise (a broken alert must not mask the original failure) and must not depend on the
    state that may have caused the failure, so a missing HMAC key falls back to a throwaway one.
    """
    try:
        ti = context["task_instance"]
        try:
            key = _key()
        except Exception:
            key = os.urandom(32)
        exc = context.get("exception")
        error = f"{type(exc).__name__}: {exc}" if exc else "unknown error"
        base = os.environ.get("APR_AIRFLOW_URL", "http://localhost:8080").rstrip("/")
        url = f"{base}/dags/{ti.dag_id}/runs/{ti.run_id}/tasks/{ti.task_id}"
        notify_task_failure(ti.dag_id, ti.task_id, ti.run_id, error, key, url)
    except Exception as e:  # noqa: BLE001
        print(f"WARNING: failure alert could not be sent: {e}")


@dag(dag_id="incident_triage", schedule=None, catchup=False, max_active_runs=4, tags=["apr"],
     default_args={"on_failure_callback": alert_task_failure})
def incident_triage():
    @task(pool="apr_budget")
    def collect(dag_run=None) -> dict:
        conf = dag_run.conf
        rows = json.loads(Path(conf["batch_path"]).read_text())
        violations = check_batch(rows, TRANSACTIONS_CONTRACT)
        ev = build_evidence(conf["incident_id"], rows, TRANSACTIONS_CONTRACT, violations, _key())
        # reuse a fix that was applied before, unless it is older than the TTL or no longer repairs this
        # batch (a stale entry must not stop the agent from running)
        cached = fix_cache.load(Variable.get(fix_cache.key(ev.fingerprint()), default=None),
                                fix_cache.ttl_days_from_env())
        if cached and heal(rows, cached["report"].get("fix_sql"), TRANSACTIONS_CONTRACT) is None:
            cached = None
        reserved, over_budget = 0.0, False
        if not cached:
            reserved = _max_incident_cost()
            over_budget = not _ledger().reserve(reserved)
            reserved = 0.0 if over_budget else reserved
        return {"evidence": ev.model_dump_json(), "cached": cached,
                "fingerprint": ev.fingerprint(), "batch_path": conf["batch_path"],
                "reserved": reserved, "over_budget": over_budget}

    c = collect()

    @task
    def to_run(c: dict) -> list[list[str]]:
        # One pod per uncached incident; none when the budget refused the reservation.
        return [] if c["cached"] or c["over_budget"] else [[c["evidence"]]]

    agent = KubernetesPodOperator.partial(
        task_id="run_agent",
        namespace=NAMESPACE,
        image=IMAGE,
        image_pull_policy="IfNotPresent",
        cmds=["python", "-m", "apr.agent.cli"],
        env_vars=[k8s.V1EnvVar(name="APR_BACKEND", value=BACKEND),
                  k8s.V1EnvVar(name="APR_RULES_FIRST", value=os.environ.get("APR_RULES_FIRST", "1")),
                  k8s.V1EnvVar(name="APR_XCOM_PATH", value="/airflow/xcom/return.json")],
        secrets=[Secret("env", "ANTHROPIC_API_KEY", "apr-llm", "ANTHROPIC_API_KEY")] if BACKEND == "anthropic" else [],
        do_xcom_push=True,
        pool="llm_agents",
        get_logs=False,
        on_finish_action="delete_pod",
        automount_service_account_token=False,
        security_context=k8s.V1PodSecurityContext(
            run_as_non_root=True, run_as_user=10001, fs_group=10001,
            seccomp_profile=k8s.V1SeccompProfile(type="RuntimeDefault")),
        container_security_context={"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                    "capabilities": {"drop": ["ALL"]}},
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "100m", "memory": "128Mi"}, limits={"cpu": "500m", "memory": "512Mi"}),
        startup_timeout_seconds=180,
        # The egress-llm label is what k8s/network/02-egress-llm.yaml matches; offline pods never get it.
        labels={"app": "apr-agent", **({"apr.io/egress-llm": "true"} if BACKEND == "anthropic" else {})},
    ).expand(arguments=to_run(c))

    @task(trigger_rule="all_done", pool="apr_budget")
    def gate(c: dict, agent_out=None) -> dict:
        # agent_out is a list of XCom results (one per mapped pod), or empty on a cache hit.
        raw = c["cached"] or (agent_out[0] if agent_out else None)
        rows = json.loads(Path(c["batch_path"]).read_text())
        if raw:
            raw = json.loads(raw) if isinstance(raw, str) else raw
            report = AgentReport(**raw["report"])
            stats = raw.get("stats", {})
        else:
            report, stats = AgentReport(root_cause="agent pod produced no result", confidence=0.0), {}
        # Re-verify on the full batch and recompute risk; the agent's claims are ignored.
        verification = verify_fix(rows, report.fix_sql, TRANSACTIONS_CONTRACT)
        actual = float(stats.get("cost_usd", 0.0))
        if c["reserved"] or actual:
            _ledger().settle(c["reserved"], actual)
        decision = decide(report, verification, budget_exceeded=c["over_budget"])
        from apr.observability import log_incident

        ev = json.loads(c["evidence"])
        log_incident(ev["incident_id"], c["fingerprint"], report.model_dump(), stats,
                     verification.model_dump(), decision.model_dump(), _key())
        return {"decision": decision.model_dump(), "report": report.model_dump(),
                "incident_id": ev["incident_id"], "fingerprint": c["fingerprint"]}

    @task.branch
    def route(g: dict) -> str:
        return {"auto_remediate": "apply_fix", "require_approval": "notify_approval",
                "escalate": "escalate"}[g["decision"]["action"]]

    @task(retries=2, retry_delay=timedelta(seconds=15))
    def notify_approval_request(g: dict, run_id=None) -> None:
        # Unlike escalation, a lost ping must not block the approval itself: the request is still
        # pending in the Airflow UI. So a delivery failure is logged loudly and the flow continues.
        base = os.environ.get("APR_AIRFLOW_URL", "http://localhost:8080").rstrip("/")
        url = f"{base}/dags/incident_triage/runs/{run_id}/tasks/approve_fix/required_actions"
        try:
            notify_approval(g["incident_id"], g["decision"]["risk"], g["decision"]["reason"],
                            g["report"]["root_cause"], g["report"]["fix_sql"] or "", url, key=_key())
        except NotificationError as e:
            print(f"WARNING: approval request for {g['incident_id']} was NOT delivered to Slack: {e}")

    @task(retries=3, retry_delay=timedelta(seconds=30))
    def escalate(g: dict) -> None:
        # A failed Slack call raises, so Airflow retries and then shows the task as failed: an
        # escalation that nobody was told about must not look like a success.
        notify_escalation(g["incident_id"], g["decision"]["reason"], g["decision"]["risk"],
                          g["report"]["root_cause"], key=_key())

    @task(trigger_rule="none_failed_min_one_success")
    def apply_fix(g: dict) -> None:
        # The one place a fix is remembered, so only applied fixes are stored (a rejected one never is). The
        # waiting `transactions` run and any later batch with the same fingerprint read it from here.
        Variable.set(fix_cache.key(g["fingerprint"]), fix_cache.dump(g["report"]))
        print(f"applied verified transform for incident {g['incident_id']}")

    g = gate(c, agent.output)
    r = route(g)
    approve = ApprovalOperator(
        task_id="approve_fix",
        execution_timeout=TRIAGE_TIMEOUT,
        subject="Approve agent-proposed fix for incident {{ ti.xcom_pull(task_ids='gate')['incident_id'] }}",
        body="Root cause: {{ ti.xcom_pull(task_ids='gate')['report']['root_cause'] }}\n\n"
             "SQL: {{ ti.xcom_pull(task_ids='gate')['report']['fix_sql'] }}",
    )
    done = EmptyOperator(task_id="done", trigger_rule="none_failed_min_one_success")
    apply_t = apply_fix(g)
    escalate_t = escalate(g)
    notify_t = notify_approval_request.override(task_id="notify_approval")(g)
    r >> [apply_t, notify_t, escalate_t]
    notify_t >> approve >> apply_t
    [apply_t, escalate_t] >> done


incident_triage()
