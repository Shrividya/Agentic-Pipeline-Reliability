"""transactions: ingest a batch, check the contract, and self-heal a broken one through incident_triage.

A broken batch triggers incident_triage and waits for it. Triage hands back an approved fix, which is applied
to that same batch, so the run passes without a person touching the data. If triage cannot produce a fix that
makes the batch pass the contract (escalated, rejected, or the fix fails), the run fails and nothing is published.
"""

from __future__ import annotations

import json
import os
from datetime import timedelta
from pathlib import Path

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param, Variable, dag, task
from airflow.sdk.exceptions import AirflowFailException

from apr import cache as fix_cache
from apr.core.contract import check_batch, observed_columns
from apr.core.heal import heal
from apr.core.retention import discard, sweep
from apr.core.schemas import fingerprint
from apr.core.synthetic import TRANSACTIONS_CONTRACT, generate_batch
from apr.core.values import FAULTS

DATA_DIR = Path(os.environ.get("APR_DATA_DIR", "/opt/airflow/data"))
# How long a run waits for triage, which includes a human approving a medium-risk fix.
TRIAGE_TIMEOUT = timedelta(hours=float(os.environ.get("APR_TRIAGE_TIMEOUT_HOURS", "4")))
# Batch files older than this are deleted. Never shorter than a run's wait for triage (plus an hour of slack),
# or the sweep could remove the raw batch from under a run that is still waiting for approval.
RETENTION_HOURS = max(float(os.environ.get("APR_DATA_RETENTION_HOURS", "24")),
                      TRIAGE_TIMEOUT.total_seconds() / 3600 + 1)


def _stored_fix(fp: str) -> str | None:
    """The fix applied for this failure fingerprint, if one exists and has not expired."""
    entry = fix_cache.load(Variable.get(fix_cache.key(fp), default=None), fix_cache.ttl_days_from_env())
    return entry["report"].get("fix_sql") if entry else None


def _write(name: str, rows: list[dict]) -> str:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    path = DATA_DIR / name
    path.write_text(json.dumps(rows))
    return str(path)


@dag(dag_id="transactions", schedule=None, catchup=False,
     params={"fault": Param("schema_drift", enum=FAULTS), "rows": Param(100, type="integer")},
     tags=["pos", "transactions"])
def transactions():
    @task
    def ingest_and_check(params=None, run_id=None) -> dict:
        sweep(DATA_DIR, RETENTION_HOURS)  # expire old batch files, including raw ones left by failed runs
        raw = generate_batch(params["fault"], params["rows"])
        violations = check_batch(raw, TRANSACTIONS_CONTRACT)
        if not violations:
            return {"ok": True, "incident_id": run_id, "healed": False,
                    "clean_path": _write(f"{run_id}.clean.json", raw)}
        fp = fingerprint(violations, observed_columns(raw))
        # Fast path: a fix an earlier incident already got applied. Used only on a batch that is actually
        # broken, and kept only if the result passes the contract.
        fixed = heal(raw, _stored_fix(fp), TRANSACTIONS_CONTRACT)
        if fixed is not None:
            return {"ok": True, "incident_id": run_id, "healed": True,
                    "clean_path": _write(f"{run_id}.clean.json", fixed)}
        # the triage DAG, and heal_batch below, re-read the raw batch from here
        return {"ok": False, "incident_id": run_id, "batch_path": _write(f"{run_id}.json", raw),
                "fingerprint": fp, "violations": [v.model_dump() for v in violations]}

    @task.short_circuit
    def has_violations(result: dict) -> bool:
        return not result["ok"]

    @task
    def build_config_payload(result: dict) -> dict:
        return {"incident_id": result["incident_id"], "batch_path": result["batch_path"]}

    @task
    def heal_batch(result: dict) -> dict:
        """Apply the fix triage stored for this failure to this batch; fail if it does not fully repair it."""
        rows = json.loads(Path(result["batch_path"]).read_text())
        fixed = heal(rows, _stored_fix(result["fingerprint"]), TRANSACTIONS_CONTRACT)
        if fixed is None:
            kinds = [v["kind"] for v in result["violations"]]
            raise AirflowFailException(
                f"Data contract violated ({kinds}) and triage produced no fix that repairs it; nothing published")
        return {"ok": True, "incident_id": result["incident_id"], "healed": True,
                "clean_path": _write(f"{result['incident_id']}.clean.json", fixed)}

    @task
    def cleanup_raw_batch(result: dict) -> None:
        """Delete the raw, unredacted batch however the run ended: healed, failed, escalated or timed out.

        Runs as a teardown task, so it always executes but does not decide the run's state: a failed
        heal_batch still fails the run.
        """
        discard(result["batch_path"], DATA_DIR)

    res = ingest_and_check()
    payload = build_config_payload(res)
    triage = TriggerDagRunOperator(
        task_id="trigger_triage",
        trigger_dag_id="incident_triage",
        conf=payload,
        wait_for_completion=True,
        deferrable=True,  # frees the worker slot while a human may be approving the fix
        poke_interval=15,
        allowed_states=["success"],
        failed_states=["failed"],
        execution_timeout=TRIAGE_TIMEOUT,
    )
    healed = heal_batch(res)
    has_violations(res) >> payload >> triage >> healed
    healed >> cleanup_raw_batch(res).as_teardown()


transactions()
