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

from apr.core.contract import check_batch
from apr.core.heal import fix_key, heal
from apr.core.synthetic import TRANSACTIONS_CONTRACT, generate_batch
from apr.core.values import FAULTS

DATA_DIR = Path(os.environ.get("APR_DATA_DIR", "/opt/airflow/data"))
# How long a run waits for triage, which includes a human approving a medium-risk fix.
TRIAGE_TIMEOUT = timedelta(hours=float(os.environ.get("APR_TRIAGE_TIMEOUT_HOURS", "4")))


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
        raw = generate_batch(params["fault"], params["rows"])
        if not check_batch(raw, TRANSACTIONS_CONTRACT):
            return {"ok": True, "incident_id": run_id, "healed": False,
                    "clean_path": _write(f"{run_id}.clean.json", raw)}
        # Fast path: a fix that an earlier incident already got approved. Applied only to a batch that is
        # actually broken, and kept only if the result passes the contract.
        fixed = heal(raw, Variable.get("apr_pos_transformations", default=None), TRANSACTIONS_CONTRACT)
        if fixed is not None:
            return {"ok": True, "incident_id": run_id, "healed": True,
                    "clean_path": _write(f"{run_id}.clean.json", fixed)}
        violations = check_batch(raw, TRANSACTIONS_CONTRACT)
        # the triage DAG, and heal_batch below, re-read the raw batch from here
        return {"ok": False, "incident_id": run_id, "batch_path": _write(f"{run_id}.json", raw),
                "violations": [v.model_dump() for v in violations]}

    @task.short_circuit
    def has_violations(result: dict) -> bool:
        return not result["ok"]

    @task
    def build_config_payload(result: dict) -> dict:
        return {"incident_id": result["incident_id"], "batch_path": result["batch_path"]}

    @task
    def heal_batch(result: dict) -> dict:
        """Apply the fix triage approved for this incident to this batch; fail if it does not fully repair it."""
        key = fix_key(result["incident_id"])
        rows = json.loads(Path(result["batch_path"]).read_text())
        fixed = heal(rows, Variable.get(key, default=None), TRANSACTIONS_CONTRACT)
        if fixed is None:
            kinds = [v["kind"] for v in result["violations"]]
            raise AirflowFailException(
                f"Data contract violated ({kinds}) and triage produced no fix that repairs it; nothing published")
        Variable.delete(key)
        return {"ok": True, "incident_id": result["incident_id"], "healed": True,
                "clean_path": _write(f"{result['incident_id']}.clean.json", fixed)}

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
    has_violations(res) >> payload >> triage >> heal_batch(res)


transactions()
