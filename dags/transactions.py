from __future__ import annotations

import json
import os
from pathlib import Path

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param, Variable, dag, task
from airflow.sdk.exceptions import AirflowFailException

from apr.core.contract import check_batch
from apr.core.sqlsandbox import SqlError, run_select
from apr.core.synthetic import TRANSACTIONS_CONTRACT, generate_batch
from apr.core.values import FAULTS

DATA_DIR = Path(os.environ.get("APR_DATA_DIR", "/opt/airflow/data"))

@dag(dag_id="transactions",
     schedule=None,
     catchup=False,
     params={"fault": Param("schema_drift", enum=FAULTS),"rows": Param(100,type="integer")},
     tags= ["pos", "transactions"],
     )
def transactions():
    @task
    def ingest_and_check(params=None, run_id=None) -> dict:
        raw = generate_batch(params["fault"], params["rows"])
        fix = Variable.get("apr_pos_transformations", default=None)
        violations = check_batch(raw, TRANSACTIONS_CONTRACT)
        healed = False
        if violations and fix:
            # Apply the stored fix only to a batch that is actually broken, and keep the result only if
            # it passes the contract. A healthy batch is never rewritten and a stale fix cannot mask
            # or cause new breakage.
            try:
                candidate = run_select(raw, fix)
            except SqlError:
                candidate = None
            if candidate is not None and not check_batch(candidate, TRANSACTIONS_CONTRACT):
                violations, healed = [], True
        if violations:
            DATA_DIR.mkdir(parents=True, exist_ok=True)
            raw_path = DATA_DIR / f"{run_id}.json"
            raw_path.write_text(json.dumps(raw))  # the triage DAG re-reads the batch from here
            return {"ok": not violations, "incident_id": run_id, "batch_path": str(raw_path),
                "violations": [v.model_dump() for v in violations], "healed": healed}
        else:
            return {"ok": True, "incident_id": run_id,"healed": healed}

    @task.short_circuit
    def has_violations(results: dict) -> bool:
        return not results["ok"]

    @task
    def build_config_payload(result: dict) -> dict:
        return {"incident_id": result["incident_id"],"batch_path": result["batch_path"]}

    res = ingest_and_check()
    config_payload = build_config_payload(res)
    trigger_sh = TriggerDagRunOperator(
        task_id = "trigger_triage",
        trigger_dag_id = "incident_triage",
        conf=config_payload,
        wait_for_completion=False,
    )

    @task(trigger_rule="all_done")
    def fail_if_contract_violated(result: dict) -> None:
        if not result["ok"]:
            raise AirflowFailException(f"Data contract violated:{[v['kind'] for v in result['violations']]}")

    has_violations(res) >> config_payload >> trigger_sh >> fail_if_contract_violated(res)

transactions()