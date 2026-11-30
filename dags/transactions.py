from __future__ import annotations
from pathlib import Path
import os
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, Param, task, Variable, chain
from airflow.sdk.exceptions import AirflowFailException

from apr.core.contract import check_batch
from apr.core.sqlsandbox import run_select
from apr.core.synthetic import generate_batch, TRANSACTIONS_CONTRACT
from apr.core.values import FAULTS

DATA_DIR = Path(os.environ.get("APR_DATA_DIR", "/opt/airflow/data"))

@dag(dag_id="transactions_pipeline",
     schedule=None,
     catchup=False,
     params={"fault": Param("schema_drift", enum=FAULTS),"rows": Param(100,type="integer")},
     tags= ["pos", "transactions"],
     )
def transactions_pipeline():
    @task
    def ingest_and_check(params=None, run_id=None) -> dict:
        raw = generate_batch(params["fault"], params["rows"])
        fix = Variable.get("apr_pos_transformations", default=None)
        rows = run_select(raw,fix) if fix else raw
        violations = check_batch(rows, TRANSACTIONS_CONTRACT)
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        raw_path= DATA_DIR/f"{run_id}.json"
        return {"ok": not violations,"incident_id": run_id, "batch_path": str(raw_path), "violations":[v.model_dump() for v in violations], "healed": bool(fix)}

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
        trigger_dag_id = "incident_trigger",
        conf=config_payload,
        wait_for_completion=False,
    )

    @task(trigger_rule="all_done")
    def fail_if_contract_violated(result: dict) -> None:
        if not result["ok"]:
            raise AirflowFailException(f"Data contract violated:{[v['kind'] for v in result['violations']]}")

    has_violations(res) >> config_payload >> trigger_sh >> fail_if_contract_violated(res)

transactions_pipeline()