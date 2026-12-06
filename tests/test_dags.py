"""Both DAGs must import cleanly, the way Airflow loads them. Catches broken imports before a deploy does.

The DAGs are parsed in a subprocess that runs outside the repo with only `src/` on the path. That matches
the Airflow image, where `apr` is an installed package and the repo root is not importable, so an import
such as `from src.apr ...` fails here as it would in the cluster.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow.providers.cncf.kubernetes")
pytest.importorskip("airflow.providers.standard")

REPO = Path(__file__).resolve().parent.parent

PARSE = """
import json, sys
from airflow.dag_processing.dagbag import DagBag
bag = DagBag(dag_folder=sys.argv[1])
t = bag.dags["transactions"].task_dict if "transactions" in bag.dags else {}
cleanup = t.get("cleanup_raw_batch")
print(json.dumps({"errors": {k: v[-500:] for k, v in bag.import_errors.items()}, "dags": sorted(bag.dag_ids),
                  "cleanup_is_teardown": bool(cleanup and cleanup.is_teardown),
                  "cleanup_upstream": sorted(cleanup.upstream_task_ids) if cleanup else []}))
"""


def test_dags_import_without_errors(tmp_path):
    env = {**os.environ, "AIRFLOW_HOME": str(tmp_path), "PYTHONPATH": str(REPO / "src"),
           "AIRFLOW__CORE__LOAD_EXAMPLES": "False"}
    proc = subprocess.run([sys.executable, "-c", PARSE, str(REPO / "dags")], cwd=tmp_path, env=env,
                          capture_output=True, text=True, timeout=120)
    assert proc.returncode == 0, proc.stderr[-2000:]
    result = json.loads(proc.stdout.strip().splitlines()[-1])
    assert result["errors"] == {}
    assert {"transactions", "incident_triage"} <= set(result["dags"])
    # The raw batch must be removed however the run ends, without the cleanup masking a failed heal_batch.
    assert result["cleanup_is_teardown"] and "heal_batch" in result["cleanup_upstream"]
