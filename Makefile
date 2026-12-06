.PHONY: dev test lint eval eval-live cluster verify-egress images deploy secrets hmac-key pool clean
PY ?= .venv/bin/python

-include .env
export
CTX := kind-apr
K := kubectl --context $(CTX)

test:
	PYTHONPATH=src $(PY) -m pytest -q

lint:
	.venv/bin/ruff check src dags tests evals

eval:  # offline, free, deterministic: the CI regression gate
	PYTHONPATH=src $(PY) evals/run_eval.py --backend offline --min-score 1.0

eval-live:  # opt-in: real api calls and logs to MLflow
	PYTHONPATH=src APR_BACKEND=anthropic APR_RULES_FIRST=0 $(PY) evals/run_eval.py --backend anthropic

AIRFLOW_VERSION := 3.4.0
PYTHON_VERSION := 3.11

# The Airflow constraints pin anthropic below what pyproject.toml requires, so drop that one pin.
dev:
	uv venv --clear --python $(PYTHON_VERSION) .venv
	curl -sSf https://raw.githubusercontent.com/apache/airflow/constraints-$(AIRFLOW_VERSION)/constraints-$(PYTHON_VERSION).txt \
	  | grep -v -i '^anthropic==' > .venv/constraints.txt
	uv pip install --python .venv/bin/python -e ".[dev,agent,mlflow,airflow]" --constraint .venv/constraints.txt

CALICO_VERSION := v3.33.0

cluster:  # kind without its default CNI, then Calico Open Source so NetworkPolicy is enforced
	kind create cluster --config deploy/kind-config.yaml
	$(K) create -f https://raw.githubusercontent.com/projectcalico/calico/$(CALICO_VERSION)/manifests/tigera-operator.yaml
	until $(K) get crd installations.operator.tigera.io apiservers.operator.tigera.io >/dev/null 2>&1; do sleep 3; done
	$(K) wait --for=condition=Established crd/installations.operator.tigera.io crd/apiservers.operator.tigera.io --timeout=120s
	$(K) apply -f deploy/calico-installation.yaml
	until $(K) get tigerastatus calico apiserver >/dev/null 2>&1; do sleep 5; done
	$(K) wait --for=condition=Available tigerastatus/calico tigerastatus/apiserver --timeout=600s
	$(K) wait --for=condition=Ready nodes --all --timeout=300s

verify-egress:  # check the egress policies
	CTX=$(CTX) bash scripts/verify_egress.sh

images:
	docker build -f docker/agent.Dockerfile -t apr-agent:dev .
	docker build -f docker/airflow.Dockerfile -t apr-airflow:dev .
	kind load docker-image apr-agent:dev apr-airflow:dev --name apr

secrets:  # creates the namespaces first: on a fresh cluster `deploy` has not run yet, so they do not exist
	$(K) apply -f k8s/namespace.yaml
	$(K) create secret generic apr-databricks -n airflow \
	  --from-literal=host="$$DATABRICKS_HOST" --from-literal=token="$$DATABRICKS_TOKEN" \
	  --dry-run=client -o yaml | $(K) apply -f -
	$(K) create secret generic apr-slack -n airflow \
	  --from-literal=webhook_url="$$APR_SLACK_WEBHOOK_URL" --dry-run=client -o yaml | $(K) apply -f -
	$(K) create secret generic apr-llm -n apr-agents \
	  --from-literal=ANTHROPIC_API_KEY="$$ANTHROPIC_API_KEY" --dry-run=client -o yaml | $(K) apply -f -

deploy:
	$(K) apply -f k8s/namespace.yaml
	$(K) apply -f k8s/network/
	helm repo add apache-airflow https://airflow.apache.org && helm repo update
	helm --kube-context $(CTX) upgrade --install airflow apache-airflow/airflow --version 1.22.0 \
	  -n airflow -f deploy/airflow-values.yaml

hmac-key:  # pseudonymization key for PII redaction; evidence building refuses to run without it
	$(K) exec -n airflow airflow-scheduler-0 -c scheduler -- \
	  airflow variables set apr_hmac_key "$$(openssl rand -hex 32)"

pool:  # llm_agents caps concurrent agent pods; apr_budget (1 slot) serializes the spend ledger
	$(K) exec -n airflow airflow-scheduler-0 -c scheduler -- airflow pools set llm_agents 2 "LLM agent pods"
	$(K) exec -n airflow airflow-scheduler-0 -c scheduler -- airflow pools set apr_budget 1 "Budget ledger lock"

clean:
	kind delete cluster --name apr
