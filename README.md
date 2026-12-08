# Agentic Pipeline Reliability

A transactions pipeline that detects its own data-quality failures and uses an LLM agent to propose a fix. The model only suggests. Deterministic code verifies the fix, decides what happens next, and asks a human when the risk is not low.

Stack: Airflow 3.4, Kubernetes (kind + Calico), Claude Haiku, MLflow on Databricks, Slack.

## How it works

1. The `transactions` DAG generates a synthetic POS batch and checks it against a data contract.
2. If the contract fails, it triggers the `incident_triage` DAG and waits for it (deferred, so no worker is held).
3. Triage redacts PII from the batch and builds a small evidence bundle.
4. An agent runs in a locked-down pod. It sees only the redacted sample and can only run read-only SQL on it. It returns a root cause and a fix as a single `SELECT`.
5. A gate re-runs the fix on the full batch and recomputes the risk. The agent's own claims are ignored.
6. The result is routed:

| Outcome | Action |
|---|---|
| Fix verified, rows and values preserved (only renames and numeric casts), confidence >= 0.7 | Applied automatically |
| Fix verified but rows or values change, or low confidence | Slack message, then approval in the Airflow UI |
| No fix, fix fails verification, or daily budget exceeded | Escalated to Slack |


## Faults the demo can inject

`schema_drift` (renamed column), `type_drift` (`"12.30 USD"` in a number column), `null_spike`, `duplicate_keys`, `empty_batch`, `epoch_timestamps` (ISO timestamps arrive as Unix seconds). Pick one with the `fault` param when triggering `transactions`.


## Setup

Requires Python 3.11, `uv`, Docker, `kind`, `kubectl`, `helm`.

```bash
# create .env with the keys from the Config table (optional with the offline backend)
make dev                 # virtualenv with all dependencies
make test lint eval      # unit tests, lint, offline eval (no API spend)
```

Run on a local cluster:

```bash
make cluster             # kind + Calico
make images              # build and load agent and Airflow images
make secrets             # create Kubernetes secrets from .env
make deploy              # namespaces, network policies, Airflow via Helm
make hmac-key            # set the redaction key (required)
make pool                # create the llm_agents and apr_budget pools
make verify-egress       # check the network policies
```

The Airflow UI is at http://localhost:8080. Trigger `transactions` with a fault.

Use `APR_BACKEND=offline` to run without an API key. A rule-based stand-in replaces the model.

## Config

| Variable | Default | Purpose |
|---|---|---|
| `APR_BACKEND` | `offline` | `anthropic` or `offline` |
| `APR_RULES_FIRST` | `1` | Try rules before the LLM. The Helm values set `0` |
| `APR_MODEL` | `claude-haiku-5-5` | Model name |
| `APR_MAX_STEPS`, `APR_MAX_TOTAL_TOKENS` | `8`, `40000` | Agent limits |
| `APR_PRICE_IN`, `APR_PRICE_OUT` | `1.0`, `5.0` | USD per million tokens. Check against current pricing |
| `APR_CACHE_TTL_DAYS` | `7` | Lifetime of a cached fix |
| `APR_TRIAGE_TIMEOUT_HOURS` | `4` | How long a `transactions` run waits for triage |
| `APR_DATA_RETENTION_HOURS` | `24` | Age after which batch files are deleted. Never less than the triage wait plus one hour |
| `ANTHROPIC_API_KEY` | | Stored as a Kubernetes secret |
| `DATABRICKS_HOST`, `DATABRICKS_TOKEN` | | MLflow logging. Falls back to a local store |
| `APR_SLACK_WEBHOOK_URL` | | Slack notifications |

Airflow Variables: `apr_hmac_key` (required), `apr_daily_budget_usd` (default `1.0`).
