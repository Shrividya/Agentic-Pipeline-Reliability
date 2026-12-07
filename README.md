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

When triage approves a fix (automatically, or after a human approves it), it stores the fix under the failure's fingerprint, and the waiting `transactions` run's `heal_batch` task applies it to the same batch, re-checks the contract and publishes the repaired rows, so the run passes. If triage escalates, a human rejects the fix, or the fix does not fully repair the batch, the run fails and nothing is published. That one store (an Airflow Variable per fingerprint, 7-day TTL) is also how a later batch with the same failure is repaired in `ingest_and_check` without calling triage again. Only fixes that were actually applied are stored, so a rejected fix is never reused. A stored fix is a standing approval: it is reused only on a batch that is actually broken and only if the result passes the contract. Triage ignores a stored fix that no longer repairs the batch, so a stale entry cannot stop the agent from running.

A run waits up to `APR_TRIAGE_TIMEOUT_HOURS` (default 4) for triage, which includes a human approving a medium-risk fix. The `approve_fix` task in `incident_triage` has the same limit, so an approval nobody acts on times out, the triage run fails, and the fix is never stored.

## Faults the demo can inject

`schema_drift` (renamed column), `type_drift` (`"12.30 USD"` in a number column), `null_spike`, `duplicate_keys`, `empty_batch`, `epoch_timestamps` (ISO timestamps arrive as Unix seconds). Pick one with the `fault` param when triggering `transactions`.

## Safety and cost controls

- **PII**: sensitive columns are dropped, direct identifiers are replaced with HMAC pseudonyms, free text is scrubbed, and a final scan blocks the run if anything looks like an email or card number.
- **SQL**: model-written SQL runs on an in-memory SQLite copy with an authorizer that allows reads only, a 5-second time limit and a 1 MB cap on any single value.
- **Retention**: the raw batch file holds unredacted data, so `heal_batch` deletes it as soon as the repaired batch is written, and each ingest deletes batch files older than the retention window (this also covers raw files left by failed runs). Deletion is limited to the data directory.
- **Pod**: non-root, read-only filesystem, no capabilities, no service account token, resource limits, `restricted` Pod Security Standard.
- **Network**: default deny. Only pods labelled `apr.io/egress-llm=true` can reach the Claude API. A Calico policy blocks the cloud metadata address. `make verify-egress` tests this.
- **Cost**: rules handle simple faults with no LLM call. Applied fixes are remembered for 7 days. The agent has step and token limits. A daily budget is reserved before each run and settled after it.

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

## Layout

```
src/apr/core/     contract check, redaction, SQL sandbox, verify, heal, rules, policy
src/apr/agent/    agent loop, tools, prompts, pod entrypoint
src/apr/          budget ledger, fix cache, Slack, MLflow logging
dags/             transactions and incident_triage
k8s/, deploy/     namespaces, RBAC, network policies, kind and Helm config
docker/           agent and Airflow images
evals/            per-fault eval, used as the CI gate
scripts/          egress verification
tests/
```

## Evals

`make eval` runs every fault through the offline backend and fails if any decision is wrong. It tests the rules, not the model. `epoch_timestamps` is the one fault no rule fixes: offline it must escalate safely, and with the live model it should end in `require_approval`. A scripted-model unit test covers the same path in CI without an API call. `make eval-live` runs the real model with rules disabled and logs to MLflow. It costs money.

## Known limitations

- The budget ledger is an Airflow Variable and is only safe because a one-slot pool serializes access. A run killed mid-flight holds its reservation until the day rolls over (UTC).
- PII scrubbing uses regexes. They are deliberately broad and can over-redact numbers.
- Verified fixes are SQLite SQL. They may need translating for a real warehouse.
- The Claude API IP ranges in `k8s/network/02-egress-llm.yaml` are hardcoded. Re-check them against Anthropic's published list.
- The agent runs under the LocalExecutor with a shared data directory. This is a demo setup, not a production one.
- The data directory is not on a persistent volume. Recreating the scheduler pod loses batch files, so a run that is waiting for triage at that moment fails at `heal_batch`.
