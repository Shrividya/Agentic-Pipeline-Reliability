# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## About this project

This is a portfolio project for learning safe agent design. It is not a production pipeline. Clear architecture matters more to me than a small scope, so a bit of over-engineering is fine if it teaches something about the trust boundary, redaction, sandboxing or the policy gate.

I'm solid on Airflow,Kubernetes, and working with LLMs/agents. When you explain something, start with the big picture in plain terms. Then ask me a question before you give the answer.

## How I want you to work

- Don't commit unless I ask. I do my own commits, so leave changes in the working tree.
- Run `make test` and `make lint` before you say something is done. If you touched the rules, the agent or a fault, run `make eval` too.
- Don't run `make eval-live`. It spends real API money. Ask me first.
- Don't remove comments that explain why something is done. The ones that say what the code already says are fine to cut.
- Keep the README in step when behavior changes. It's the source for the config table and the setup order.
- Don't do anything to the cluster (`deploy`, `secrets`, `clean`) unless I ask.

## Commands

You need Python 3.11, `uv` and a `.venv` in the repo root. The Makefile calls `.venv/bin/...` directly.

```bash
make dev          # venv + deps (Airflow is installed under its constraints file, minus the anthropic pin)
make test         # pytest
make lint         # ruff on src dags tests evals
make eval         # offline eval, no API calls. CI needs a perfect score
```

To run one test: `.venv/bin/python -m pytest tests/test_core.py::test_name -q`. Pytest already knows where `src` and `dags` are.

`tests/test_dags.py` imports the DAGs, so it's skipped if Airflow isn't installed. Without an API key, set `APR_BACKEND=offline` and a rule-based stand-in replaces the model.

## Design rule

The LLM suggests a fix and plain code decides whether to trust it. Don't let anything the agent says about itself (risk, confidence, row counts) drive a decision. Triage recomputes all of it on the full batch.

## How it fits together

Two DAGs in `dags/` do the work.

`transactions` generates a fake batch (`core/synthetic.py`, which can inject faults) and checks it against the contract in `core/contract.py`. A clean batch is written out. A broken one first looks for a cached fix, then triggers `incident_triage` and waits. The wait is deferrable so it doesn't hold a worker.

`incident_triage` builds redacted evidence (`core/evidence.py`), reserves budget (`budget.py`) and runs the agent in a locked-down pod. When the pod returns, it re-runs the fix on the whole batch (`core/verify.py`), computes the risk itself (`core/policy.py`) and picks a path: apply it, ask a human through Slack and the Airflow UI, or escalate (`notify.py`).

Applied fixes are saved per failure fingerprint in an Airflow Variable with a TTL (`cache.py`). The waiting `transactions` run gets its fix from there: `heal_batch` loads it, applies it (`core/heal.py`), re-checks the contract, publishes and deletes the raw file. If triage escalates, a human rejects, or the fix doesn't fully repair the batch, the run fails and nothing is published. Rejected fixes are never stored.

In the pod (`src/apr/agent/`), `loop.py` runs the model with step and token limits. Its tools (`tools.py`) are read-only SQL on the redacted sample plus a submit call. With `APR_RULES_FIRST=1`, `core/rules.py` goes first and handles easy faults without calling the model. The pod has no telemetry credentials. It records spans in `RunStats.trace`, and the gate turns them into the MLflow trace (`observability.py`).

A fix is always one `SELECT`, run through `core/sqlsandbox.py` (in-memory SQLite, read-only authorizer, time and size caps). SQLite returns 0/1 for booleans, so `verify.py` converts them back, only for columns the contract says are bool.

## Don't break these

- Redaction is the privacy boundary. Sensitive columns are dropped, identifiers become HMAC pseudonyms (key in the `apr_hmac_key` Variable, no default on purpose), and a final scan blocks anything that looks like an email or card number. The raw batch is not redacted, which is why `core/retention.py` deletes it after healing and sweeps old files. Deletion must never leave the data dir.
- Retention and the triage wait are linked. `dags/transactions.py` clamps `APR_DATA_RETENTION_HOURS` to at least the triage timeout plus an hour, and the `approve_fix` timeout in `incident_triage` must match `APR_TRIAGE_TIMEOUT_HOURS`. Change them together.
- The budget ledger has no lock of its own. It's safe only because the `apr_budget` pool has one slot.
- Email-like keys compare case-insensitively in `contract.normalize_value` and again in the dedupe rule in `rules.py`. Change both or neither.
- Egress is default-deny (`k8s/network/`). Only pods labelled `apr.io/egress-llm=true` can reach the Claude API.
- A new fault touches `core/values.py` (`FAULTS`), `core/synthetic.py`, `tests/test_core.py` and `evals/run_eval.py`. `epoch_timestamps` is the one fault no rule fixes, so offline it should escalate.
