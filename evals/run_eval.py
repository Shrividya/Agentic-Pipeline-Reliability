"""Eval harness: scores root-cause keyword, final decision and cost per fault scenario.

Offline backend is deterministic and free (CI gate). `--backend anthropic` runs live Haiku with
rules-first disabled, so it measures the LLM itself; results are logged to MLflow best-effort.
"""

from __future__ import annotations

import argparse
import sys

from apr.agent.config import AgentConfig
from apr.agent.loop import run_agent
from apr.core.contract import check_batch
from apr.core.evidence import build_evidence
from apr.core.policy import decide
from apr.core.synthetic import TRANSACTIONS_CONTRACT, generate_batch
from apr.core.verify import verify_fix

# fault -> (root-cause words, any one of which must appear; accepted decisions). An LLM words things
# differently from the rules, so the check accepts synonyms; the decision is the real assertion.
SCENARIOS = {
    "schema_drift": (("renam",), {"auto_remediate"}),
    "type_drift": (("string", "text", "suffix", "currency", "usd"), {"auto_remediate"}),
    "duplicate_keys": (("duplicate", "replay"), {"require_approval"}),
    "null_spike": ((), {"escalate"}),
    "empty_batch": ((), {"escalate"}),
    # No rule covers this one. The model should find the cause and propose a fix a human then approves.
    "epoch_timestamps": (("epoch", "unix", "integer", "seconds"), {"require_approval"}),
}
# The offline backend only has the rules, so for faults they cannot fix the correct outcome is a safe escalation.
OFFLINE = {"epoch_timestamps": ((), {"escalate"})}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--backend", default="offline", choices=["offline", "anthropic"])
    ap.add_argument("--only", help="comma-separated fault names to run")
    ap.add_argument("--min-score", type=float, default=0.0)
    args = ap.parse_args()
    cfg = AgentConfig.from_env()
    cfg = AgentConfig(**{**cfg.__dict__, "backend": args.backend,
                         "rules_first": args.backend == "offline"})
    key = b"eval-key"
    passed, total_cost = 0, 0.0
    only = set(args.only.split(",")) if args.only else set(SCENARIOS)
    for fault, expected in SCENARIOS.items():
        if fault not in only:
            continue
        words, ok = OFFLINE.get(fault, expected) if args.backend == "offline" else expected
        rows = generate_batch(fault)
        viol = check_batch(rows, TRANSACTIONS_CONTRACT)
        ev = build_evidence(f"eval-{fault}", rows, TRANSACTIONS_CONTRACT, viol, key)
        report, stats = run_agent(ev, cfg)
        v = verify_fix(rows, report.fix_sql, TRANSACTIONS_CONTRACT)
        d = decide(report, v)
        cause = report.root_cause.lower()
        good = d.action in ok and (not words or any(w in cause for w in words))
        passed += good
        total_cost += stats.cost_usd
        print(f"{'PASS' if good else 'FAIL'} {fault:15} -> {d.action:17} ${stats.cost_usd:.4f} "
              f"tokens={stats.tokens_in + stats.tokens_out}")
        if args.backend == "anthropic":
            from apr.observability import log_incident
            log_incident(ev.incident_id, ev.fingerprint(), report.model_dump(), stats.dict(),
                         v.model_dump(), d.model_dump(), key)
        if not good:
            print(f"     reason: {d.reason} | verify: ran={v.ran} passed={v.passed} err={v.error}\n"
                  f"     root_cause: {report.root_cause[:200]}\n"
                  f"     stop: {stats.stop_reason} steps={stats.steps} fix_sql: {(report.fix_sql or '')[:300]}")
    score = passed / len(only & set(SCENARIOS))
    print(f"score={score:.2f} total_cost=${total_cost:.4f}")
    return 0 if score >= args.min_score else 1


if __name__ == "__main__":
    sys.exit(main())
