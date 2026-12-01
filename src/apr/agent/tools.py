"""Tool implementations. All operate on the redacted sample only."""

from __future__ import annotations

import json

from apr.core.schemas import AgentReport, Evidence
from apr.core.sqlsandbox import SqlError, run_select
from apr.core.verify import verify_fix


class Tools:
    def __init__(self, ev: Evidence, max_chars: int = 2_000) -> None:
        self.ev = ev
        self.max_chars = max_chars
        self.report: AgentReport | None = None

    def call(self, name: str, args: dict) -> str:
        try:
            if name == "run_sql":
                out = run_select(self.ev.sample_rows, args["sql"], limit=20,
                                 extra_columns=tuple(self.ev.withheld_columns))
                text = json.dumps(out, default=str)
            elif name == "verify_fix":
                text = verify_fix(self.ev.sample_rows, args["sql"], self.ev.contract,
                                  self.ev.withheld_columns).model_dump_json()
            elif name == "submit_report":
                self.report = AgentReport(**{k: v for k, v in args.items() if k in AgentReport.model_fields})
                text = "ok"
            else:
                text = f"error: unknown tool {name}"
        except (SqlError, KeyError, ValueError) as e:
            text = f"error: {e}"
        return text[: self.max_chars]
