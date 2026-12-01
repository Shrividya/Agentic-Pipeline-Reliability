"""Pod entrypoint: read redacted evidence, run the agent, write the XCom return file."""

from __future__ import annotations

import os
import resource
import sys
from pathlib import Path

from apr.core.schemas import Evidence

from .config import AgentConfig
from .loop import dump, run_agent


def harden() -> None:
    """Best-effort in-process limits (pod securityContext is the primary boundary)."""
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    resource.setrlimit(resource.RLIMIT_FSIZE, (50 * 1024 * 1024, 50 * 1024 * 1024))


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    harden()
    if argv:
        raw = argv[0] if argv[0].lstrip().startswith("{") else Path(argv[0]).read_text()
    else:
        raw = os.environ["APR_EVIDENCE"]
    ev = Evidence.model_validate_json(raw)
    report, stats = run_agent(ev, AgentConfig.from_env())
    out = dump(report, stats)
    xcom = Path(os.environ.get("APR_XCOM_PATH", "/airflow/xcom/return.json"))
    try:
        xcom.parent.mkdir(parents=True, exist_ok=True)
        xcom.write_text(out)
    except OSError:
        pass  # running outside a KPO pod
    print(out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
