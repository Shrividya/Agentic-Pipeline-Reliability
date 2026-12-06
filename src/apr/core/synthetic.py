"""Synthetic POS transaction batches with supplied faults. No real data, no real PII."""

from __future__ import annotations

import random
from datetime import UTC, datetime

from .schemas import ColumnSpec, Contract, Row
from .values import (
    CARD_BRANDS,
    CVM_METHODS,
    FAULTS,
    PAYMENT_METHODS,
    POS_ENTRY_MODES,
    STATUSES,
    TRANSACTION_TYPES,
)

__all__ = ["FAULTS", "TRANSACTIONS_CONTRACT", "generate_batch"]

TRANSACTIONS_CONTRACT = Contract(
    name="transactions",
    key="transaction_id",
    columns=[
        ColumnSpec(name="transaction_id", type="str"),
        ColumnSpec(name="timestamp", type="timestamp"),
        ColumnSpec(name="transaction_type", type="str"),
        ColumnSpec(name="status", type="str"),
        ColumnSpec(name="total_amount", type="float"),
        ColumnSpec(name="payment_method", type="str"),
        ColumnSpec(name="card_brand", type="str"),
        ColumnSpec(name="pos_entry_mode", type="str"),
        ColumnSpec(name="card_present", type="bool", pii="sensitive"),
        ColumnSpec(name="cvm_method", type="str"),
        ColumnSpec(name="auth_code", type="str", pii="sensitive"),
        ColumnSpec(name="response_code", type="str"),
        ColumnSpec(name="merchant_id", type="str", pii="sensitive"),
        ColumnSpec(name="terminal_id", type="str", pii="sensitive"),
        ColumnSpec(name="store_location", type="str", pii="sensitive"),
    ],
)



def generate_batch(fault: str = "healthy", n: int = 100, seed: int = 7) -> list[Row]:
    if fault not in FAULTS:
        raise ValueError(f"unknown fault {fault!r}")

    rnd = random.Random(seed)
    rows: list[Row] = []
    for i in range(n):
        mode = rnd.choice(POS_ENTRY_MODES)
        rows.append({
            "transaction_id": f"TXN-{1000 + i}",
            "timestamp": f"2026-01-{rnd.randint(1, 28):02d}T12:00:00",
            "transaction_type": rnd.choice(TRANSACTION_TYPES),
            "status": rnd.choice(STATUSES),
            "total_amount": round(rnd.random() * 100, 2),
            "payment_method": rnd.choice(PAYMENT_METHODS),
            "card_brand": rnd.choice(CARD_BRANDS),
            "pos_entry_mode": mode,
            "card_present": True if mode in ("KEYED", "CREDENTIAL_ON_FILE") else False,
            "cvm_method": rnd.choice(CVM_METHODS),
            "auth_code": f"{rnd.randint(0, 999999):06d}",
            "response_code": rnd.choice(["00", "05", "51", "91"]),
            "merchant_id": f"M{rnd.randint(1, 20):04d}",
            "terminal_id": f"T{rnd.randint(1, 50):05d}",
            "store_location": f"STORE-{rnd.randint(1, 10):03d}",
        })

    match fault:
        case "schema_drift":
            for r in rows:
                r["amount"] = r.pop("total_amount")
        case "type_drift":
            for r in rows:
                r["total_amount"] = f"{r['total_amount']:.2f} USD"
        case "null_spike":
            for r in rows:
                if rnd.random() < 0.4:
                    r["merchant_id"] = None
        case "duplicate_keys":
            rows += [dict(r) for r in rows[: max(1, n // 10)]]
        case "empty_batch":
            rows = []
        case "epoch_timestamps":  # upstream switched ISO text to Unix seconds; no rule covers this, so it needs the LLM
            for r in rows:
                r["timestamp"] = int(datetime.fromisoformat(r["timestamp"]).replace(tzinfo=UTC).timestamp())
    return rows
