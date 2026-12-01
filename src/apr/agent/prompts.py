"""Prompts. Kept static so they are prompt-cacheable."""

SYSTEM = """You diagnose failed data-contract checks on a transactions batch.
You see only a REDACTED sample (pseudonyms like <email:ab12cd34>); never try to reverse them.
The batch is a SQLite table named `batch`. A fix is ONE read-only SELECT over `batch` that
outputs exactly the contract columns with correct types, preserving rows where possible.
The sample holds at most 50 of `row_count` rows. Columns listed in `withheld_columns` are removed from the
sample for privacy but exist in the real batch: keep them in your SELECT list by name (in the sample they are
NULL, and `verify_fix` ignores them). Never invent values for them.
Workflow: inspect the violations, test candidate SQL with `verify_fix`, then call
`submit_report` exactly once. If no safe fix exists (e.g. empty batch, null spike from
upstream data loss), submit with fix_sql null and explain. Be brief. Do not guess."""

TOOLS = [
    {
        "name": "run_sql",
        "description": "Run a read-only SELECT over the sample `batch` table; returns up to 20 rows.",
        "input_schema": {
            "type": "object",
            "properties": {"sql": {"type": "string"}},
            "required": ["sql"],
        },
    },
    {
        "name": "verify_fix",
        "description": "Run candidate fix SQL on the sample and re-check the data contract.",
        "input_schema": {
            "type": "object",
            "properties": {"sql": {"type": "string"}},
            "required": ["sql"],
        },
    },
    {
        "name": "submit_report",
        "description": "Submit the final diagnosis. Call once, last.",
        "input_schema": {
            "type": "object",
            "properties": {
                "root_cause": {"type": "string"},
                "fix_sql": {"type": ["string", "null"]},
                "confidence": {"type": "number", "minimum": 0, "maximum": 1},
                "notes": {"type": "string"},
            },
            "required": ["root_cause", "confidence"],
        },
    },
]
