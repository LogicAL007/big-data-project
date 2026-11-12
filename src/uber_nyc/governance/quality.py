from __future__ import annotations

import json
from typing import Any

from pyspark.sql import Column
from pyspark.sql import functions as F

from uber_nyc.governance.contracts import GENERATED


def load_rules(dataset: str) -> list[dict[str, Any]]:
    """Read a dataset's data-quality rules, as generated from its contract.

    Args:
        dataset: Contract dataset name, e.g. "uber.pickups".

    Returns:
        The rules from `dq_rules.json` (not_null, accepted_values, range, regex, unique).
    """
    return json.loads((GENERATED / "dq_rules.json").read_text())[dataset]["rules"]


def failure_reason(rules: list[dict[str, Any]]) -> Column:
    """Build a Spark column naming the first rule a row breaks.

    The result is null for a valid row and a short reason such as "range:lat" or
    "regex:base" otherwise, so rows can be split into valid and quarantined. Range,
    accepted-values and regex rules only judge non-null values; nulls are the not_null
    rule's job. Uniqueness needs the whole dataset and is skipped here.

    Args:
        rules: Rules from `load_rules`.

    Returns:
        A string column, null when every rule passes.
    """
    checks: list[tuple[Column, str]] = []
    for rule in rules:
        kind = rule["rule"]
        if kind == "not_null":
            checks += [(F.col(c).isNull(), f"not_null:{c}") for c in rule["columns"]]
            continue
        if kind == "unique":
            continue
        name = rule["column"]
        col = F.col(name)
        if kind == "accepted_values":
            checks.append((col.isNotNull() & ~col.isin(rule["values"]), f"accepted_values:{name}"))
        elif kind == "range":
            checks.append((col.isNotNull() & ~col.between(rule["min"], rule["max"]), f"range:{name}"))
        elif kind == "regex":
            checks.append((col.isNotNull() & ~col.rlike(rule["pattern"]), f"regex:{name}"))
    if not checks:
        return F.lit(None).cast("string")
    return F.coalesce(*[F.when(failed, F.lit(reason)) for failed, reason in checks])
