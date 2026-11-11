from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import yaml

from uber_nyc.config import env_path
from uber_nyc.models.contract import CLASSIFICATIONS, ROLES, ZONES, Contract

CONTRACTS = env_path("CONTRACTS_DIR")
GENERATED = env_path("GENERATED_DIR")
ROLES_SQL = env_path("ROLES_SQL")

RULES = {"not_null", "unique", "accepted_values", "range", "regex"}
COLUMN_KEYS = {"name", "type", "nullable", "description", "classification"}
TYPES = {  # contract type -> (Hive type, Avro type)
    "string": ("STRING", "string"),
    "int": ("INT", "int"),
    "bigint": ("BIGINT", "long"),
    "double": ("DOUBLE", "double"),
    "boolean": ("BOOLEAN", "boolean"),
    "date": ("DATE", {"type": "int", "logicalType": "date"}),
    "timestamp": ("TIMESTAMP", {"type": "long", "logicalType": "timestamp-millis"}),
    "array<string>": ("ARRAY<STRING>", {"type": "array", "items": "string"}),
}


class ContractError(ValueError):
    """Raised when a contract breaks a rule or a privacy policy, or a schema change is unsafe."""


def load_contracts() -> list[Contract]:
    """Load and validate every contract in CONTRACTS_DIR.

    All problems are collected first, so one run reports every broken contract, including
    two contracts defining the same dataset.

    Returns:
        The contracts, sorted by file name.

    Raises:
        ContractError: Listing every violation, if any contract is invalid.
    """
    contracts, problems = [], []
    for path in sorted(CONTRACTS.glob("*.yaml")):
        c = Contract(path, yaml.safe_load(path.read_text()))
        problems += [f"{path.name}: {p}" for p in validate(c)]
        contracts.append(c)
    seen: dict[str, str] = {}
    for c in contracts:
        if c.dataset in seen:
            problems.append(f"{c.path.name}: dataset {c.dataset} also defined in {seen[c.dataset]}")
        seen[c.dataset] = c.path.name
    if problems:
        raise ContractError("Contract violations:\n  " + "\n  ".join(problems))
    return contracts


def validate(c: Contract) -> list[str]:
    """Check one contract against the structure rules and the privacy policies.

    Structure: required keys, known kind, zone and types, unique columns, valid roles and
    quality rules. Privacy: gold tables may not publish sensitive columns, and the viewer
    role may not read datasets that contain them.

    Args:
        c: The contract to check.

    Returns:
        A readable message per problem; empty if the contract is valid.
    """
    p = []
    for key in ("dataset", "kind", "owner", "description", "classification", "columns", "source"):
        if key not in c.raw:
            p.append(f"missing required key '{key}'")
    if p:
        return p
    if c.kind not in ("table", "stream"):
        p.append(f"kind must be table or stream, not {c.kind}")
    if c.kind == "table":
        if "." not in c.dataset or c.db not in ZONES:
            p.append(f"table dataset must be <zone>.<table> with zone in {sorted(ZONES)}")
        if c.raw.get("zone") != c.db:
            p.append(f"zone '{c.raw.get('zone')}' must match the database '{c.db}'")
    if c.kind == "stream" and "topic" not in c.raw:
        p.append("stream contracts need a topic")
    if c.classification not in CLASSIFICATIONS:
        p.append(f"classification must be one of {CLASSIFICATIONS}")
    names = set()
    for col in c.all_columns:
        n = col.get("name", "?")
        if n in names:
            p.append(f"duplicate column {n}")
        names.add(n)
        if set(col) - COLUMN_KEYS:  # usually an unquoted comma in a YAML flow mapping
            p.append(f"column {n}: unexpected keys {sorted(set(col) - COLUMN_KEYS)} (quote text containing commas)")
        if col.get("type") not in TYPES:
            p.append(f"column {n}: unknown type {col.get('type')} (allowed: {', '.join(TYPES)})")
        if c.col_class(col) not in CLASSIFICATIONS:
            p.append(f"column {n}: unknown classification {c.col_class(col)}")
    for role in c.raw.get("access", {}).get("read", []):
        if role not in ROLES:
            p.append(f"access.read: unknown role {role}")
    for rule in c.raw.get("quality", []):
        if rule.get("rule") not in RULES:
            p.append(f"unknown quality rule {rule.get('rule')} (allowed: {sorted(RULES)})")
        for col in rule.get("columns", []) + ([rule["column"]] if "column" in rule else []):
            if col not in names:
                p.append(f"quality rule {rule.get('rule')} references unknown column {col}")
    if c.kind == "table" and c.db == "gold" and c.sensitive_columns:
        p.append(f"gold tables may not publish sensitive columns: {c.sensitive_columns}")
    if c.sensitive_columns and "viewer" in c.readers:
        p.append(f"viewer may not read a dataset with sensitive columns {c.sensitive_columns}")
    return p


def hive_string(text: str) -> str:
    """Make text safe inside a single-quoted Hive string literal.

    Collapses whitespace onto one line and escapes backslashes and single quotes.

    Args:
        text: Any text, e.g. a multi-line description.

    Returns:
        The escaped text, without surrounding quotes.
    """
    return " ".join(str(text).split()).replace("\\", "\\\\").replace("'", "\\'")


def _col_comment(c: Contract, col: dict[str, Any]) -> str:
    """Build the Hive COMMENT for one column.

    The description is prefixed with the column's classification when it differs from the
    table's, e.g. "[sensitive:location] Pickup latitude".

    Args:
        c: The column's contract.
        col: Column definition.

    Returns:
        The escaped comment text.
    """
    cls = c.col_class(col)
    tag = "" if cls == c.classification else f"[{cls}] "
    return hive_string(tag + col.get("description", ""))


def hive_ddl(c: Contract) -> str:
    """Build the CREATE EXTERNAL TABLE statement for a table contract.

    The table is Parquet at `/lake/<zone>/<table>`, with column comments and governance
    TBLPROPERTIES (owner, classification, sensitive columns, retention, readers, source and
    the contract's hash) so the metadata travels with the table.

    Args:
        c: A table contract.

    Returns:
        The DDL statement, ending with ';'.
    """
    cols = ",\n".join(f"  `{col['name']}` {TYPES[col['type']][0]} COMMENT '{_col_comment(c, col)}'"
                      for col in c.columns)
    parts = c.raw.get("partitioned_by", [])
    props = {
        "governed": "true",
        "contract": c.path.name,
        "contract_sha256": c.sha256,
        "data_owner": c.owner,  # "owner" is reserved by Spark
        "classification": c.effective_classification,
        "sensitive_columns": ",".join(c.sensitive_columns),
        "retention_days": str(c.raw.get("retention_days", 0)),
        "freshness_sla_minutes": str(c.raw.get("freshness_sla_minutes", "")),
        "readers": ",".join(c.readers),
        "source": c.source.get("name", ""),
        "license": c.source.get("license", ""),
    }
    lines = [f"CREATE EXTERNAL TABLE IF NOT EXISTS {c.dataset} (", cols, ")", f"COMMENT '{hive_string(c.description)}'"]
    if parts:
        pcols = ", ".join(f"`{p['name']}` {TYPES[p['type']][0]} COMMENT '{_col_comment(c, p)}'" for p in parts)
        lines.append(f"PARTITIONED BY ({pcols})")
    lines += [
        "STORED AS PARQUET",
        f"LOCATION '{c.location}'",
        "TBLPROPERTIES (\n" + ",\n".join(f"  '{k}'='{hive_string(v)}'" for k, v in props.items()) + "\n)",
    ]
    return "\n".join(lines) + ";\n"


def database_ddl() -> dict[str, str]:
    """Build one CREATE DATABASE statement per lake zone.

    Each database lives at `/lake/<zone>`, so the Hive databases mirror the medallion zones.

    Returns:
        Zone name -> DDL statement (without ';').
    """
    return {z: f"CREATE DATABASE IF NOT EXISTS {z} COMMENT '{hive_string(d)}' LOCATION '/lake/{z}'"
            for z, d in ZONES.items()}


def grants(contracts: list[Contract]) -> str:
    """Build the SELECT grants for every table, from each contract's access.read.

    Run as the Hive admin, after the roles in ROLES_SQL exist.

    Args:
        contracts: All contracts; stream contracts are skipped.

    Returns:
        The grant statements, one per line.
    """
    out = ["SET ROLE ADMIN;"]
    for c in contracts:
        if c.kind == "table":
            out += [f"GRANT SELECT ON TABLE {c.dataset} TO ROLE {r};" for r in c.readers]
    return "\n".join(out) + "\n"


def avro_schema(c: Contract) -> dict[str, Any]:
    """Build the Avro record schema for a stream contract.

    Nullable fields become `["null", type]` with a null default, so later schema versions
    stay BACKWARD compatible in the Schema Registry.

    Args:
        c: A stream contract.

    Returns:
        The Avro schema as a dict, ready for `json.dumps`.
    """
    fields = []
    for col in c.columns:
        avro_type = TYPES[col["type"]][1]
        field = {"name": col["name"], "doc": " ".join(col.get("description", "").split())}
        if col.get("nullable", True):
            field.update(type=["null", avro_type], default=None)
        else:
            field["type"] = avro_type
        fields.append(field)
    name = "".join(part.capitalize() for part in c.topic.replace("-", ".").split("."))
    return {"type": "record", "name": name, "namespace": "nyc.uber.events",
            "doc": " ".join(c.description.split()), "fields": fields}


def dq_rules(contracts: list[Contract]) -> dict[str, dict[str, Any]]:
    """Collect the data-quality rules of every dataset, for the DQ checks in the jobs.

    A not_null rule is added for every column marked `nullable: false`.

    Args:
        contracts: All contracts.

    Returns:
        Dataset -> kind, freshness SLA, column types and rules.
    """
    out = {}
    for c in contracts:
        rules = [{"rule": "not_null", "columns": [col["name"] for col in c.all_columns if col.get("nullable") is False]}]
        rules = [r for r in rules if r["columns"]] + list(c.raw.get("quality", []))
        out[c.dataset] = {
            "kind": c.kind,
            "freshness_sla_minutes": c.raw.get("freshness_sla_minutes"),
            "columns": {col["name"]: col["type"] for col in c.all_columns},
            "rules": rules,
        }
    return out


def catalog(contracts: list[Contract]) -> list[dict[str, Any]]:
    """Build the data catalog from the contracts.

    Args:
        contracts: All contracts.

    Returns:
        One row per dataset, with the columns of gov.catalog except `applied_at`.
    """
    return [{
        "dataset": c.dataset, "kind": c.kind, "zone": c.raw.get("zone", "stream"),
        "owner": c.owner, "description": " ".join(c.description.split()),
        "classification": c.effective_classification, "sensitive_columns": c.sensitive_columns,
        "column_count": len(c.all_columns), "retention_days": int(c.raw.get("retention_days", 0)),
        "freshness_sla_minutes": c.raw.get("freshness_sla_minutes"), "readers": c.readers,
        "source_name": c.source.get("name"), "source_url": c.source.get("url"),
        "license": c.source.get("license"), "quality_rules": len(c.raw.get("quality", [])),
        "contract_sha256": c.sha256,
    } for c in contracts]


def render(contracts: list[Contract]) -> dict[Path, str]:
    """Render every generated file from the contracts.

    Produces the database and table DDL, the grants, an Avro schema per topic, the DQ rules
    and the catalog. The files are committed, so contract changes are reviewable as diffs.

    Args:
        contracts: All contracts.

    Returns:
        File path under GENERATED_DIR -> file content.
    """
    files: dict[Path, str] = {
        GENERATED / "hive" / "_databases.sql": "\n".join(f"{ddl};" for ddl in database_ddl().values()) + "\n",
    }
    for c in contracts:
        if c.kind == "table":
            files[GENERATED / "hive" / f"{c.dataset}.sql"] = hive_ddl(c)
        else:
            files[GENERATED / "avro" / f"{c.topic}-value.avsc"] = json.dumps(avro_schema(c), indent=2) + "\n"
    files[GENERATED / "hive" / "grants.sql"] = grants(contracts)
    files[GENERATED / "dq_rules.json"] = json.dumps(dq_rules(contracts), indent=2) + "\n"
    files[GENERATED / "catalog.json"] = json.dumps(catalog(contracts), indent=2) + "\n"
    return files


def sql_statements(text: str) -> list[str]:
    """Split SQL text into statements.

    Statements end with ';' at the end of a line; a ';' inside a COMMENT string is never at
    a line end, so descriptions containing ';' stay intact. `--` comment lines are dropped.

    Args:
        text: SQL text with one or more statements.

    Returns:
        The statements, without the trailing ';'.
    """
    body = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    return [s.strip() for s in re.split(r";[ \t]*$", body, flags=re.M) if s.strip()]
