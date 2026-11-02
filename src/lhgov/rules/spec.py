"""Dataset contracts and rules, loaded from config/datasets/*.yml.

A dataset spec says where a dataset's partitions live, what its key is,
which column types it promises, and which rules gate it. Every rule carries
one of three severities:

    warn        record the breach, publish every row
    quarantine  hold the breaching rows back, publish the rest
    fail        block the whole partition (breaches up to max_failure_rate
                are quarantined instead of blocking)

A row rule can list `exceptions`: rows a reviewer has accepted for that rule
(say, a 30% one-day move that really happened). Each names the row by
contract columns and must carry a `note` and a `reviewed` date, so the
decision is in version control with its reason rather than repeated in the
quarantine every day.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

SEVERITIES = ("warn", "quarantine", "fail")
EXCEPTION_FIELDS = ("note", "reviewed")
TYPE_FAMILIES = ("string", "float", "int", "datetime", "datetime_utc", "bool")

# Checks that judge individual rows (they can quarantine).
ROW_KINDS = {
    "not_null", "range", "allowed_values", "pattern", "unique", "expression", "cross_source",
    "ts_stale", "ts_mad_outlier", "ts_spike", "ts_split_adjustment", "ts_unexplained_jump",
}
# Checks that judge the partition or a whole series (they can warn or block).
DATASET_KINDS = {"schema", "freshness", "row_count", "ts_gaps", "ts_series_lag", "sequence_gap"}

REQUIRED_PARAMS: dict[str, tuple[str, ...]] = {
    "not_null": ("columns",),
    "range": ("columns",),
    "allowed_values": ("column", "values"),
    "pattern": ("column", "regex"),
    "unique": ("columns",),
    "expression": ("expr",),
    "cross_source": ("reference", "keys", "column", "tolerance"),
    "ts_stale": ("value_column",),
    "ts_mad_outlier": ("value_column",),
    "ts_spike": ("value_column",),
    "ts_split_adjustment": ("adjusted_columns", "split_column"),
    "ts_unexplained_jump": ("value_column",),
    "schema": (),
    "freshness": ("column", "max_lag_days"),
    "row_count": (),
    "ts_gaps": (),
    "ts_series_lag": ("max_lag_periods",),
    "sequence_gap": ("column",),
}


class SpecError(ValueError):
    """A dataset or rule definition that cannot be run as written."""


@dataclass(frozen=True)
class Rule:
    rule_id: str
    kind: str
    severity: str
    params: dict[str, Any] = field(default_factory=dict)
    max_failure_rate: float = 0.0
    description: str = ""

    @property
    def is_row_rule(self) -> bool:
        return self.kind in ROW_KINDS


@dataclass(frozen=True)
class DatasetSpec:
    dataset_id: str
    layer: str
    path: str
    primary_key: tuple[str, ...]
    contract: dict[str, str]
    rules: tuple[Rule, ...]
    source_id: str | None = None
    optional_columns: tuple[str, ...] = ()
    series_key: tuple[str, ...] = ()
    date_column: str | None = None
    max_quarantine_rate: float = 0.05
    file_format: str = "parquet"
    description: str = ""

    @property
    def references(self) -> tuple[str, ...]:
        """Other datasets this spec's rules read (cross-source values, split events)."""
        refs = []
        for r in self.rules:
            for key in ("reference", "split_reference"):
                ref = r.params.get(key)
                if ref and ref not in refs:
                    refs.append(ref)
        return tuple(refs)

    def rule_set_hash(self) -> str:
        payload = {
            "contract": self.contract,
            "pk": list(self.primary_key),
            "max_quarantine_rate": self.max_quarantine_rate,
            "rules": [
                {"id": r.rule_id, "kind": r.kind, "severity": r.severity,
                 "params": r.params, "max_failure_rate": r.max_failure_rate}
                for r in self.rules
            ],
        }
        blob = json.dumps(payload, sort_keys=True, default=str).encode()
        return hashlib.sha256(blob).hexdigest()[:16]


def _parse_rule(raw: dict, dataset_id: str) -> Rule:
    try:
        rule_id, kind, severity = raw["id"], raw["kind"], raw["severity"]
    except KeyError as exc:
        raise SpecError(f"{dataset_id}: rule missing {exc}") from exc
    if kind not in ROW_KINDS | DATASET_KINDS:
        raise SpecError(f"{dataset_id}.{rule_id}: unknown kind '{kind}'")
    if severity not in SEVERITIES:
        raise SpecError(f"{dataset_id}.{rule_id}: severity must be one of {SEVERITIES}")
    if severity == "quarantine" and kind in DATASET_KINDS:
        raise SpecError(
            f"{dataset_id}.{rule_id}: '{kind}' judges the partition, not rows, so it cannot quarantine; "
            "use warn or fail"
        )
    params = {k: v for k, v in raw.items() if k not in ("id", "kind", "severity", "max_failure_rate", "description")}
    if "where" in params and kind == "schema":
        raise SpecError(f"{dataset_id}.{rule_id}: a schema rule judges columns, so 'where' does not apply")
    missing = [p for p in REQUIRED_PARAMS[kind] if p not in params]
    if missing:
        raise SpecError(f"{dataset_id}.{rule_id}: '{kind}' needs {missing}")
    rate = float(raw.get("max_failure_rate", 0.0))
    if not 0.0 <= rate < 1.0:
        raise SpecError(f"{dataset_id}.{rule_id}: max_failure_rate must be in [0, 1)")
    return Rule(rule_id, kind, severity, params, rate, raw.get("description", ""))


def _check_exceptions(rule: Rule, dataset_id: str, contract: dict[str, str]) -> None:
    exceptions = rule.params.get("exceptions")
    if exceptions is None:
        return
    where = f"{dataset_id}.{rule.rule_id}"
    if rule.kind not in ROW_KINDS:
        raise SpecError(f"{where}: exceptions name rows, and '{rule.kind}' does not judge rows")
    if not isinstance(exceptions, list):
        raise SpecError(f"{where}: exceptions must be a list")
    for exc in exceptions:
        if not isinstance(exc, dict) or not str(exc.get("note") or "").strip() or not exc.get("reviewed"):
            raise SpecError(f"{where}: every exception needs a note and a reviewed date: {exc!r}")
        columns = [c for c in exc if c not in EXCEPTION_FIELDS]
        unknown = [c for c in columns if c not in contract]
        if not columns or unknown:
            raise SpecError(f"{where}: an exception must name its row by contract columns (unknown: {unknown})")


def parse_dataset_spec(raw: dict) -> DatasetSpec:
    dataset_id = raw.get("dataset")
    if not dataset_id or "." not in dataset_id:
        raise SpecError("dataset id must look like '<layer>.<name>'")
    contract = {str(k): str(v) for k, v in (raw.get("contract") or {}).items()}
    bad = {c: t for c, t in contract.items() if t not in TYPE_FAMILIES}
    if bad:
        raise SpecError(f"{dataset_id}: unknown type families {bad}; use {TYPE_FAMILIES}")
    pk = tuple(raw.get("primary_key") or ())
    if not pk or any(c not in contract for c in pk):
        raise SpecError(f"{dataset_id}: primary_key must be non-empty and part of the contract")
    rules = tuple(_parse_rule(r, dataset_id) for r in raw.get("rules") or ())
    ids = [r.rule_id for r in rules]
    if len(ids) != len(set(ids)):
        raise SpecError(f"{dataset_id}: duplicate rule ids")
    spec = DatasetSpec(
        dataset_id=dataset_id,
        layer=raw.get("layer", dataset_id.split(".")[0]),
        path=raw["path"],
        primary_key=pk,
        contract=contract,
        rules=rules,
        source_id=raw.get("source_id"),
        optional_columns=tuple(raw.get("optional_columns") or ()),
        series_key=tuple(raw.get("series_key") or ()),
        date_column=raw.get("date_column"),
        max_quarantine_rate=float(raw.get("max_quarantine_rate", 0.05)),
        file_format=raw.get("file_format", "parquet"),
        description=raw.get("description", ""),
    )
    for r in rules:
        _check_exceptions(r, dataset_id, contract)
    ts_kinds = {"ts_stale", "ts_mad_outlier", "ts_spike", "ts_split_adjustment",
                "ts_unexplained_jump", "ts_gaps", "ts_series_lag"}
    if any(r.kind in ts_kinds for r in rules) and not (spec.series_key and spec.date_column):
        raise SpecError(f"{dataset_id}: time-series rules need series_key and date_column")
    return spec


def load_dataset_specs(config_dir: Path) -> dict[str, DatasetSpec]:
    specs: dict[str, DatasetSpec] = {}
    for path in sorted((Path(config_dir) / "datasets").glob("*.yml")):
        spec = parse_dataset_spec(yaml.safe_load(path.read_text(encoding="utf-8")))
        if spec.dataset_id in specs:
            raise SpecError(f"{spec.dataset_id} defined twice ({path.name})")
        specs[spec.dataset_id] = spec
    for spec in specs.values():
        for ref in spec.references:
            if ref not in specs:
                raise SpecError(f"{spec.dataset_id}: cross_source reference '{ref}' is not a known dataset")
    return specs
