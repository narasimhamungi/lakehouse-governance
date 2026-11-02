"""Evaluates a dataset spec against one partition and splits the rows into
published, quarantined and dropped.

Order of work:
  1. schema check on the raw frame (missing/incompatible columns)
  2. coercion to the contract's types; values that cannot be coerced
     (e.g. "N/A" in a price column) are quarantined by the implicit
     `type_coercion` rule instead of crashing the pipeline
  3. every configured rule, each over the full coerced frame, so each rule's
     pass rate is independent of the others; rows a reviewer has accepted
     for a rule (its `exceptions`) are taken out of that rule's breaches
  4. the quarantine-rate circuit breaker: if more than max_quarantine_rate of
     the partition would be held back, the problem is upstream, not in a few
     rows, and the whole partition is blocked
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

import numpy as np
import pandas as pd
from pandas.api import types as ptypes

from lhgov.rules import checks, timeseries
from lhgov.rules.checks import CheckOutcome, EvalContext
from lhgov.rules.spec import EXCEPTION_FIELDS, ROW_KINDS, DatasetSpec, Rule

CHECKS = {
    "not_null": checks.check_not_null,
    "range": checks.check_range,
    "allowed_values": checks.check_allowed_values,
    "pattern": checks.check_pattern,
    "unique": checks.check_unique,
    "expression": checks.check_expression,
    "cross_source": checks.check_cross_source,
    "schema": checks.check_schema,
    "freshness": checks.check_freshness,
    "row_count": checks.check_row_count,
    "sequence_gap": checks.check_sequence_gap,
    "ts_gaps": timeseries.check_ts_gaps,
    "ts_series_lag": timeseries.check_ts_series_lag,
    "ts_stale": timeseries.check_ts_stale,
    "ts_mad_outlier": timeseries.check_ts_mad_outlier,
    "ts_spike": timeseries.check_ts_spike,
    "ts_split_adjustment": timeseries.check_ts_split_adjustment,
    "ts_unexplained_jump": timeseries.check_ts_unexplained_jump,
}

COERCION_RULE_ID = "type_coercion"


@dataclass
class RuleResult:
    rule_id: str
    kind: str
    severity: str
    rows_checked: int
    rows_failed: int
    outcome: str  # pass | warned | quarantined | blocked | not_run
    detail: str = ""
    findings: list = field(default_factory=list)

    @property
    def pass_rate(self) -> float:
        if self.rows_checked <= 0:
            return 1.0
        return max(0.0, 1.0 - self.rows_failed / self.rows_checked)


@dataclass
class Evaluation:
    dataset_id: str
    rows_in: int
    accepted: pd.DataFrame
    quarantined: pd.DataFrame       # raw values + __row_key + __rule_ids
    rows_dropped: int
    results: list[RuleResult]
    block_reasons: list[str]
    series_in: int | None

    @property
    def blocked(self) -> bool:
        return bool(self.block_reasons)

    @property
    def status(self) -> str:
        if self.blocked:
            return "blocked"
        return "published_with_quarantine" if len(self.quarantined) else "published"

    def result(self, rule_id: str) -> RuleResult:
        return next(r for r in self.results if r.rule_id == rule_id)


def coerce_to_contract(df: pd.DataFrame, spec: DatasetSpec) -> tuple[pd.DataFrame, pd.Series, dict[str, int]]:
    """Cast every contract column to its type family. Returns the cast frame,
    a mask of rows where a non-null value could not be cast, and counts."""
    out = df.copy()
    bad = pd.Series(False, index=df.index)
    counts: dict[str, int] = {}
    for col, family in spec.contract.items():
        if col not in out.columns:
            continue
        raw = out[col]
        if family in ("float", "int"):
            if ptypes.is_bool_dtype(raw):
                cast = raw.astype("float64")
            elif ptypes.is_numeric_dtype(raw):
                cast = raw.astype("float64")
            else:
                cast = pd.to_numeric(raw.astype("string").str.strip(), errors="coerce").astype("float64")
            failed = cast.isna() & raw.notna()
            if family == "int":
                non_integral = cast.notna() & (cast != np.round(cast))
                failed |= non_integral
                cast = cast.where(~non_integral).round().astype("Int64")
        elif family in ("datetime", "datetime_utc"):
            if family == "datetime_utc":
                cast = pd.to_datetime(raw, errors="coerce", utc=True)
            elif ptypes.is_datetime64_any_dtype(raw) and getattr(raw.dt, "tz", None) is not None:
                cast = raw.dt.tz_convert("UTC").dt.tz_localize(None)
            else:
                cast = pd.to_datetime(raw, errors="coerce")
                if getattr(cast.dt, "tz", None) is not None:
                    cast = cast.dt.tz_convert("UTC").dt.tz_localize(None)
            failed = cast.isna() & raw.notna()
        elif family == "bool":
            if ptypes.is_bool_dtype(raw):
                cast = raw.astype("boolean")
            else:
                lowered = raw.astype("string").str.strip().str.lower()
                cast = lowered.map({"true": True, "false": False, "1": True, "0": False}).astype("boolean")
            failed = cast.isna() & raw.notna()
        else:  # string
            cast = raw.astype("string")
            failed = pd.Series(False, index=df.index)
        out[col] = cast
        if failed.any():
            counts[col] = int(failed.sum())
            bad |= failed
    return out, bad, counts


def _key_text(values: pd.Series) -> pd.Series:
    """Vectorised text form of one key column; nulls become '∅'."""
    if ptypes.is_datetime64_any_dtype(values):
        tz = getattr(values.dt, "tz", None)
        naive_midnight = tz is None and bool((values.dropna() == values.dropna().dt.normalize()).all())
        text = values.dt.strftime("%Y-%m-%d") if naive_midnight else values.map(
            lambda v: v.isoformat() if pd.notna(v) else None)
    else:
        text = values.astype("string")
    return text.astype("string").fillna("∅")


def row_keys(df: pd.DataFrame, pk: tuple[str, ...]) -> pd.Series:
    """Readable, unique key per row: primary-key values joined by '|', with an
    occurrence suffix when the same key appears more than once."""
    present = [c for c in pk if c in df.columns]
    if present:
        base = _key_text(df[present[0]])
        for col in present[1:]:
            base = base + "|" + _key_text(df[col])
    else:
        base = pd.Series([f"row{i}" for i in range(len(df))], index=df.index, dtype="string")
    occurrence = base.groupby(base).cumcount() + 1
    return base.where(occurrence == 1, base + "#" + occurrence.astype("string"))


def _decide(rule: Rule, outcome: CheckOutcome) -> tuple[str, bool, bool]:
    """Returns (outcome label, quarantine the mask?, block?)."""
    if outcome.rows_checked == 0 and outcome.detail.startswith("not run"):
        return "not_run", False, False
    if outcome.failed == 0:
        return "pass", False, False
    if rule.severity == "warn":
        return "warned", False, False
    if rule.severity == "quarantine":
        return "quarantined", True, False
    rate = outcome.failed / max(outcome.rows_checked, 1)
    if rate > rule.max_failure_rate:
        return "blocked", False, True
    if outcome.mask is not None:
        return "quarantined", True, False
    return "warned", False, False


_KEYWORDS = {"and", "or", "not", "in", "is", "True", "False", "None"}
_TS_KINDS = {"ts_gaps", "ts_series_lag", "ts_stale", "ts_mad_outlier", "ts_spike", "ts_split_adjustment",
             "ts_unexplained_jump"}


def required_columns(rule: Rule, spec: DatasetSpec) -> list[str]:
    """Columns of the partition a rule cannot run without."""
    p = rule.params
    cols: list[str] = []
    for key in ("column", "value_column", "close_column"):
        if isinstance(p.get(key), str):
            cols.append(p[key])
    for key in ("columns", "adjusted_columns", "keys"):
        if isinstance(p.get(key), list):
            cols += p[key]
    for key in ("expr", "where"):
        if isinstance(p.get(key), str):
            tokens = re.findall(r"(?<![@\w'\"])[A-Za-z_]\w*", p[key])
            cols += [t for t in tokens if t not in _KEYWORDS and t in spec.contract]
    if rule.kind in _TS_KINDS:
        cols += list(spec.series_key) + [spec.date_column]
    if rule.kind == "cross_source":
        cols = [c for c in cols if c in spec.contract]
    return list(dict.fromkeys(c for c in cols if c))


def _run_rule(df: pd.DataFrame, rule: Rule, spec: DatasetSpec, ctx: EvalContext) -> CheckOutcome:
    """Run one check, restricted to the rows matching the rule's optional
    `where` expression (rows outside it are not judged by this rule). A rule
    whose columns are absent is reported as not run; the schema rule already
    owns that failure."""
    missing = [c for c in required_columns(rule, spec) if c not in df.columns]
    if missing:
        return CheckOutcome(0, 0, None if rule.kind not in ROW_KINDS else pd.Series(False, index=df.index),
                            detail=f"not run: columns absent {missing}")
    where = rule.params.get("where")
    if not where:
        return CHECKS[rule.kind](df, rule, spec, ctx)
    scope = df.eval(where, engine="python", local_dict={"as_of": ctx.as_of, "now": ctx.now})
    scope = scope.fillna(False).astype(bool)
    outcome = CHECKS[rule.kind](df.loc[scope], rule, spec, ctx)
    for name in ("mask", "drop_mask"):
        value = getattr(outcome, name)
        if value is not None:
            setattr(outcome, name, value.reindex(df.index, fill_value=False).astype(bool))
    return outcome


def excepted_rows(df: pd.DataFrame, rule: Rule) -> pd.Series:
    """Rows matching one of the rule's reviewed exceptions: every column the
    exception names has the given value (dates compared by calendar day)."""
    hit = pd.Series(False, index=df.index)
    for exc in rule.params.get("exceptions") or ():
        match = pd.Series(True, index=df.index)
        for col, value in exc.items():
            if col in EXCEPTION_FIELDS:
                continue
            if col not in df.columns:
                match = pd.Series(False, index=df.index)
                break
            values = df[col]
            if ptypes.is_datetime64_any_dtype(values):
                if getattr(values.dt, "tz", None) is not None:
                    values = values.dt.tz_convert(None)
                match &= values.dt.normalize() == pd.Timestamp(value).normalize()
            else:
                match &= values.astype("string") == str(value)
        hit |= match.fillna(False).astype(bool)
    return hit


def _apply_exceptions(df: pd.DataFrame, rule: Rule, outcome: CheckOutcome) -> CheckOutcome:
    if not rule.params.get("exceptions") or outcome.mask is None or not outcome.failed:
        return outcome
    excepted = outcome.mask.astype(bool) & excepted_rows(df, rule)
    n = int(excepted.sum())
    if n:
        outcome.mask = outcome.mask.astype(bool) & ~excepted
        outcome.failed = max(0, outcome.failed - n)
        outcome.detail = (f"{outcome.detail}; " if outcome.detail else "") + f"{n} excepted after review"
    return outcome


def evaluate(df_raw: pd.DataFrame, spec: DatasetSpec, ctx: EvalContext) -> Evaluation:
    raw = df_raw.reset_index(drop=True)
    rows_in = len(raw)
    results: list[RuleResult] = []
    reasons: dict[int, set[str]] = {}
    drop = pd.Series(False, index=raw.index)
    block: list[str] = []

    def hold(mask: pd.Series, rule_id: str) -> None:
        for i in np.flatnonzero(mask.to_numpy(dtype=bool)):
            reasons.setdefault(int(raw.index[i]), set()).add(rule_id)

    schema_rules = [r for r in spec.rules if r.kind == "schema"]
    for rule in schema_rules:
        outcome = checks.check_schema(raw, rule, spec, ctx)
        label, _, blocks = _decide(rule, outcome)
        if blocks:
            block.append(f"{rule.rule_id}: {outcome.detail}")
        results.append(RuleResult(rule.rule_id, rule.kind, rule.severity, outcome.rows_checked,
                                  outcome.failed, label, outcome.detail, outcome.findings))

    df, coercion_bad, coercion_counts = coerce_to_contract(raw, spec)
    results.append(RuleResult(
        COERCION_RULE_ID, COERCION_RULE_ID, "quarantine", rows_in, int(coercion_bad.sum()),
        "quarantined" if coercion_bad.any() else "pass",
        f"values that could not be cast, by column: {coercion_counts}" if coercion_counts else "",
    ))
    hold(coercion_bad, COERCION_RULE_ID)

    for rule in spec.rules:
        if rule.kind == "schema":
            continue
        outcome = _apply_exceptions(df, rule, _run_rule(df, rule, spec, ctx))
        if outcome.drop_mask is not None:
            drop |= outcome.drop_mask.reindex(raw.index, fill_value=False).astype(bool)
        label, quarantines, blocks = _decide(rule, outcome)
        if quarantines and outcome.mask is not None:
            hold(outcome.mask.reindex(raw.index, fill_value=False).astype(bool), rule.rule_id)
        if blocks:
            block.append(f"{rule.rule_id}: {outcome.failed}/{outcome.rows_checked} breaches"
                         + (f" ({outcome.detail})" if outcome.detail else ""))
        results.append(RuleResult(rule.rule_id, rule.kind, rule.severity, outcome.rows_checked,
                                  outcome.failed, label, outcome.detail, outcome.findings))

    held = pd.Series(raw.index.isin(list(reasons)), index=raw.index) & ~drop
    if rows_in and held.sum() / rows_in > spec.max_quarantine_rate:
        block.append(f"quarantine rate {held.sum() / rows_in:.1%} exceeds {spec.max_quarantine_rate:.1%}: "
                     "systemic break upstream, partition blocked")

    keys = row_keys(df, spec.primary_key)
    quarantined = raw.loc[held].copy()
    quarantined["__row_key"] = keys.loc[held]
    quarantined["__rule_ids"] = [sorted(reasons[i]) for i in quarantined.index]
    accepted = df.loc[~held & ~drop].reset_index(drop=True)
    series_in = int(df[list(spec.series_key)].drop_duplicates().shape[0]) if spec.series_key and all(
        c in df.columns for c in spec.series_key) else None
    return Evaluation(spec.dataset_id, rows_in, accepted, quarantined.reset_index(drop=True),
                      int(drop.sum()), results, block, series_in)
