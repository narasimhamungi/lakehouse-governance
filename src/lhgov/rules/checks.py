"""Row-level and partition-level checks.

Every check takes (df, rule, spec, ctx) and returns a CheckOutcome. Row
checks return a boolean mask aligned to df (True = the row breaches the
rule). Partition checks return counts and findings only, because there is no
single row to hold back when, say, a column is missing or a feed is late.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field

import numpy as np
import pandas as pd
from pandas.api import types as ptypes

from lhgov.rules.spec import Rule


@dataclass
class EvalContext:
    """What a check may know beyond the partition itself."""

    as_of: pd.Timestamp                       # business date the partition represents
    now: pd.Timestamp                         # wall clock (UTC) for intraday feeds
    references: dict[str, pd.DataFrame] = field(default_factory=dict)
    calendar: pd.DatetimeIndex | None = None  # trading days; derived from data when None
    previous_rows: int | None = None
    previous_series: int | None = None


@dataclass
class CheckOutcome:
    rows_checked: int
    failed: int
    mask: pd.Series | None = None       # row rules: True where the row breaches
    drop_mask: pd.Series | None = None  # rows to drop without quarantine (exact duplicates)
    detail: str = ""
    findings: list[dict] = field(default_factory=list)


def _false(df: pd.DataFrame) -> pd.Series:
    return pd.Series(False, index=df.index)


def _columns(rule: Rule) -> list[str]:
    cols = rule.params.get("columns")
    if cols is None:
        cols = [rule.params["column"]]
    return [cols] if isinstance(cols, str) else list(cols)


def check_not_null(df, rule, spec, ctx) -> CheckOutcome:
    cols = _columns(rule)
    missing = [c for c in cols if c not in df.columns]
    if missing:
        mask = pd.Series(True, index=df.index)
        return CheckOutcome(len(df), int(mask.sum()), mask, detail=f"columns absent: {missing}")
    mask = df[cols].isna().any(axis=1)
    per_col = {c: int(df[c].isna().sum()) for c in cols if df[c].isna().any()}
    return CheckOutcome(len(df), int(mask.sum()), mask, detail=f"nulls by column: {per_col}" if per_col else "")


def check_range(df, rule, spec, ctx) -> CheckOutcome:
    p = rule.params
    lo, hi = p.get("min"), p.get("max")
    lo_inc, hi_inc = p.get("min_inclusive", True), p.get("max_inclusive", True)
    mask = _false(df)
    checked = 0
    per_col: dict[str, int] = {}
    for col in (c for c in _columns(rule) if c in df.columns):
        values = df[col]
        if not ptypes.is_numeric_dtype(values):
            values = pd.to_numeric(values, errors="coerce")
        bad = _false(df)
        if lo is not None:
            bad |= (values < lo) if lo_inc else (values <= lo)
        if hi is not None:
            bad |= (values > hi) if hi_inc else (values >= hi)
        bad &= values.notna()
        checked = max(checked, int(values.notna().sum()))
        if bad.any():
            per_col[col] = int(bad.sum())
        mask |= bad
    return CheckOutcome(checked, int(mask.sum()), mask, detail=f"out of range by column: {per_col}" if per_col else "")


def check_allowed_values(df, rule, spec, ctx) -> CheckOutcome:
    col = rule.params["column"]
    if col not in df.columns:
        return CheckOutcome(0, 0, _false(df), detail=f"column {col} absent")
    allowed = set(rule.params["values"])
    present = df[col].notna()
    mask = present & ~df[col].isin(allowed)
    unexpected = sorted(map(str, df.loc[mask, col].unique()))[:10]
    return CheckOutcome(int(present.sum()), int(mask.sum()), mask,
                        detail=f"unexpected values: {unexpected}" if unexpected else "")


def check_pattern(df, rule, spec, ctx) -> CheckOutcome:
    col = rule.params["column"]
    if col not in df.columns:
        return CheckOutcome(0, 0, _false(df), detail=f"column {col} absent")
    present = df[col].notna()
    matches = df[col].astype("string").str.fullmatch(rule.params["regex"]).fillna(False).astype(bool)
    mask = present & ~matches
    sample = sorted(map(str, df.loc[mask, col].unique()))[:10]
    return CheckOutcome(int(present.sum()), int(mask.sum()), mask, detail=f"non-matching values: {sample}" if sample else "")


def _hashable(df: pd.DataFrame) -> pd.DataFrame:
    """Lists and dicts (e.g. a JSON 'extra' column) cannot be hashed by
    DataFrame.duplicated; compare them by their canonical JSON text."""
    out = df
    for col in df.columns:
        values = df[col]
        if ptypes.is_object_dtype(values) and values.map(lambda v: isinstance(v, (list, dict, set, tuple))).any():
            if out is df:
                out = df.copy()
            out[col] = values.map(lambda v: json.dumps(v, sort_keys=True, default=str)
                                  if isinstance(v, (list, dict, set, tuple)) else v)
    return out


def check_unique(df, rule, spec, ctx) -> CheckOutcome:
    """Exact re-deliveries are collapsed (they carry no information). Rows that
    share a key but disagree on values are held back: nobody can tell which
    version is right, so publishing either would be a guess."""
    cols = _columns(rule)
    if any(c not in df.columns for c in cols):
        return CheckOutcome(0, 0, _false(df), detail="key columns absent")
    exact_extra = _hashable(df).duplicated(keep="first")
    remaining = df.loc[~exact_extra]
    if rule.params.get("on_conflict", "quarantine_all") == "keep_last":
        bad_index = remaining.index[remaining.duplicated(subset=cols, keep="last")]
    else:
        bad_index = remaining.index[remaining.duplicated(subset=cols, keep=False)]
    mask = pd.Series(df.index.isin(bad_index), index=df.index)
    conflicting_keys = int(remaining.loc[bad_index, cols].drop_duplicates().shape[0]) if len(bad_index) else 0
    detail = f"{int(exact_extra.sum())} exact duplicates collapsed; {conflicting_keys} keys with conflicting versions"
    findings = []
    if len(bad_index):
        sample = remaining.loc[bad_index, cols].drop_duplicates().head(10)
        findings = [{"key": {c: str(v) for c, v in zip(cols, row)}} for row in sample.itertuples(index=False)]
    return CheckOutcome(len(df), int(mask.sum()), mask, drop_mask=exact_extra, detail=detail, findings=findings)


def _referenced_columns(df: pd.DataFrame, expr: str) -> list[str]:
    return [c for c in df.columns if re.search(rf"(?<![\w@]){re.escape(str(c))}(?!\w)", expr)]


def check_expression(df, rule, spec, ctx) -> CheckOutcome:
    """A boolean pandas expression every row must satisfy. Rows where a
    referenced column is null are not judged here; null rules own nulls."""
    expr = rule.params["expr"]
    refs = _referenced_columns(df, expr)
    if not refs:
        return CheckOutcome(0, 0, _false(df), detail="expression references no present column")
    judged = df[refs].notna().all(axis=1)
    if not judged.any():
        return CheckOutcome(0, 0, _false(df), detail="no rows with all referenced columns present")
    result = df.loc[judged].eval(expr, engine="python", local_dict={"as_of": ctx.as_of, "now": ctx.now})
    ok = pd.Series(True, index=df.index)
    ok.loc[judged] = result.astype(bool)
    mask = ~ok
    return CheckOutcome(int(judged.sum()), int(mask.sum()), mask)


def check_cross_source(df, rule, spec, ctx) -> CheckOutcome:
    """Compare one column against the same keys in a second source."""
    p = rule.params
    ref = ctx.references.get(p["reference"])
    if ref is None or ref.empty:
        return CheckOutcome(0, 0, _false(df), detail=f"reference {p['reference']} not available; not checked")
    keys, col, tol = list(p["keys"]), p["column"], float(p["tolerance"])
    if any(c not in df.columns or c not in ref.columns for c in keys + [col]):
        return CheckOutcome(0, 0, _false(df), detail="key or value column absent in one source")
    left = df[keys + [col]].copy()
    left["__row"] = df.index
    right = ref[keys + [col]].drop_duplicates(subset=keys, keep="last").rename(columns={col: "__ref"})
    merged = left.merge(right, on=keys, how="inner").dropna(subset=[col, "__ref"])
    merged = merged[merged["__ref"] != 0]
    diff = (merged[col] - merged["__ref"]).abs() / merged["__ref"].abs()
    bad = merged.loc[diff > tol]
    mask = pd.Series(df.index.isin(bad["__row"]), index=df.index)
    detail = (f"matched {len(merged)} of {len(df)} rows; {len(bad)} differ by more than {tol:.2%}; "
              f"max diff {diff.max():.4%}" if len(merged) else "no overlapping keys")
    worst = bad.assign(pct_diff=diff.loc[bad.index]).sort_values("pct_diff", ascending=False).head(20)
    findings = [
        {**{k: str(r[k]) for k in keys}, "value": float(r[col]), "reference": float(r["__ref"]),
         "pct_diff": round(float(r["pct_diff"]), 6)}
        for _, r in worst.iterrows()
    ]
    return CheckOutcome(len(merged), int(mask.sum()), mask, detail=detail, findings=findings)


def _compatible(values: pd.Series, family: str) -> bool:
    if family == "string":
        return True
    textual = ptypes.is_string_dtype(values) or ptypes.is_object_dtype(values)
    if family in ("float", "int"):
        return (ptypes.is_numeric_dtype(values) and not ptypes.is_datetime64_any_dtype(values)) or textual
    if family in ("datetime", "datetime_utc"):
        return ptypes.is_datetime64_any_dtype(values) or textual
    if family == "bool":
        return ptypes.is_bool_dtype(values) or textual
    return False


def check_schema(df, rule, spec, ctx) -> CheckOutcome:
    """Missing or incompatible columns break the contract. New columns are
    additive and only reported, unless the rule forbids them."""
    required = [c for c in spec.contract if c not in spec.optional_columns]
    missing = [c for c in required if c not in df.columns]
    new = [c for c in df.columns if c not in spec.contract]
    incompatible = [
        {"column": c, "expected": fam, "found": str(df[c].dtype)}
        for c, fam in spec.contract.items()
        if c in df.columns and not _compatible(df[c], fam)
    ]
    failed = len(missing) + len(incompatible)
    if not rule.params.get("allow_new_columns", True):
        failed += len(new)
    parts = []
    if missing:
        parts.append(f"missing {missing}")
    if incompatible:
        parts.append(f"incompatible {[(i['column'], i['found']) for i in incompatible]}")
    if new:
        parts.append(f"new {new}")
    finding = {"missing": missing, "new": new, "incompatible": incompatible}
    return CheckOutcome(len(spec.contract), failed, None, detail="; ".join(parts),
                        findings=[finding] if parts else [])


def _as_timestamps(values: pd.Series) -> pd.Series:
    """Timestamps as tz-naive UTC (ordering intraday data needs the full time)."""
    if ptypes.is_datetime64_any_dtype(values) and getattr(values.dt, "tz", None) is not None:
        return values.dt.tz_convert("UTC").dt.tz_localize(None)
    out = pd.to_datetime(values, errors="coerce", utc=True)
    return out.dt.tz_localize(None)


def _as_dates(values: pd.Series) -> pd.Series:
    if ptypes.is_datetime64_any_dtype(values) and getattr(values.dt, "tz", None) is not None:
        values = values.dt.tz_convert("UTC").dt.tz_localize(None)
    return pd.to_datetime(values, errors="coerce").dt.normalize()


def check_freshness(df, rule, spec, ctx) -> CheckOutcome:
    """The newest observation must be within max_lag_days business days of as_of."""
    col, max_lag = rule.params["column"], int(rule.params["max_lag_days"])
    if col not in df.columns or df[col].dropna().empty:
        return CheckOutcome(1, 1, None, detail=f"no {col} values to judge freshness")
    dates = _as_dates(df[col])
    dates = dates[dates <= ctx.as_of.normalize()]  # future-dated rows are errors, not freshness
    if dates.dropna().empty:
        return CheckOutcome(1, 1, None, detail=f"no {col} values on or before {ctx.as_of.date()}")
    latest = dates.max()
    lag = int(np.busday_count(latest.date(), ctx.as_of.date()))
    failed = int(lag > max_lag)
    return CheckOutcome(1, failed, None, detail=f"latest {col} {latest.date()} is {lag} business days before {ctx.as_of.date()}",
                        findings=[{"latest": str(latest.date()), "lag_business_days": lag}])


def check_row_count(df, rule, spec, ctx) -> CheckOutcome:
    """Volume anomalies: a partition that shrinks sharply usually means rows or
    whole series went missing upstream, which no per-row rule can see."""
    p = rule.params
    findings, checks = [], 0
    min_rows = p.get("min_rows")
    if min_rows is not None:
        checks += 1
        if len(df) < int(min_rows):
            findings.append({"check": "min_rows", "rows": len(df), "min_rows": int(min_rows)})
    max_drop = p.get("max_drop_vs_previous")
    if max_drop is not None and ctx.previous_rows:
        checks += 1
        drop = 1 - len(df) / ctx.previous_rows
        if drop > float(max_drop):
            findings.append({"check": "row_drop", "rows": len(df), "previous": ctx.previous_rows, "drop": round(drop, 4)})
    max_series_drop = p.get("max_series_drop_vs_previous")
    if max_series_drop is not None and ctx.previous_series and spec.series_key:
        checks += 1
        n_series = int(df[list(spec.series_key)].drop_duplicates().shape[0])
        drop = 1 - n_series / ctx.previous_series
        if drop > float(max_series_drop):
            findings.append({"check": "series_drop", "series": n_series, "previous": ctx.previous_series,
                             "drop": round(drop, 4)})
    detail = "; ".join(f"{f['check']}: {f}" for f in findings)
    return CheckOutcome(max(checks, 1), len(findings), None, detail=detail, findings=findings)


def check_sequence_gap(df, rule, spec, ctx) -> CheckOutcome:
    """Message sequence numbers per publisher must be contiguous; a hole means
    messages were dropped between the venue and us."""
    col = rule.params["column"]
    group = list(rule.params.get("group_by") or [])
    if col not in df.columns:
        return CheckOutcome(0, 0, None, detail=f"column {col} absent")
    seq = pd.to_numeric(df[col], errors="coerce")
    frame = df[group].copy() if group else pd.DataFrame(index=df.index)
    frame["__seq"] = seq
    frame = frame.dropna(subset=["__seq"])
    expected = missing = 0
    findings = []
    groups = frame.groupby(group, dropna=False) if group else [((), frame)]
    for key, part in groups:
        values = np.unique(part["__seq"].astype("int64"))
        if not len(values):
            continue
        span = int(values[-1] - values[0] + 1)
        holes = span - len(values)
        expected += span
        missing += holes
        if holes:
            full = np.arange(values[0], values[-1] + 1)
            gaps = np.setdiff1d(full, values)[:10]
            findings.append({"group": str(key), "missing": holes, "first_missing": [int(x) for x in gaps]})
    return CheckOutcome(expected, missing, None, detail=f"{missing} sequence numbers missing of {expected}" if missing else "",
                        findings=findings)
