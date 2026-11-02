"""Time-series integrity checks, judged per series (one ticker, one
instrument) along its date axis.

The trading calendar defaults to the days on which at least half of the
series in the partition have a row, the same empirical rule
marketdata-lakehouse uses for dim_date.is_trading_day. An exchange calendar
can be passed in through EvalContext.calendar instead; without one, a day on
which every series is missing (a feed-wide outage) is invisible to ts_gaps.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd

from lhgov.rules.checks import CheckOutcome, EvalContext, _as_dates, _as_timestamps, _false
from lhgov.rules.spec import DatasetSpec, Rule

COMMON_SPLIT_RATIOS = (1.5, 2, 3, 4, 5, 7, 8, 10, 15, 20, 25, 30, 40, 50)


def _keys(spec: DatasetSpec) -> list[str]:
    return list(spec.series_key)


def _label(key) -> str:
    if isinstance(key, tuple):
        return "|".join(map(str, key))
    return str(key)


def _ordered_index(df: pd.DataFrame, spec: DatasetSpec) -> pd.Index:
    frame = df[_keys(spec)].copy()
    frame["__t"] = _as_timestamps(df[spec.date_column])
    return frame.sort_values(_keys(spec) + ["__t"], kind="mergesort").index


def log_returns(df: pd.DataFrame, spec: DatasetSpec, column: str) -> pd.Series:
    """Log return of `column` per series, aligned to df.index (NaN at the
    first observation of each series and wherever the value is not positive)."""
    order = _ordered_index(df, spec)
    values = pd.to_numeric(df.loc[order, column], errors="coerce")
    logv = np.log(values.where(values > 0))
    groups = [df.loc[order, k] for k in _keys(spec)]
    returns = logv.groupby(groups, dropna=False).diff()
    return returns.reindex(df.index)


def trading_calendar(df: pd.DataFrame, spec: DatasetSpec, ctx: EvalContext,
                     min_coverage: float = 0.5) -> pd.DatetimeIndex:
    if ctx.calendar is not None:
        return pd.DatetimeIndex(ctx.calendar).normalize().sort_values()
    frame = df[_keys(spec)].copy()
    frame["__d"] = _as_dates(df[spec.date_column])
    frame = frame.dropna().drop_duplicates()
    if frame.empty:
        return pd.DatetimeIndex([])
    n_series = frame[_keys(spec)].drop_duplicates().shape[0]
    per_day = frame.groupby("__d").size()
    days = per_day.index[per_day >= max(1.0, min_coverage * n_series)]
    return pd.DatetimeIndex(days).sort_values()


def _series_dates(df: pd.DataFrame, spec: DatasetSpec) -> pd.DataFrame:
    frame = df[_keys(spec)].copy()
    frame["__d"] = _as_dates(df[spec.date_column])
    return frame.dropna().drop_duplicates()


def check_ts_gaps(df, rule, spec, ctx) -> CheckOutcome:
    """Trading days missing inside each series' own first-to-last range."""
    cal = trading_calendar(df, spec, ctx, rule.params.get("min_coverage", 0.5))
    allowance = int(rule.params.get("max_missing_per_series", 0))
    cal_values = cal.values.astype("datetime64[ns]")
    expected_total = failed = 0
    findings = []
    for key, part in _series_dates(df, spec).groupby(_keys(spec)):
        present = np.sort(part["__d"].values.astype("datetime64[ns]"))
        expected = cal_values[(cal_values >= present[0]) & (cal_values <= present[-1])]
        missing = np.setdiff1d(expected, present)
        expected_total += len(expected)
        failed += max(0, len(missing) - allowance)
        if len(missing) > allowance:
            findings.append({"series": _label(key), "missing": int(len(missing)),
                             "first_missing": [str(d)[:10] for d in missing[:5]]})
    findings.sort(key=lambda f: -f["missing"])
    detail = f"{failed} missing trading days across {len(findings)} series" if failed else ""
    return CheckOutcome(expected_total, failed, None, detail=detail, findings=findings[:25])


def check_ts_series_lag(df, rule, spec, ctx) -> CheckOutcome:
    """Series whose last observation trails the rest of the partition by more
    than max_lag_periods periods of the partition's own calendar (trading days
    for daily data, months for monthly series)."""
    cal = trading_calendar(df, spec, ctx, rule.params.get("min_coverage", 0.5))
    max_lag = int(rule.params["max_lag_periods"])
    if not len(cal):
        return CheckOutcome(0, 0, None, detail="no calendar")
    cal_values = cal.values.astype("datetime64[ns]")
    last = _series_dates(df, spec).groupby(_keys(spec))["__d"].max()
    lags = len(cal_values) - np.searchsorted(cal_values, last.values.astype("datetime64[ns]"), side="right")
    lagging = last[lags > max_lag]
    findings = [{"series": _label(k), "last": str(v)[:10], "lag_periods": int(l)}
                for (k, v), l in zip(lagging.items(), lags[lags > max_lag])]
    return CheckOutcome(len(last), len(lagging), None,
                        detail=f"{len(lagging)} series stopped more than {max_lag} periods before {str(cal.max())[:10]}"
                        if len(lagging) else "", findings=findings[:25])


def check_ts_stale(df, rule, spec, ctx) -> CheckOutcome:
    """Runs of identical consecutive values longer than max_run."""
    col = rule.params["value_column"]
    max_run = int(rule.params.get("max_run", 5))
    order = _ordered_index(df, spec)
    values = pd.to_numeric(df.loc[order, col], errors="coerce")
    keys = [df.loc[order, k] for k in _keys(spec)]
    previous = values.groupby(keys, dropna=False).shift(1)
    same = values.eq(previous) & values.notna()
    run_id = (~same).astype("int64").groupby(keys, dropna=False).cumsum()
    position = same.astype("int64").groupby(keys + [run_id], dropna=False).cumsum()
    stale = (position + 1) > max_run
    mask = stale.reindex(df.index, fill_value=False).astype(bool)
    flagged = df.loc[mask]
    findings = []
    if len(flagged):
        counts = flagged.groupby(_keys(spec)).size().sort_values(ascending=False).head(25)
        findings = [{"series": _label(k), "stale_rows": int(n)} for k, n in counts.items()]
    return CheckOutcome(int(values.notna().sum()), int(mask.sum()), mask,
                        detail=f"{int(mask.sum())} rows beyond a run of {max_run} identical {col} values" if mask.any() else "",
                        findings=findings)


def _rolling_median_mad(x: np.ndarray, window: int, min_periods: int) -> tuple[np.ndarray, np.ndarray]:
    """Trailing-window median and median absolute deviation (exact, vectorised)."""
    padded = np.concatenate([np.full(window - 1, np.nan), x])
    windows = np.lib.stride_tricks.sliding_window_view(padded, window)
    counts = np.sum(~np.isnan(windows), axis=1)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        med = np.nanmedian(windows, axis=1)
        mad = np.nanmedian(np.abs(windows - med[:, None]), axis=1)
    thin = counts < min_periods
    med[thin] = np.nan
    mad[thin] = np.nan
    return med, mad


def robust_zscores(df: pd.DataFrame, spec: DatasetSpec, column: str, window: int = 60,
                   min_periods: int = 20, mad_floor: float = 1e-4) -> pd.Series:
    """Robust z-score of each log return against the trailing window that
    ends the day before (so a bad print cannot hide inside its own window)."""
    returns = log_returns(df, spec, column)
    order = _ordered_index(df, spec)
    r = returns.loc[order]
    keys = [df.loc[order, k] for k in _keys(spec)]
    z = pd.Series(np.nan, index=order)
    for _, part in r.groupby(keys, dropna=False, sort=False):
        x = part.to_numpy(dtype=float)
        trailing = np.concatenate([[np.nan], x[:-1]])
        med, mad = _rolling_median_mad(trailing, window, min_periods)
        scale = np.maximum(1.4826 * mad, mad_floor)
        z.loc[part.index] = (x - med) / scale
    return z.reindex(df.index)


def check_ts_mad_outlier(df, rule, spec, ctx) -> CheckOutcome:
    p = rule.params
    z = robust_zscores(df, spec, p["value_column"], int(p.get("window", 60)),
                       int(p.get("min_periods", 20)), float(p.get("mad_floor", 1e-4)))
    threshold = float(p.get("threshold", 8.0))
    mask = (z.abs() > threshold).fillna(False).astype(bool)
    findings = []
    if mask.any():
        top = z[mask].abs().sort_values(ascending=False).head(25).index
        findings = [{"series": _label(tuple(df.loc[i, k] for k in _keys(spec))),
                     "date": str(df.loc[i, spec.date_column])[:10], "robust_z": round(float(z.loc[i]), 2)}
                    for i in top]
    return CheckOutcome(int(z.notna().sum()), int(mask.sum()), mask,
                        detail=f"{int(mask.sum())} returns beyond {threshold} robust z" if mask.any() else "",
                        findings=findings)


def check_ts_spike(df, rule, spec, ctx) -> CheckOutcome:
    """A print that jumps away and straight back: the move on day t is large,
    the move on t+1 is large and opposite, and together they nearly cancel.
    That shape is a bad print, not news; the row at t is held back."""
    p = rule.params
    threshold = np.log1p(float(p.get("threshold", 0.2)))
    reversal = float(p.get("reversal_tolerance", 0.25))
    returns = log_returns(df, spec, p["value_column"])
    order = _ordered_index(df, spec)
    r = returns.loc[order]
    keys = [df.loc[order, k] for k in _keys(spec)]
    nxt = r.groupby(keys, dropna=False).shift(-1)
    spike = (r.abs() > threshold) & (nxt.abs() > threshold) & (np.sign(r) != np.sign(nxt)) \
        & ((r + nxt).abs() <= reversal * r.abs())
    mask = spike.reindex(df.index, fill_value=False).fillna(False).astype(bool)
    findings = [{"series": _label(tuple(df.loc[i, k] for k in _keys(spec))),
                 "date": str(df.loc[i, spec.date_column])[:10],
                 "return": round(float(returns.loc[i]), 4)} for i in df.index[mask][:25]]
    judged = int((r.notna() & nxt.notna()).sum())
    return CheckOutcome(judged, int(mask.sum()), mask,
                        detail=f"{int(mask.sum())} one-day spikes that reverse" if mask.any() else "", findings=findings)


def _split_events(df: pd.DataFrame, spec: DatasetSpec, rule: Rule, ctx: EvalContext) -> pd.DataFrame:
    p = rule.params
    source = df
    ref_id = p.get("split_reference")
    if ref_id:
        source = ctx.references.get(ref_id)
        if source is None:
            return pd.DataFrame(columns=_keys(spec) + ["__d", "ratio"])
    col = p["split_column"]
    if col not in source.columns:
        return pd.DataFrame(columns=_keys(spec) + ["__d", "ratio"])
    no_split = set(float(v) for v in p.get("no_split_values", [0, 1]))
    ratio = pd.to_numeric(source[col], errors="coerce")
    events = source.loc[ratio.notna() & (ratio > 0) & ~ratio.isin(no_split), _keys(spec)].copy()
    events["__d"] = _as_dates(source.loc[events.index, spec.date_column])
    events["ratio"] = ratio.loc[events.index].astype(float)
    return events.drop_duplicates(subset=_keys(spec) + ["__d"])


def _daily_noise(frame: pd.DataFrame, keys: list[str], min_obs: int = 20) -> pd.DataFrame:
    """Robust standard deviation of each series' log returns (1.4826 x MAD),
    NaN for a series with fewer than `min_obs` returns."""
    def mad_sd(r: pd.Series) -> float:
        r = r.dropna()
        return float(1.4826 * (r - r.median()).abs().median()) if len(r) >= min_obs else float("nan")
    return frame.groupby(keys, dropna=False)["__r"].apply(mad_sd).rename("__sd").reset_index()


def check_ts_split_adjustment(df, rule, spec, ctx) -> CheckOutcome:
    """On a known split date, a split-adjusted column must not move by the
    split ratio. If it does, the adjustment was never applied and every value
    before the split is overstated by the ratio, so the series' pre-split
    history is held back until the vendor re-adjusts it.

    One day's return can only tell the two cases apart when the ratio is large
    against the series' ordinary daily moves. An event whose log ratio is
    below `min_separation_sd` robust standard deviations of the series' daily
    log returns (default 6, where the nearer-hypothesis call would be wrong
    about 0.1% of the time if daily moves were normal) is reported as not
    judged instead of held back. Vendors
    also encode spin-offs and small stock dividends as splits with ratios near
    1, where a normal day would otherwise read as a missed adjustment."""
    p = rule.params
    events = _split_events(df, spec, rule, ctx)
    if events.empty:
        return CheckOutcome(0, 0, _false(df), detail="no split events in partition")
    scope = p.get("scope", "history")
    min_sd = float(p.get("min_separation_sd", 6.0))
    keys = _keys(spec)
    frame = df[keys].copy()
    frame["__d"] = _as_dates(df[spec.date_column])
    mask = _false(df)
    findings, unjudged = [], 0
    for col in p["adjusted_columns"]:
        if col not in df.columns:
            continue
        frame["__r"] = log_returns(df, spec, col)
        hits = frame.reset_index().merge(events, on=keys + ["__d"], how="inner")
        hits = hits.merge(_daily_noise(frame, keys), on=keys, how="left")
        separation = np.log(hits["ratio"]).abs()
        judged = hits["__sd"].isna() | (separation >= min_sd * hits["__sd"])
        for _, hit in hits[~judged].iterrows():
            unjudged += 1
            findings.append({"series": _label(tuple(hit[k] for k in keys)), "column": col,
                             "split_date": str(hit["__d"])[:10], "ratio": float(hit["ratio"]), "judged": False,
                             "reason": f"log ratio {abs(np.log(hit['ratio'])):.4f} is under {min_sd:g} x the series' "
                                       f"daily sd {hit['__sd']:.4f}"})
        hits = hits[judged]
        # Two hypotheses on the split day: adjusted (return near 0) or not
        # adjusted (return near -log(ratio)). Classify by whichever is nearer.
        expected = -np.log(hits["ratio"])
        carried = (hits["__r"] - expected).abs() < hits["__r"].abs()
        for _, hit in hits[carried].iterrows():
            same_series = np.logical_and.reduce([frame[k] == hit[k] for k in keys])
            if scope == "history":
                affected = same_series & (frame["__d"] < hit["__d"])
            else:
                affected = same_series & (frame["__d"] == hit["__d"])
            mask |= pd.Series(affected, index=df.index)
            findings.append({"series": _label(tuple(hit[k] for k in keys)), "column": col,
                             "split_date": str(hit["__d"])[:10], "ratio": float(hit["ratio"]),
                             "observed_return": round(float(hit["__r"]), 4)})
    missed = len(findings) - unjudged
    in_split_series = frame.reset_index().merge(events[keys].drop_duplicates(), on=keys)
    detail = (f"{missed} split events not reflected in adjusted values" if missed
              else f"{len(events) - unjudged} split events, all adjusted")
    if unjudged:
        detail += f"; {unjudged} too close to 1:1 to judge against the series' daily moves"
    return CheckOutcome(len(in_split_series), int(mask.sum()), mask, detail=detail, findings=findings)


def check_ts_unexplained_jump(df, rule, spec, ctx) -> CheckOutcome:
    """Large moves with no corporate action behind them. Real news produces
    these too, so the default severity is warn; the finding says whether the
    size matches a common split ratio (a split the feed never reported)."""
    p = rule.params
    threshold = np.log1p(float(p.get("threshold", 0.25)))
    tol = float(p.get("ratio_tolerance", 0.1))
    returns = log_returns(df, spec, p["value_column"])
    frame = df[_keys(spec)].copy()
    frame["__d"] = _as_dates(df[spec.date_column])
    known = pd.Series(False, index=df.index)
    if p.get("split_column"):
        events = _split_events(df, spec, rule, ctx)
        if not events.empty:
            tagged = frame.reset_index().merge(events, on=_keys(spec) + ["__d"], how="inner")
            known = pd.Series(df.index.isin(tagged["index"]), index=df.index)
    mask = ((returns.abs() > threshold) & ~known).fillna(False).astype(bool)
    findings = []
    for i in returns[mask].abs().sort_values(ascending=False).index[:25]:
        r = float(returns.loc[i])
        split_like = any(abs(abs(r) - np.log(k)) <= tol * np.log(k) for k in COMMON_SPLIT_RATIOS)
        findings.append({"series": _label(tuple(df.loc[i, k] for k in _keys(spec))),
                         "date": str(frame.loc[i, "__d"])[:10], "return": round(r, 4),
                         "class": "possible_unrecorded_split" if split_like else "unexplained"})
    return CheckOutcome(int(returns.notna().sum()), int(mask.sum()), mask,
                        detail=f"{int(mask.sum())} moves beyond {np.expm1(threshold):.0%} with no corporate action"
                        if mask.any() else "", findings=findings)
