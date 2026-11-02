import numpy as np
import pandas as pd
import pytest

from lhgov.rules import timeseries as ts
from lhgov.rules.spec import Rule

from conftest import make_ctx, make_spec

SPEC = make_spec([])


def series(values, ticker="A", start="2026-01-02", split=None):
    dates = pd.bdate_range(start, periods=len(values))
    df = pd.DataFrame({"ticker": ticker, "date": dates, "close": values, "adj_close": values,
                       "split": 0.0})
    if split:
        df.loc[split[0], "split"] = split[1]
    return df


def rule(kind, severity="warn", **params):
    return Rule("r", kind, severity, params)


def walk(n, seed=0, vol=0.01, start=100.0):
    rng = np.random.default_rng(seed)
    return list(start * np.exp(np.cumsum(rng.normal(0, vol, n))))


def test_calendar_is_days_most_series_report():
    a, b, c = series(walk(10), "A"), series(walk(10, 1), "B"), series(walk(10, 2), "C")
    c = c.drop(index=4)  # one series missing a day does not remove it from the calendar
    cal = ts.trading_calendar(pd.concat([a, b, c]), SPEC, make_ctx())
    assert len(cal) == 10


def test_gaps_counts_missing_days_inside_series_range():
    a, b = series(walk(20), "A"), series(walk(20, 1), "B").drop(index=[5, 6])
    out = ts.check_ts_gaps(pd.concat([a, b], ignore_index=True), rule("ts_gaps"), SPEC, make_ctx())
    assert out.failed == 2 and out.findings[0]["series"] == "B"


def test_series_lag_flags_series_that_stopped():
    a, b = series(walk(30), "A"), series(walk(30, 1), "B").iloc[:20]
    out = ts.check_ts_series_lag(pd.concat([a, b], ignore_index=True), rule("ts_series_lag", max_lag_periods=3),
                                 SPEC, make_ctx())
    assert out.failed == 1 and out.findings[0]["lag_periods"] == 10


def test_stale_flags_rows_beyond_max_run():
    values = walk(10) + [50.0] * 8 + walk(5, 3)
    out = ts.check_ts_stale(series(values), rule("ts_stale", value_column="close", max_run=5), SPEC, make_ctx())
    assert out.failed == 3
    assert out.mask[out.mask].index.tolist() == [15, 16, 17]


def test_mad_outlier_flags_shock_but_not_noise():
    values = walk(120, vol=0.01)
    values[80:] = [v * 1.5 for v in values[80:]]  # one +40% day, then normal again
    out = ts.check_ts_mad_outlier(series(values), rule("ts_mad_outlier", value_column="adj_close", threshold=8),
                                  SPEC, make_ctx())
    assert out.mask[out.mask].index.tolist() == [80]


def test_spike_requires_a_reversal():
    values = walk(60)
    spiked = values.copy()
    spiked[30] *= 10
    jumped = values.copy()
    jumped[30:] = [v * 10 for v in jumped[30:]]
    r = rule("ts_spike", "quarantine", value_column="adj_close", threshold=0.25, reversal_tolerance=0.2)
    assert ts.check_ts_spike(series(spiked), r, SPEC, make_ctx()).mask[30]
    assert ts.check_ts_spike(series(jumped), r, SPEC, make_ctx()).failed == 0


@pytest.mark.parametrize("adjusted, expected_failed", [(True, 0), (False, 40)])
def test_split_adjustment(adjusted, expected_failed):
    values = walk(80)
    if not adjusted:
        values[40:] = [v / 4 for v in values[40:]]  # vendor never back-adjusted a 4:1 split
    df = series(values, split=(40, 4.0))
    r = rule("ts_split_adjustment", "quarantine", adjusted_columns=["adj_close"], split_column="split")
    out = ts.check_ts_split_adjustment(df, r, SPEC, make_ctx())
    assert out.failed == expected_failed
    if not adjusted:
        assert out.mask[out.mask].index.max() == 39  # the history before the split is held


def test_split_ratio_inside_the_daily_noise_is_not_judged():
    """LEN, January 2025: Yahoo recorded the Millrose spin-off as a 1000:1033
    split. On a stock that moves about 2% a day, an ordinary 3% down day looks
    like a missed 3.2% adjustment, and nearest-hypothesis would hold back the
    whole history."""
    values = walk(300, seed=4, vol=0.02)
    values[200:] = [v * np.exp(-0.03) for v in values[200:]]
    df = series(values, split=(200, 1.033))
    r = rule("ts_split_adjustment", "quarantine", adjusted_columns=["adj_close"], split_column="split")
    out = ts.check_ts_split_adjustment(df, r, SPEC, make_ctx())
    assert out.failed == 0 and out.findings[0]["judged"] is False and "too close to 1:1" in out.detail
    forced = rule("ts_split_adjustment", "quarantine", adjusted_columns=["adj_close"], split_column="split",
                  min_separation_sd=0)
    assert ts.check_ts_split_adjustment(df, forced, SPEC, make_ctx()).failed == 200   # what the first live run did


def test_split_events_can_come_from_a_reference_dataset():
    values = walk(50)
    values[25:] = [v / 2 for v in values[25:]]
    df = series(values).drop(columns=["split"])
    ref = series(walk(50), split=(25, 2.0))
    r = rule("ts_split_adjustment", "quarantine", adjusted_columns=["adj_close"], split_column="split",
             split_reference="ref")
    assert ts.check_ts_split_adjustment(df, r, SPEC, make_ctx(references={"ref": ref})).failed == 25


def test_unexplained_jump_classifies_split_like_moves_and_skips_known_splits():
    values = walk(60)
    values[30:] = [v / 2 for v in values[30:]]
    r = rule("ts_unexplained_jump", value_column="adj_close", threshold=0.4, split_column="split")
    out = ts.check_ts_unexplained_jump(series(values), r, SPEC, make_ctx())
    assert out.failed == 1 and out.findings[0]["class"] == "possible_unrecorded_split"
    known = ts.check_ts_unexplained_jump(series(values, split=(30, 2.0)), r, SPEC, make_ctx())
    assert known.failed == 0


def test_intraday_series_are_ordered_by_full_timestamp():
    spec = make_spec([], contract={"ticker": "string", "date": "datetime_utc", "close": "float"})
    df = pd.DataFrame({"ticker": "A", "close": [100.0, 103.0, 101.0],
                       "date": pd.to_datetime(["2026-10-28T10:00:02Z", "2026-10-28T10:00:00Z", "2026-10-28T10:00:01Z"])})
    r = ts.log_returns(df, spec, "close")
    assert np.isnan(r.iloc[1])  # earliest timestamp has no prior value
    assert r.iloc[2] == pytest.approx(np.log(101 / 103))
