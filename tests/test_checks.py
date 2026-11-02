import pandas as pd

from lhgov.rules import checks
from lhgov.rules.spec import Rule

from conftest import make_ctx, make_spec


def rule(kind, severity="quarantine", **params):
    return Rule("r", kind, severity, params)


def frame(**cols):
    return pd.DataFrame(cols)


SPEC = make_spec([])


def test_not_null_flags_rows_and_absent_columns():
    df = frame(close=[1.0, None, 3.0], adj_close=[1.0, 2.0, None])
    out = checks.check_not_null(df, rule("not_null", columns=["close", "adj_close"]), SPEC, make_ctx())
    assert out.mask.tolist() == [False, True, True]
    absent = checks.check_not_null(df, rule("not_null", columns=["volume"]), SPEC, make_ctx())
    assert absent.failed == 3 and "absent" in absent.detail


def test_range_respects_inclusivity_and_ignores_nulls():
    df = frame(close=[0.0, 1.0, None, -2.0])
    out = checks.check_range(df, rule("range", columns=["close"], min=0, min_inclusive=False), SPEC, make_ctx())
    assert out.mask.tolist() == [True, False, False, True]
    assert out.rows_checked == 3


def test_allowed_values_and_pattern():
    df = frame(c=["firm", "X", None], t=["AAPL", "brk.b", None])
    out = checks.check_allowed_values(df, rule("allowed_values", column="c", values=["firm"]), SPEC, make_ctx())
    assert out.mask.tolist() == [False, True, False]
    pat = checks.check_pattern(df, rule("pattern", column="t", regex="[A-Z]{1,5}"), SPEC, make_ctx())
    assert pat.mask.tolist() == [False, True, False]


def test_unique_collapses_exact_and_holds_conflicting_versions():
    df = frame(ticker=["A", "A", "B", "B", "C"], close=[1.0, 1.0, 2.0, 2.5, 3.0])
    out = checks.check_unique(df, rule("unique", columns=["ticker"]), SPEC, make_ctx())
    assert out.drop_mask.tolist() == [False, True, False, False, False]
    assert out.mask.tolist() == [False, False, True, True, False]
    keep_last = checks.check_unique(df, rule("unique", columns=["ticker"], on_conflict="keep_last"), SPEC, make_ctx())
    assert keep_last.mask.tolist() == [False, False, True, False, False]


def test_expression_skips_rows_with_nulls_and_sees_as_of():
    df = frame(high=[2.0, 1.0, None], low=[1.0, 2.0, 1.0],
               date=pd.to_datetime(["2026-10-27", "2026-10-30", "2026-10-28"]))
    out = checks.check_expression(df, rule("expression", expr="high >= low"), SPEC, make_ctx())
    assert out.mask.tolist() == [False, True, False] and out.rows_checked == 2
    fut = checks.check_expression(df, rule("expression", expr="date <= @as_of"), SPEC, make_ctx())
    assert fut.mask.tolist() == [False, True, False]


def test_cross_source_flags_only_matched_disagreements():
    df = frame(ticker=["A", "A", "B"], date=pd.to_datetime(["2026-10-27", "2026-10-28", "2026-10-28"]),
               adj_close=[100.0, 103.0, 50.0])
    ref = frame(ticker=["A", "A"], date=pd.to_datetime(["2026-10-27", "2026-10-28"]), adj_close=[100.2, 100.0])
    r = rule("cross_source", "warn", reference="other", keys=["ticker", "date"], column="adj_close", tolerance=0.005)
    out = checks.check_cross_source(df, r, SPEC, make_ctx(references={"other": ref}))
    assert out.mask.tolist() == [False, True, False]
    assert out.rows_checked == 2 and out.findings[0]["pct_diff"] > 0.02
    missing = checks.check_cross_source(df, r, SPEC, make_ctx())
    assert missing.rows_checked == 0 and "not available" in missing.detail


def test_schema_reports_missing_new_and_incompatible():
    df = frame(ticker=["A"], date=pd.to_datetime(["2026-10-28"]), close=["1.5"], adj_close=pd.to_datetime(["2026-10-28"]),
               extra=[1])
    out = checks.check_schema(df, rule("schema", "fail"), SPEC, make_ctx())
    found = out.findings[0]
    assert found["missing"] == ["volume"]
    assert found["new"] == ["extra"]
    assert [i["column"] for i in found["incompatible"]] == ["adj_close"]
    assert out.failed == 2  # numeric text in 'close' is castable, so not incompatible
    strict = checks.check_schema(df, rule("schema", "fail", allow_new_columns=False), SPEC, make_ctx())
    assert strict.failed == 3


def test_freshness_counts_business_days_and_ignores_future_rows():
    df = frame(date=pd.to_datetime(["2026-10-21", "2026-11-30"]))
    out = checks.check_freshness(df, rule("freshness", "fail", column="date", max_lag_days=3), SPEC, make_ctx())
    assert out.failed == 1 and out.findings[0]["lag_business_days"] == 5
    ok = checks.check_freshness(frame(date=pd.to_datetime(["2026-10-27"])),
                                rule("freshness", "fail", column="date", max_lag_days=3), SPEC, make_ctx())
    assert ok.failed == 0


def test_row_count_compares_with_previous_partition():
    df = frame(ticker=["A"] * 60 + ["B"] * 10)
    r = rule("row_count", "fail", min_rows=1, max_drop_vs_previous=0.2, max_series_drop_vs_previous=0.05)
    out = checks.check_row_count(df, r, SPEC, make_ctx(previous_rows=100, previous_series=3))
    assert {f["check"] for f in out.findings} == {"row_drop", "series_drop"}
    assert checks.check_row_count(df, r, SPEC, make_ctx()).failed == 0


def test_sequence_gap_counts_holes_per_group():
    df = frame(venue=["V"] * 5 + ["W"] * 2, seq=[1, 2, 4, 5, 8, 1, 2])
    out = checks.check_sequence_gap(df, rule("sequence_gap", "warn", column="seq", group_by=["venue"]), SPEC, make_ctx())
    assert out.failed == 3 and out.rows_checked == 10
    assert out.findings[0]["first_missing"] == [3, 6, 7]


def test_unique_handles_list_and_dict_columns():
    df = frame(k=["a", "a", "b"], extra=[{"x": 1}, {"x": 1}, {"y": [1, 2]}])
    out = checks.check_unique(df, rule("unique", columns=["k"]), SPEC, make_ctx())
    assert out.drop_mask.tolist() == [False, True, False] and out.failed == 0
