import pandas as pd

from lhgov.rules.engine import coerce_to_contract, evaluate, row_keys

from conftest import make_ctx, make_spec


def prices(n=5):
    return pd.DataFrame({
        "ticker": ["A"] * n, "date": pd.bdate_range("2026-10-20", periods=n),
        "close": [10.0 + i for i in range(n)], "adj_close": [10.0 + i for i in range(n)],
        "volume": [100 + i for i in range(n)],
    })


def test_uncastable_values_are_quarantined_with_the_raw_value_kept():
    df = prices()
    df["volume"] = df["volume"].astype(str)
    df.loc[2, "volume"] = "N/A"
    ev = evaluate(df, make_spec([], max_quarantine_rate=0.5), make_ctx())
    assert ev.result("type_coercion").rows_failed == 1
    assert ev.quarantined["volume"].tolist() == ["N/A"]
    assert str(ev.accepted["volume"].dtype) == "Int64"


def test_non_integral_int_is_a_coercion_failure():
    spec = make_spec([], max_quarantine_rate=0.5)
    out, bad, counts = coerce_to_contract(prices().assign(volume=[1.0, 2.5, 3.0, 4.0, 5.0]), spec)
    assert bad.tolist() == [False, True, False, False, False] and counts == {"volume": 1}


def test_severities():
    df = prices()
    df.loc[1, "close"] = -1.0
    warn = evaluate(df, make_spec([{"id": "pos", "kind": "range", "columns": ["close"], "min": 0, "severity": "warn"}]), make_ctx())
    assert warn.status == "published" and len(warn.accepted) == 5 and warn.result("pos").outcome == "warned"
    quar = evaluate(df, make_spec([{"id": "pos", "kind": "range", "columns": ["close"], "min": 0,
                                    "severity": "quarantine"}], max_quarantine_rate=0.5), make_ctx())
    assert quar.status == "published_with_quarantine" and len(quar.accepted) == 4
    fail = evaluate(df, make_spec([{"id": "pos", "kind": "range", "columns": ["close"], "min": 0, "severity": "fail"}]), make_ctx())
    assert fail.blocked and fail.block_reasons[0].startswith("pos")
    tolerant = evaluate(df, make_spec([{"id": "pos", "kind": "range", "columns": ["close"], "min": 0, "severity": "fail",
                                        "max_failure_rate": 0.25}], max_quarantine_rate=0.5), make_ctx())
    assert not tolerant.blocked and len(tolerant.quarantined) == 1


def test_quarantine_rate_circuit_breaker_blocks_systemic_breaks():
    df = prices(10)
    df.loc[:2, "close"] = None
    ev = evaluate(df, make_spec([{"id": "nn", "kind": "not_null", "columns": ["close"], "severity": "quarantine"}],
                                max_quarantine_rate=0.2), make_ctx())
    assert ev.blocked and "quarantine rate 30.0%" in ev.block_reasons[0]


def test_where_scopes_a_rule():
    df = prices().assign(ticker=["A", "A", "B", "B", "B"], close=[1.0, 900.0, 1.0, 2.0, 900.0])
    spec = make_spec([{"id": "cap", "kind": "range", "columns": ["close"], "max": 100, "where": "ticker == 'A'",
                       "severity": "quarantine"}], max_quarantine_rate=0.5)
    ev = evaluate(df, spec, make_ctx())
    assert ev.quarantined["close"].tolist() == [900.0] and ev.quarantined["ticker"].tolist() == ["A"]


def test_rules_on_absent_columns_are_not_run():
    df = prices().drop(columns=["adj_close"])
    spec = make_spec([{"id": "schema", "kind": "schema", "severity": "fail"},
                      {"id": "spike", "kind": "ts_spike", "value_column": "adj_close", "severity": "quarantine"}])
    ev = evaluate(df, spec, make_ctx())
    assert ev.blocked and ev.result("spike").outcome == "not_run"


def test_row_keys_are_unique_and_readable():
    df = pd.DataFrame({"ticker": ["A", "A", None], "date": pd.to_datetime(["2026-10-28"] * 3)})
    assert row_keys(df, ("ticker", "date")).tolist() == ["A|2026-10-28", "A|2026-10-28#2", "∅|2026-10-28"]


def test_exact_duplicates_are_dropped_not_quarantined():
    df = pd.concat([prices(), prices().iloc[[0]]], ignore_index=True)
    ev = evaluate(df, make_spec([{"id": "u", "kind": "unique", "columns": ["ticker", "date"], "severity": "quarantine"}]),
                  make_ctx())
    assert ev.rows_dropped == 1 and len(ev.quarantined) == 0 and len(ev.accepted) == 5


def test_reviewed_exceptions_publish_the_rows_they_name():
    df = prices()
    df.loc[[1, 3], "close"] = -1.0
    rule = {"id": "pos", "kind": "range", "columns": ["close"], "min": 0, "severity": "quarantine",
            "exceptions": [{"ticker": "A", "date": "2026-10-21", "reviewed": "2026-10-30", "note": "checked"}]}
    ev = evaluate(df, make_spec([rule], max_quarantine_rate=0.5), make_ctx())
    assert ev.quarantined["__row_key"].tolist() == ["A|2026-10-23"]          # only the row nobody reviewed
    assert ev.result("pos").rows_failed == 1 and "1 excepted after review" in ev.result("pos").detail
    plain = make_spec([{k: v for k, v in rule.items() if k != "exceptions"}], max_quarantine_rate=0.5)
    assert plain.rule_set_hash() != make_spec([rule], max_quarantine_rate=0.5).rule_set_hash()
