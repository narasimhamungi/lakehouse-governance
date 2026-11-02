import pytest

from lhgov.entitlements.policy import load_policy
from lhgov.rules.spec import SpecError, load_dataset_specs
from lhgov.settings import CONFIG_DIR

from conftest import make_spec


def test_shipped_configs_parse():
    specs = load_dataset_specs(CONFIG_DIR)
    assert {"bronze.yfinance_prices", "bronze.tiingo_prices", "bronze.constituents", "bronze.fred_series",
            "bronze.openfigi_mapping", "silver.broker_quotes"} <= set(specs)
    assert specs["bronze.tiingo_prices"].references == ("bronze.yfinance_prices",)
    assert load_policy(CONFIG_DIR / "entitlements.yml").roles


def test_rule_set_hash_changes_with_rules():
    a = make_spec([{"id": "n", "kind": "not_null", "columns": ["close"], "severity": "warn"}])
    b = make_spec([{"id": "n", "kind": "not_null", "columns": ["close"], "severity": "quarantine"}])
    assert a.rule_set_hash() != b.rule_set_hash()


@pytest.mark.parametrize("rules, message", [
    ([{"id": "x", "kind": "nope", "severity": "warn"}], "unknown kind"),
    ([{"id": "x", "kind": "not_null", "severity": "loud", "columns": ["close"]}], "severity"),
    ([{"id": "x", "kind": "freshness", "severity": "quarantine", "column": "date", "max_lag_days": 1}], "cannot quarantine"),
    ([{"id": "x", "kind": "range", "severity": "warn"}], "needs"),
    ([{"id": "x", "kind": "not_null", "columns": ["close"], "severity": "warn"},
      {"id": "x", "kind": "not_null", "columns": ["close"], "severity": "warn"}], "duplicate rule ids"),
    ([{"id": "x", "kind": "schema", "severity": "fail", "where": "close > 0"}], "schema"),
    ([{"id": "x", "kind": "not_null", "columns": ["close"], "severity": "fail", "max_failure_rate": 1.5}], "max_failure_rate"),
])
def test_invalid_rules_rejected(rules, message):
    with pytest.raises(SpecError, match=message):
        make_spec(rules)


def test_time_series_rules_need_series_key():
    with pytest.raises(SpecError, match="series_key"):
        make_spec([{"id": "s", "kind": "ts_stale", "value_column": "close", "severity": "warn"}], series_key=[])


def test_primary_key_must_be_in_contract():
    with pytest.raises(SpecError, match="primary_key"):
        make_spec([], primary_key=["missing"])


@pytest.mark.parametrize("exceptions, message", [
    ([{"ticker": "A", "date": "2026-10-21"}], "note and a reviewed date"),
    ([{"ticker": "A", "note": "real", "reviewed": "2026-10-30", "nope": 1}], "contract columns"),
    ([{"note": "real", "reviewed": "2026-10-30"}], "contract columns"),
    ({"ticker": "A"}, "must be a list"),
])
def test_exceptions_must_be_reviewed_and_name_rows(exceptions, message):
    with pytest.raises(SpecError, match=message):
        make_spec([{"id": "pos", "kind": "range", "columns": ["close"], "min": 0, "severity": "quarantine",
                    "exceptions": exceptions}])
    with pytest.raises(SpecError, match="does not judge rows"):
        make_spec([{"id": "f", "kind": "freshness", "column": "date", "max_lag_days": 1, "severity": "warn",
                    "exceptions": [{"ticker": "A", "note": "x", "reviewed": "2026-10-30"}]}])
