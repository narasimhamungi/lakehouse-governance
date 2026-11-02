"""Every seeded defect must be caught by the rule designed for it: quarantine
rules must hold the exact row back, warn rules must name the series."""
import json

import pandas as pd
import pytest

from lhgov import fixtures
from lhgov.adapters import synthetic_broker as broker
from lhgov.rules.engine import coerce_to_contract, evaluate
from lhgov.rules.spec import load_dataset_specs
from lhgov.settings import CONFIG_DIR

from conftest import AS_OF, make_ctx

SPECS = load_dataset_specs(CONFIG_DIR)


@pytest.fixture(scope="module")
def evaluated():
    yf0 = fixtures.make_yfinance_partition(AS_OF)
    tg0 = fixtures.make_tiingo_partition(yf0, fixtures.TIINGO_SAMPLE)
    yf, tg, expected = fixtures.seed_price_defects(yf0, tg0, AS_OF)
    ev_yf = evaluate(yf, SPECS["bronze.yfinance_prices"], make_ctx())
    ref, _, _ = coerce_to_contract(yf, SPECS["bronze.yfinance_prices"])
    ev_tg = evaluate(tg, SPECS["bronze.tiingo_prices"], make_ctx(references={"bronze.yfinance_prices": ref}))
    return {"bronze.yfinance_prices": ev_yf, "bronze.tiingo_prices": ev_tg}, expected


def test_clean_partition_passes_every_rule():
    yf = fixtures.make_yfinance_partition(AS_OF)
    ev = evaluate(yf, SPECS["bronze.yfinance_prices"], make_ctx())
    assert ev.status == "published" and ev.rows_dropped == 0
    assert all(r.outcome == "pass" for r in ev.results), [(r.rule_id, r.detail) for r in ev.results if r.outcome != "pass"]


def test_every_seeded_price_defect_is_caught(evaluated):
    evs, expected = evaluated
    for e in expected:
        ev = evs[e.dataset_id]
        if e.severity == "quarantine":
            held = dict(zip(ev.quarantined["__row_key"], ev.quarantined["__rule_ids"]))
            assert e.rule_id in held.get(e.row_key, []), f"{e.defect}: {e.row_key} not held by {e.rule_id}"
        else:
            r = ev.result(e.rule_id)
            assert r.outcome == "warned" and e.series in json.dumps(r.findings), e.defect


def test_nothing_else_is_quarantined(evaluated):
    evs, expected = evaluated
    keys = set(evs["bronze.yfinance_prices"].quarantined["__row_key"])
    assert keys == {e.row_key for e in expected if e.row_key and e.dataset_id == "bronze.yfinance_prices"}
    assert evs["bronze.yfinance_prices"].rows_dropped == 1  # the exact re-delivery
    assert not evs["bronze.yfinance_prices"].blocked and len(evs["bronze.tiingo_prices"].quarantined) == 0


def test_every_seeded_broker_defect_is_caught():
    messages, defects = broker.generate_feed(pd.Timestamp("2026-10-28 13:00", tz="UTC"))
    ev = evaluate(broker.normalise(messages), SPECS["silver.broker_quotes"],
                  make_ctx(now=pd.Timestamp.now(tz="UTC")))
    held = {}
    for key, rules in zip(ev.quarantined["__row_key"], ev.quarantined["__rule_ids"]):
        held.setdefault(key.split("#")[0], set()).update(rules)
    for d in defects:
        if d.severity == "quarantine":
            assert d.expected_rule in held.get(d.row_key, set()), d.name
        else:
            assert ev.result(d.expected_rule).outcome == "warned", d.name
    assert ev.result("sequence_gap").rows_failed == 3
    assert ev.rows_dropped == 1 and not ev.blocked


def test_clean_broker_feed_passes():
    messages, _ = broker.generate_feed(pd.Timestamp("2026-10-28 13:00", tz="UTC"), with_defects=False)
    ev = evaluate(broker.normalise(messages), SPECS["silver.broker_quotes"], make_ctx(now=pd.Timestamp.now(tz="UTC")))
    assert ev.status == "published"
    assert all(r.outcome == "pass" for r in ev.results), [(r.rule_id, r.detail) for r in ev.results if r.outcome != "pass"]
