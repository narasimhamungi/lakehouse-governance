import datetime as dt

import pandas as pd
import pytest

from lhgov import fixtures, runlog, wap
from lhgov.rules.spec import load_dataset_specs
from lhgov.settings import CONFIG_DIR

from conftest import AS_OF

pytestmark = pytest.mark.db
SPECS = load_dataset_specs(CONFIG_DIR)
YF = "bronze.yfinance_prices"


@pytest.fixture
def landing(tmp_path):
    expected = fixtures.build_landing(tmp_path / "landing", AS_OF)
    return tmp_path / "landing", tmp_path / "governed", expected


def fetch(conn, query, *params):
    with conn.cursor() as cur:
        cur.execute(query, params)
        return cur.fetchall()


def test_gate_publishes_accepted_rows_and_logs_everything(conn, landing):
    raw, governed, expected = landing
    report = wap.gate_lakehouse_partition(conn, SPECS[YF], SPECS, AS_OF, raw, governed)
    assert report.status == "published_with_quarantine"
    published = pd.read_parquet(report.published_path)
    assert len(published) == report.rows_published == report.rows_in - report.rows_quarantined - report.rows_dropped
    status, rows_in, quarantined = fetch(conn, "SELECT status, rows_in, rows_quarantined FROM governance.dq_run WHERE run_id = %s",
                                         str(report.run_id))[0]
    assert (status, rows_in, quarantined) == ("published_with_quarantine", report.rows_in, report.rows_quarantined)
    results = dict(fetch(conn, "SELECT rule_id, outcome FROM governance.dq_result WHERE run_id = %s", str(report.run_id)))
    assert results["type_coercion"] == "quarantined" and results["trading_day_gaps"] == "warned"
    assert len(results) == len(SPECS[YF].rules) + 1
    payload = fetch(conn, "SELECT payload->>'volume' FROM governance.quarantine WHERE 'type_coercion' = ANY(rule_ids)")
    assert payload == [("N/A",)]  # the raw bad value is kept for review
    edges = {(a, b) for a, b in fetch(conn, "SELECT input_dataset, output_dataset FROM governance.lineage_edge")}
    assert {("source.yfinance", "landing.yfinance_prices"), ("landing.yfinance_prices", YF),
            ("landing.yfinance_prices", "governance.quarantine")} <= edges


def test_regating_replaces_the_previous_publication(conn, landing):
    raw, governed, _ = landing
    first = wap.gate_lakehouse_partition(conn, SPECS[YF], SPECS, AS_OF, raw, governed)
    second = wap.gate_lakehouse_partition(conn, SPECS[YF], SPECS, AS_OF, raw, governed)
    files = list(first.published_path.parent.glob("part-*.parquet"))
    assert files == [second.published_path]
    assert fetch(conn, "SELECT count(*) FROM governance.dq_run WHERE dataset_id = %s", YF)[0][0] == 2


def test_blocked_partition_publishes_nothing(conn, tmp_path):
    raw, governed = tmp_path / "landing", tmp_path / "governed"
    fixtures.write_partition(raw, "bronze/yfinance_prices", AS_OF,
                             fixtures.make_yfinance_partition(AS_OF).drop(columns=["adj_close"]))
    report = wap.gate_lakehouse_partition(conn, SPECS[YF], SPECS, AS_OF, raw, governed)
    assert report.blocked and report.published_path is None
    assert not (governed / "bronze/yfinance_prices").exists()
    reasons = fetch(conn, "SELECT block_reasons FROM governance.dq_run WHERE run_id = %s", str(report.run_id))[0][0]
    assert reasons == ["schema_contract: missing ['adj_close']"]
    assert fetch(conn, "SELECT count(*) FROM governance.quarantine")[0][0] == 0


def test_audit_mode_checks_without_publishing(conn, landing):
    raw, governed, _ = landing
    report = wap.gate_lakehouse_partition(conn, SPECS[YF], SPECS, AS_OF, raw, None, mode="audit")
    assert report.status == "passed_with_findings" and report.published_path is None


def test_shrinking_partition_is_blocked_against_the_previous_run(conn, tmp_path):
    raw, governed = tmp_path / "landing", tmp_path / "governed"
    day1, day2 = AS_OF, AS_OF + dt.timedelta(days=1)
    fixtures.write_partition(raw, "bronze/yfinance_prices", day1, fixtures.make_yfinance_partition(day1))
    small = fixtures.make_yfinance_partition(day2, periods=261)
    small = small[small.ticker.isin(fixtures.tickers(30))]  # 10 of 40 series vanished upstream
    fixtures.write_partition(raw, "bronze/yfinance_prices", day2, small)
    assert wap.gate_lakehouse_partition(conn, SPECS[YF], SPECS, day1, raw, governed).status == "published"
    report = wap.gate_lakehouse_partition(conn, SPECS[YF], SPECS, day2, raw, governed)
    assert report.blocked and report.block_reasons[0].startswith("partition_volume")


def test_cross_source_gate_uses_the_reference_partition(conn, landing):
    raw, governed, _ = landing
    report = wap.gate_lakehouse_partition(conn, SPECS["bronze.tiingo_prices"], SPECS, AS_OF, raw, governed)
    res = {r.rule_id: r for r in report.results}
    assert res["vs_yfinance_adj_close"].outcome == "warned" and res["vs_yfinance_adj_close"].rows_failed == 1
    assert res["split_not_adjusted"].outcome == "pass" and "all adjusted" in res["split_not_adjusted"].detail


def test_quarantine_lifecycle(conn, landing, tmp_path):
    raw, governed, _ = landing
    wap.gate_lakehouse_partition(conn, SPECS[YF], SPECS, AS_OF, raw, governed)
    open_rows = runlog.list_quarantine(conn, YF)
    assert len(open_rows) == 38
    with pytest.raises(ValueError):
        runlog.resolve(conn, [int(open_rows.quarantine_id[0])], "released", " ")
    first, second = int(open_rows.quarantine_id[0]), int(open_rows.quarantine_id[1])
    assert runlog.resolve(conn, [first], "released", "vendor confirmed the print") == 1
    assert runlog.resolve(conn, [second], "discarded", "duplicate of a corrected row") == 1
    assert runlog.resolve(conn, [first], "discarded", "again") == 0  # only open rows change
    released = runlog.released_payloads(conn, YF)
    assert len(released) == 1 and "ticker" in released.columns


def test_passthrough_is_recorded_as_ungated(conn, tmp_path):
    raw, governed = tmp_path / "landing", tmp_path / "governed"
    fixtures.write_partition(raw, "bronze/nport_holdings", AS_OF, pd.DataFrame({"x": [1, 2]}))
    assert wap.passthrough(conn, raw, governed, "bronze/nport_holdings", wap.partition_key_for(AS_OF)) == 1
    mode, rule_hash = fetch(conn, "SELECT mode, rule_set_hash FROM governance.dq_run")[0]
    assert (mode, rule_hash) == ("passthrough", "ungated")
