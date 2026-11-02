import pandas as pd
import pytest

from lhgov import lineage, wap
from lhgov.adapters import synthetic_broker as broker
from lhgov.lineage import GraphEdge, render_dot, render_mermaid
from lhgov.rules.spec import load_dataset_specs
from lhgov.settings import CONFIG_DIR

from conftest import make_ctx

SPECS = load_dataset_specs(CONFIG_DIR)


def test_mermaid_marks_observed_and_declared_edges():
    edges = [GraphEdge("source.yfinance", "landing.yfinance_prices", "lhgov.gate", 10, True),
             GraphEdge("bronze.yfinance_prices", "silver.yfinance_prices", "mdl.build", None, False)]
    text = render_mermaid(edges)
    assert text.startswith("flowchart LR")
    assert 'n_source_yfinance -->|"lhgov.gate · 10 rows"| n_landing_yfinance_prices' in text
    assert "n_bronze_yfinance_prices -.->" in text
    assert "style=dashed" in render_dot(edges)


def test_merge_prefers_observed_edges():
    obs = [GraphEdge("a.x", "b.y", "job", 1, True)]
    dec = [GraphEdge("a.x", "b.y", "job", None, False), GraphEdge("b.y", "c.z", "job2", None, False)]
    merged = lineage.merge_edges(obs, dec)
    assert [(e.src, e.dst, e.observed) for e in merged] == [("a.x", "b.y", True), ("b.y", "c.z", False)]


def test_bond_price_and_feed_round_trip(tmp_path):
    assert broker.bond_price(4.0, 4.0, 10) == pytest.approx(100.0)
    assert broker.bond_price(4.0, 5.0, 10) < 100 < broker.bond_price(4.0, 3.0, 10)
    messages, _ = broker.generate_feed(pd.Timestamp("2026-10-28 13:00", tz="UTC"), ticks_per_instrument=10, with_defects=False)
    path = broker.write_jsonl(messages, tmp_path / "feed.jsonl")
    frame = broker.normalise(broker.read_jsonl(path))
    assert len(frame) == 40 and (frame["bid_px"] < frame["ask_px"]).all() and (frame["bid_yld"] > frame["ask_yld"]).all()
    assert set(frame["condition"]) <= {"firm", "indicative"}


@pytest.mark.db
def test_lineage_docs_render_from_a_gate_run(conn, tmp_path):
    messages, _ = broker.generate_feed(pd.Timestamp("2026-10-28 13:00", tz="UTC"))
    frame = broker.normalise(messages)
    report = wap.gate_frame(conn, SPECS["silver.broker_quotes"], frame, "ingest_date=2026-10-28",
                            make_ctx(now=pd.Timestamp.now(tz="UTC")), governed_root=tmp_path / "gov",
                            lineage_input="landing.broker_quotes_raw")
    loaded = broker.load_quotes(conn, pd.read_parquet(report.published_path), report.run_id)
    assert loaded == report.rows_published
    assert broker.load_quotes(conn, pd.read_parquet(report.published_path), report.run_id) == loaded  # idempotent
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM broker.quote")
        assert cur.fetchone()[0] == loaded
    md, dot = lineage.write_lineage_docs(conn, CONFIG_DIR / "lineage_declared.yml", tmp_path / "docs")
    text = md.read_text(encoding="utf-8")
    assert "n_landing_broker_quotes_raw -->" in text and "n_silver_broker_quotes" in text
    assert "-.->" in text  # declared lakehouse jobs
    assert dot.read_text(encoding="utf-8").startswith("digraph lineage")
