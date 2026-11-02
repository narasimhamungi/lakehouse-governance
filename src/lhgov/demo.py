"""End-to-end demonstration on synthetic data, in its own database.

`lhgov demo` drops and recreates the demo database (LHGOV_DEMO_DB, default
lhgov_demo), builds landing partitions with seeded defects, gates them,
builds stand-in gold tables from the governed output, syncs reference data
(including a ticker change and a sector reclassification), applies the
entitlement policy, exercises allowed and denied reads, renders lineage and
writes a report. Every number it produces describes synthetic data.
"""
from __future__ import annotations

import datetime as dt
import json
from dataclasses import asdict
from pathlib import Path

import numpy as np
import pandas as pd

from lhgov import fixtures, lineage, refdata, wap
from lhgov.adapters import synthetic_broker as broker
from lhgov.db import apply_ddl, connect, execute_values, read_sql_file, rows
from lhgov.entitlements.gateway import EntitlementDenied, Filter, Gateway
from lhgov.entitlements.policy import apply_policy, load_policy
from lhgov.rules.checks import EvalContext
from lhgov.rules.spec import load_dataset_specs
from lhgov.settings import CONFIG_DIR, DbParams, demo_db_params

DEMO_AS_OF = dt.date(2026, 10, 28)


def reset_database(params: DbParams) -> None:
    admin = connect(params.with_db("postgres"))
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f'DROP DATABASE IF EXISTS "{params.dbname}" WITH (FORCE)')
        cur.execute(f'CREATE DATABASE "{params.dbname}"')
    admin.close()


def build_standin_gold(conn, governed_root: Path, as_of: dt.date) -> dict[str, int]:
    """Stand-in lakehouse gold tables built from the governed partitions."""
    with conn.cursor() as cur:
        cur.execute(read_sql_file("lakehouse_gold_standin.sql"))
    conn.commit()
    key = wap.partition_key_for(as_of)
    yf = wap.read_parquet_partition(wap.partition_dir(governed_root, "bronze/yfinance_prices", key))
    tg = wap.read_parquet_partition(wap.partition_dir(governed_root, "bronze/tiingo_prices", key))
    dates = pd.DatetimeIndex(sorted(yf["date"].unique()))
    dim_date = pd.DataFrame({
        "date_key": dates.strftime("%Y%m%d").astype(int), "date": dates.date, "year": dates.year,
        "quarter": dates.quarter, "month": dates.month, "month_name": dates.month_name(), "day": dates.day,
        "day_of_week": dates.day_of_week, "day_name": dates.day_name(), "is_weekday": dates.day_of_week < 5,
        "is_trading_day": True,
    })
    execute_values(conn, f"INSERT INTO public.dim_date ({', '.join(dim_date.columns)}) VALUES %s",
                   rows(dim_date, list(dim_date.columns)))
    tickers = sorted(yf["ticker"].unique())
    sec = pd.DataFrame({
        "ticker": tickers,
        "company_name": [f"Synthetic {t} Corp" for t in tickers],
        "gics_sector": [fixtures.sector_of(t) for t in tickers],
        # Two securities arrive without a FIGI, as OpenFIGI misses do in the real feed.
        "figi": [None if t in ("SYNY", "SYNZ") else f"SYNFIGI{i:05d}" for i, t in enumerate(tickers)],
        "effective_from": as_of,
    })
    execute_values(conn, "INSERT INTO public.dim_security (ticker, company_name, gics_sector, figi, effective_from) VALUES %s",
                   rows(sec, ["ticker", "company_name", "gics_sector", "figi", "effective_from"]))
    with conn.cursor() as cur:
        cur.execute("SELECT ticker, security_key FROM public.dim_security")
        keys = dict(cur.fetchall())
    merged = yf[["ticker", "date", "adj_close"]].merge(
        tg[["ticker", "date", "adj_close"]].rename(columns={"adj_close": "tg"}), on=["ticker", "date"], how="left")
    merged["pct_diff"] = (merged["adj_close"] - merged["tg"]).abs() / merged["tg"]
    merged["flag"] = np.where(merged["tg"].isna(), "single_source",
                              np.where(merged["pct_diff"] <= 0.005, "agreed", "disagreed"))
    merged["sources"] = [["yfinance"] if pd.isna(t) else ["yfinance", "tiingo"] for t in merged["tg"]]
    facts = [(keys[r.ticker], int(r.date.strftime("%Y%m%d")), float(r.adj_close), "yfinance", r.sources,
              None if pd.isna(r.pct_diff) else round(float(r.pct_diff), 6), r.flag)
             for r in merged.itertuples(index=False)]
    execute_values(conn, """INSERT INTO public.fact_price_daily_consensus
                            (security_key, date_key, adj_close, primary_source, sources_available, pct_diff,
                             reconciliation_flag) VALUES %s""", facts)
    rng = np.random.default_rng(5)
    macro = []
    for series, start in (("DGS10", 4.1), ("DGS3MO", 4.3)):
        level = start + np.cumsum(rng.normal(0, 0.03, len(dates)))
        macro += [(int(d.strftime("%Y%m%d")), series, round(float(v), 4)) for d, v in zip(dates, level)]
    execute_values(conn, "INSERT INTO public.fact_macro_rate (date_key, series_id, value) VALUES %s", macro)
    conn.commit()
    return {"dim_date": len(dim_date), "dim_security": len(sec), "fact_price_daily_consensus": len(facts),
            "fact_macro_rate": len(macro)}


def _broker_gate(conn, spec, messages, partition_key, landing_root, governed_root, job_suffix=""):
    raw_path = broker.write_jsonl(messages, landing_root / "bronze/broker_quotes_raw" / partition_key / "feed.jsonl")
    frame = broker.normalise(broker.read_jsonl(raw_path))
    ctx = EvalContext(as_of=pd.Timestamp(partition_key.split("=")[1]), now=pd.Timestamp.now(tz="UTC"))
    report = wap.gate_frame(conn, spec, frame, partition_key, ctx, governed_root=governed_root,
                            lineage_input="landing.broker_quotes_raw")
    loaded = 0
    if not report.blocked:
        published = pd.read_parquet(report.published_path)
        loaded = broker.load_quotes(conn, published, report.run_id)
        run = lineage.start_run(conn, "lhgov.load_broker_quotes" + job_suffix, {"partition": partition_key})
        lineage.add_edge(conn, run, "silver.broker_quotes", "serving.broker_quote", input_partition=partition_key,
                         rows_in=len(published), rows_out=loaded)
        lineage.finish_run(conn, run, "published")
    return report, loaded


def _check_catches(report: wap.GateReport, quarantined: dict[str, list[str]], expected) -> list[dict]:
    out = []
    by_rule = {r.rule_id: r for r in report.results}
    for e in expected:
        if e.severity == "quarantine":
            caught = e.rule_id in quarantined.get(e.row_key, [])
            how = f"quarantined by {e.rule_id}" if caught else f"NOT quarantined (got {quarantined.get(e.row_key)})"
        else:
            r = by_rule.get(e.rule_id)
            blob = json.dumps(r.findings) if r else ""
            caught = bool(r and r.outcome == "warned" and (e.series in blob))
            how = f"reported by {e.rule_id} ({r.rows_failed} flagged)" if caught else "NOT reported"
        out.append({"dataset": e.dataset_id, "defect": e.defect, "rule": e.rule_id, "severity": e.severity,
                    "key": e.row_key or e.series, "caught": caught, "how": how})
    return out


def _quarantine_map(conn, run_id) -> dict[str, list[str]]:
    with conn.cursor() as cur:
        cur.execute("SELECT row_key, rule_ids FROM governance.quarantine WHERE run_id = %s", (str(run_id),))
        return {k: list(v) for k, v in cur.fetchall()}


def run_demo(workdir: Path, out_dir: Path, as_of: dt.date = DEMO_AS_OF, params: DbParams | None = None) -> dict:
    params = params or demo_db_params()
    reset_database(params)
    conn = connect(params)
    apply_ddl(conn)
    refdata.load_seeds(conn, CONFIG_DIR / "refdata")
    specs = load_dataset_specs(CONFIG_DIR)
    landing, governed = workdir / "landing", workdir / "governed"
    summary: dict = {"as_of": as_of.isoformat(), "database": params.dbname, "synthetic": True}

    # 1. Gate the day's landing partitions.
    expected = fixtures.build_landing(landing, as_of)
    reports = [wap.gate_lakehouse_partition(conn, specs[d], specs, as_of, landing, governed)
               for d in ("bronze.yfinance_prices", "bronze.tiingo_prices")]
    feed, broker_defects = broker.generate_feed(pd.Timestamp(f"{as_of} 13:00", tz="UTC"))
    broker_report, broker_loaded = _broker_gate(conn, specs["silver.broker_quotes"], feed,
                                                wap.partition_key_for(as_of), landing, governed)
    reports.append(broker_report)

    catches = []
    for rep in reports[:2]:
        catches += _check_catches(rep, _quarantine_map(conn, rep.run_id), [e for e in expected if e.dataset_id == rep.dataset_id])
    broker_expected = [fixtures.ExpectedCatch("silver.broker_quotes", d.name, d.expected_rule, d.severity,
                                              row_key=d.row_key if d.severity == "quarantine" else None,
                                              series=None if d.severity == "quarantine" else
                                              ("SYN-UST-5Y" if d.expected_rule == "stale_mid" else d.row_key.split("-")[-1].lstrip("0")))
                       for d in broker_defects]
    catches += _check_catches(broker_report, _quarantine_map(conn, broker_report.run_id), broker_expected)

    # A live batch a few minutes old, to show the delayed-licence filter.
    live, _ = broker.generate_feed(pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=3), ticks_per_instrument=8,
                                   interval_seconds=20, seed=99, with_defects=False)
    for m in live:
        m["hdr"]["msgId"] = m["hdr"]["msgId"].replace(broker.VENUE, "SYNLIVE")
        m["hdr"]["venue"] = "SYNLIVE"
    live_report, live_loaded = _broker_gate(conn, specs["silver.broker_quotes"], live,
                                            wap.partition_key_for(dt.date.today()), landing, governed, "_live")
    reports.append(live_report)

    # 2. Next day: a schema break and a systemic break, both blocked.
    nxt = as_of + dt.timedelta(days=1)
    yf_next = fixtures.make_yfinance_partition(nxt, periods=261).drop(columns=["adj_close"])
    fixtures.write_partition(landing, "bronze/yfinance_prices", nxt, yf_next)
    tg_next = fixtures.make_tiingo_partition(fixtures.make_yfinance_partition(nxt, periods=261), fixtures.TIINGO_SAMPLE)
    tg_next.loc[tg_next.sample(frac=0.3, random_state=1).index, "close"] = np.nan
    fixtures.write_partition(landing, "bronze/tiingo_prices", nxt, tg_next)
    blocked = [wap.gate_lakehouse_partition(conn, specs[d], specs, nxt, landing, governed)
               for d in ("bronze.yfinance_prices", "bronze.tiingo_prices")]
    reports += blocked

    # 3. Stand-in gold, reference data, a ticker change and a reclassification.
    summary["standin_gold"] = build_standin_gold(conn, governed, as_of)
    inst1, tick1, provisional = refdata.sync_from_lakehouse(conn, as_of)
    with conn.cursor() as cur:
        cur.execute("UPDATE public.dim_security SET ticker = 'SYNBX' WHERE ticker = 'SYNB'")
        cur.execute("UPDATE public.dim_security SET gics_sector = 'Industrials' WHERE ticker = 'SYNC'")
    conn.commit()
    inst2, tick2, _ = refdata.sync_from_lakehouse(conn, nxt)
    syn_a, syn_b, syn_c = (refdata.resolve_ticker(conn, t, as_of) for t in ("SYNA", "SYNB", "SYNC"))
    refdata.tag_themes(conn, pd.DataFrame([
        {"instrument_id": syn_a, "theme_id": "ai_compute", "valid_from": as_of, "note": "demo tag"},
        {"instrument_id": syn_c, "theme_id": "cloud_software", "valid_from": as_of, "note": "demo tag"},
    ]))
    summary["refdata"] = {
        "day1_instruments": asdict(inst1), "day1_tickers": asdict(tick1),
        "day2_instruments": asdict(inst2), "day2_tickers": asdict(tick2),
        "provisional_ids": provisional,
        "resolve_SYNB_day1": refdata.resolve_ticker(conn, "SYNB", as_of),
        "resolve_SYNB_day2": refdata.resolve_ticker(conn, "SYNB", nxt),
        "resolve_SYNBX_day2": refdata.resolve_ticker(conn, "SYNBX", nxt),
        "SYNC_sector_day1": refdata.instrument_as_of(conn, syn_c, as_of)["sector"],
        "SYNC_sector_day2": refdata.instrument_as_of(conn, syn_c, nxt)["sector"],
        "SYNB_instrument": syn_b,
    }
    run = lineage.start_run(conn, "lhgov.refdata_sync", {"as_of": nxt.isoformat()})
    lineage.add_edge(conn, run, "gold.dim_security", "governance.refdata_instrument",
                     rows_out=inst2.opened + inst2.changed + inst2.unchanged)
    lineage.finish_run(conn, run, "published")

    # 4. Entitlements.
    policy = load_policy(CONFIG_DIR / "entitlements.yml")
    summary["entitlements_applied"] = apply_policy(conn, policy)
    gw = Gateway(conn, policy)
    checks = []

    def attempt(label, fn):
        try:
            frame = fn()
            checks.append({"check": label, "decision": "allowed", "rows": len(frame) if hasattr(frame, "__len__") else None,
                           "columns": list(frame.columns) if hasattr(frame, "columns") else None})
            return frame
        except EntitlementDenied as exc:
            checks.append({"check": label, "decision": "denied", "reason": exc.reason})
            return None

    full = attempt("alice@research reads gold.prices", lambda: gw.read("alice@research", "gold.prices"))
    client = attempt("client-tech-001 reads gold.prices", lambda: gw.read("client-tech-001", "gold.prices"))
    attempt("client-tech-001 asks for gics_sector", lambda: gw.read("client-tech-001", "gold.prices",
                                                                    columns=["ticker", "gics_sector"]))
    attempt("client-tech-001 reads gold.macro_rates", lambda: gw.read("client-tech-001", "gold.macro_rates"))
    rates = attempt("bob@rates reads silver.broker_quotes", lambda: gw.read("bob@rates", "silver.broker_quotes"))
    delayed = attempt("carol@delayed reads silver.broker_quotes", lambda: gw.read("carol@delayed", "silver.broker_quotes"))
    attempt("carol@delayed raw SQL on broker.quote", lambda: pd.DataFrame(gw.execute_as("carol@delayed", "SELECT * FROM broker.quote")))
    attempt("carol@delayed raw SQL on another role's view",
            lambda: pd.DataFrame(gw.execute_as("carol@delayed", "SELECT * FROM ent_rates_desk.silver_broker_quotes")))
    attempt("mallory reads gold.prices", lambda: gw.read("mallory", "gold.prices"))
    attempt("alice@research filters gold.prices to one ticker",
            lambda: gw.read("alice@research", "gold.prices", filters=[Filter("ticker", "=", "SYNA")], order_by=["-date"], limit=5))
    with conn.cursor() as cur:
        cur.execute("SELECT decision, count(*) FROM governance.access_audit GROUP BY decision ORDER BY decision")
        summary["audit"] = dict(cur.fetchall())
    if full is not None and client is not None:
        it_tickers = {t for t in full["ticker"].unique() if fixtures.sector_of(t) == "Information Technology"}
        summary["client_rows_only_it"] = bool(set(client["ticker"]) <= it_tickers)
        summary["client_latest_date"] = str(client["date"].max())
    if rates is not None and delayed is not None:
        summary["rates_rows"], summary["delayed_rows"] = len(rates), len(delayed)
    summary["entitlement_checks"] = checks

    # 5. Lineage and report.
    md, dot = lineage.write_lineage_docs(conn, CONFIG_DIR / "lineage_declared.yml", out_dir)
    summary["gates"] = [{"dataset": r.dataset_id, "partition": r.partition_key, "status": r.status,
                         "rows_in": r.rows_in, "published": r.rows_published, "quarantined": r.rows_quarantined,
                         "dropped": r.rows_dropped, "block_reasons": r.block_reasons} for r in reports]
    summary["broker_loaded"] = broker_loaded + live_loaded
    summary["catches"] = catches
    summary["all_seeded_defects_caught"] = all(c["caught"] for c in catches)
    summary["yfinance_rules"] = [{"rule": r.rule_id, "severity": r.severity, "outcome": r.outcome,
                                  "failed": r.rows_failed, "checked": r.rows_checked, "pass_rate": round(r.pass_rate, 6)}
                                 for r in reports[0].results]
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "demo_summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    write_report(summary, out_dir / "demo_report.md", md.name)
    conn.close()
    return summary


def _table(rows_: list[dict], cols: list[str]) -> str:
    head = "| " + " | ".join(cols) + " |\n|" + "---|" * len(cols) + "\n"
    cell = lambda v: str(v).replace("|", "\\|").replace("\n", " ")  # noqa: E731
    return head + "\n".join("| " + " | ".join(cell(r.get(c, "")) for c in cols) + " |" for r in rows_) + "\n"


def write_report(s: dict, path: Path, lineage_file: str) -> None:
    caught = sum(c["caught"] for c in s["catches"])
    parts = [
        "# lhgov demo report (synthetic data)\n",
        f"Run on synthetic partitions for {s['as_of']} in database `{s['database']}`. Tickers SYN* and the "
        "SYNBRK broker feed are simulated; no vendor data is involved. Regenerate with `lhgov demo`.\n",
        "## Gate runs\n",
        _table([{**g, "block_reasons": "; ".join(g["block_reasons"]) or "-"} for g in s["gates"]],
               ["dataset", "partition", "status", "rows_in", "published", "quarantined", "dropped", "block_reasons"]),
        f"\n## Seeded defects: {caught} of {len(s['catches'])} caught\n",
        _table(s["catches"], ["dataset", "defect", "severity", "rule", "key", "how"]),
        "\n## Rule results, bronze.yfinance_prices\n",
        _table(s["yfinance_rules"], ["rule", "severity", "outcome", "failed", "checked", "pass_rate"]),
        "\n## Entitlement checks\n",
        _table([{**c, "detail": c.get("reason") or f"{c.get('rows')} rows; columns {c.get('columns')}"}
                for c in s["entitlement_checks"]], ["check", "decision", "detail"]),
        f"\nAudit log: {s['audit']}. Client rows limited to Information Technology names: "
        f"{s.get('client_rows_only_it')}; latest date visible to the T+1 client: {s.get('client_latest_date')}. "
        f"Broker rows visible real-time: {s.get('rates_rows')}; on the delayed licence: {s.get('delayed_rows')}.\n",
        "\n## Reference data\n",
        "```json\n" + json.dumps(s["refdata"], indent=2, default=str) + "\n```\n",
        f"\nLineage graph: [{lineage_file}]({lineage_file}).\n",
    ]
    path.write_text("\n".join(parts), encoding="utf-8")
