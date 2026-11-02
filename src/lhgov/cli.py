"""lhgov command line. Exit codes: 0 success, 1 error, 2 at least one
partition blocked (so an orchestrator can stop the downstream build)."""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
from pathlib import Path

import pandas as pd

from lhgov import lineage, refdata, runlog, wap
from lhgov.db import apply_ddl, connect
from lhgov.settings import CONFIG_DIR, DOCS_DIR, OUTPUT_DIR, governed_data_root, lakehouse_data_root


def _date(text: str) -> dt.date:
    return dt.date.fromisoformat(text)


def _specs():
    from lhgov.rules.spec import load_dataset_specs
    return load_dataset_specs(CONFIG_DIR)


def cmd_validate(args) -> int:
    from lhgov.entitlements.policy import load_policy
    specs = _specs()
    policy = load_policy(CONFIG_DIR / "entitlements.yml")
    print(f"{len(specs)} dataset specs, {sum(len(s.rules) for s in specs.values())} rules; "
          f"{len(policy.roles)} roles, {len(policy.principals)} principals: OK")
    return 0


def cmd_init_db(args) -> int:
    conn = connect()
    apply_ddl(conn)
    counts = refdata.load_seeds(conn, CONFIG_DIR / "refdata")
    print(f"governance, refdata and broker schemas applied; seeds loaded {counts}")
    return 0


def cmd_gate(args) -> int:
    specs = _specs()
    raw_root = Path(args.raw_root) if args.raw_root else lakehouse_data_root()
    if raw_root is None:
        print("set --raw-root or LHGOV_RAW_ROOT to the lakehouse data directory", file=sys.stderr)
        return 1
    governed = Path(args.governed_root) if args.governed_root else governed_data_root()
    targets = [s for s in specs.values() if s.file_format == "parquet" and s.layer == "bronze"] if args.all \
        else [specs[args.dataset]]
    conn = connect()
    worst = 0
    for spec in targets:
        directory = wap.partition_dir(raw_root, spec.path, wap.partition_key_for(args.ingest_date))
        if not directory.exists():
            print(f"{spec.dataset_id}: no landing partition at {directory}, skipped")
            continue
        report = wap.gate_lakehouse_partition(conn, spec, specs, args.ingest_date, raw_root, governed,
                                              mode="audit" if args.audit else "gate")
        print(report.summary())
        if report.blocked:
            worst = 2
    for rel in args.passthrough or []:
        n = wap.passthrough(conn, raw_root, governed, rel, wap.partition_key_for(args.ingest_date))
        print(f"passthrough {rel}: {n} files copied ungated")
    return worst


def cmd_refdata(args) -> int:
    conn = connect()
    if args.action == "sync-lakehouse":
        inst, tick, provisional = refdata.sync_from_lakehouse(conn, args.as_of)
        print(f"instruments {inst}\ntickers {tick}")
        if provisional:
            print(f"{len(provisional)} securities without a FIGI got provisional ids: {provisional[:20]}")
    elif args.action == "load-instruments":
        snap = pd.read_csv(args.csv, dtype=str)
        print(refdata.apply_instrument_snapshot(conn, snap, args.as_of, args.source, full_snapshot=args.full))
        if "ticker" in snap.columns:
            print(refdata.apply_ticker_snapshot(conn, snap[["ticker", "instrument_id"]], args.as_of, args.source))
    elif args.action == "tag-themes":
        print(f"{refdata.tag_themes(conn, pd.read_csv(args.csv))} theme tags written")
    return 0


def cmd_entitlements(args) -> int:
    from lhgov.entitlements import EntitlementDenied, Gateway, load_policy
    from lhgov.entitlements.policy import apply_policy
    policy = load_policy(Path(args.policy))
    conn = connect()
    if args.action == "apply":
        print(apply_policy(conn, policy))
        return 0
    gw = Gateway(conn, policy)
    if args.action == "show":
        print(json.dumps(gw.entitlements(args.principal), indent=2))
        return 0
    try:
        frame = gw.read(args.principal, args.dataset, limit=args.limit)
    except EntitlementDenied as exc:
        print(f"DENIED: {exc.reason}")
        return 3
    print(frame.to_string(index=False))
    return 0


def cmd_lineage(args) -> int:
    md, dot = lineage.write_lineage_docs(connect(), CONFIG_DIR / "lineage_declared.yml", Path(args.out))
    print(f"wrote {md} and {dot}")
    return 0


def cmd_quarantine(args) -> int:
    conn = connect()
    if args.action == "list":
        print(runlog.list_quarantine(conn, args.dataset, args.status, args.limit).to_string(index=False))
    elif args.action in ("release", "discard"):
        ids = [int(x) for x in args.ids.split(",")]
        n = runlog.resolve(conn, ids, "released" if args.action == "release" else "discarded", args.note)
        print(f"{n} rows marked {args.action}d")
    elif args.action == "export":
        frame = runlog.released_payloads(conn, args.dataset)
        frame.to_parquet(args.out, index=False)
        print(f"{len(frame)} released rows written to {args.out}; land them in a new partition to re-gate them")
    return 0


def cmd_demo(args) -> int:
    from lhgov.demo import DEMO_AS_OF, run_demo
    summary = run_demo(Path(args.workdir), Path(args.out), args.as_of or DEMO_AS_OF)
    for g in summary["gates"]:
        print(f"{g['dataset']:24} {g['partition']:24} {g['status']:26} in {g['rows_in']:>6} "
              f"published {g['published']:>6} quarantined {g['quarantined']:>4}")
    caught = sum(c["caught"] for c in summary["catches"])
    print(f"seeded defects caught: {caught}/{len(summary['catches'])}; audit {summary['audit']}")
    print(f"report: {Path(args.out) / 'demo_report.md'}")
    return 0 if summary["all_seeded_defects_caught"] else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="lhgov", description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("validate-config", help="parse every dataset spec and the entitlement policy").set_defaults(fn=cmd_validate)
    sub.add_parser("init-db", help="create the governance/refdata/broker schemas and load seeds").set_defaults(fn=cmd_init_db)

    g = sub.add_parser("gate", help="audit landing partitions and publish accepted rows")
    target = g.add_mutually_exclusive_group(required=True)
    target.add_argument("--dataset")
    target.add_argument("--all", action="store_true", help="every bronze dataset spec")
    g.add_argument("--ingest-date", type=_date, required=True)
    g.add_argument("--raw-root", help="lakehouse data root (default LHGOV_RAW_ROOT)")
    g.add_argument("--governed-root", help="where accepted rows are published (default LHGOV_GOVERNED_ROOT)")
    g.add_argument("--audit", action="store_true", help="check only, publish nothing")
    g.add_argument("--passthrough", nargs="*", help="relative landing paths to copy ungated, e.g. bronze/nport_holdings")
    g.set_defaults(fn=cmd_gate)

    r = sub.add_parser("refdata", help="reference data maintenance")
    r.add_argument("action", choices=["sync-lakehouse", "load-instruments", "tag-themes"])
    r.add_argument("--as-of", type=_date, default=dt.date.today())
    r.add_argument("--csv")
    r.add_argument("--source")
    r.add_argument("--full", action="store_true", help="snapshot is complete: close ids missing from it")
    r.set_defaults(fn=cmd_refdata)

    e = sub.add_parser("entitlements", help="apply the policy or read as a principal")
    e.add_argument("action", choices=["apply", "show", "read"])
    e.add_argument("--policy", default=str(CONFIG_DIR / "entitlements.yml"))
    e.add_argument("--principal")
    e.add_argument("--dataset")
    e.add_argument("--limit", type=int, default=20)
    e.set_defaults(fn=cmd_entitlements)

    lg = sub.add_parser("lineage", help="render the lineage graph")
    lg.add_argument("action", choices=["render"])
    lg.add_argument("--out", default=str(DOCS_DIR))
    lg.set_defaults(fn=cmd_lineage)

    q = sub.add_parser("quarantine", help="review quarantined rows")
    q.add_argument("action", choices=["list", "release", "discard", "export"])
    q.add_argument("--dataset")
    q.add_argument("--status", default="open")
    q.add_argument("--limit", type=int, default=50)
    q.add_argument("--ids")
    q.add_argument("--note", default="")
    q.add_argument("--out")
    q.set_defaults(fn=cmd_quarantine)

    d = sub.add_parser("demo", help="end-to-end run on synthetic data in a separate database")
    d.add_argument("--workdir", default=str(Path("data") / "demo"))
    d.add_argument("--out", default=str(OUTPUT_DIR / "demo"))
    d.add_argument("--as-of", type=_date)
    d.set_defaults(fn=cmd_demo)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return args.fn(args)
    except Exception as exc:  # surfaced as exit code 1 with a one-line reason
        if os.environ.get("LHGOV_DEBUG"):
            raise
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
