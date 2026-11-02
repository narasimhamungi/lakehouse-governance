"""Write-Audit-Publish over marketdata-lakehouse partitions.

The lakehouse writes bronze partitions to its data root as usual (the
landing area). `gate` audits a landing partition against the dataset spec
and publishes only the accepted rows to the governed root, with the same
relative layout. Pointing the lakehouse's silver/gold build at the governed
root (MDL_DATA_ROOT) means nothing downstream ever reads an unaudited row.

Re-gating a partition replaces its earlier publication, so a re-run after a
fix is idempotent. `audit` runs the same rules without publishing and returns
a status an orchestrator can stop on.
"""
from __future__ import annotations

import datetime as dt
import os
import shutil
import uuid
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from lhgov import lineage, runlog
from lhgov.rules.checks import EvalContext
from lhgov.rules.engine import Evaluation, RuleResult, coerce_to_contract, evaluate
from lhgov.rules.spec import DatasetSpec


@dataclass
class GateReport:
    run_id: uuid.UUID
    dataset_id: str
    partition_key: str
    mode: str
    status: str
    rows_in: int = 0
    rows_published: int = 0
    rows_quarantined: int = 0
    rows_dropped: int = 0
    published_path: Path | None = None
    results: list[RuleResult] = field(default_factory=list)
    block_reasons: list[str] = field(default_factory=list)

    @property
    def blocked(self) -> bool:
        return self.status == "blocked"

    def summary(self) -> str:
        lines = [f"{self.dataset_id} {self.partition_key}: {self.status} "
                 f"(in {self.rows_in}, published {self.rows_published}, quarantined {self.rows_quarantined}, "
                 f"dropped {self.rows_dropped})"]
        for r in self.results:
            if r.outcome not in ("pass", "not_run"):
                lines.append(f"  [{r.outcome:>11}] {r.rule_id} ({r.severity}): {r.rows_failed}/{r.rows_checked}"
                             + (f" - {r.detail}" if r.detail else ""))
        for reason in self.block_reasons:
            lines.append(f"  BLOCKED: {reason}")
        return "\n".join(lines)


def partition_key_for(ingest_date: dt.date) -> str:
    return f"ingest_date={ingest_date.isoformat()}"


def partition_dir(root: Path, spec_path: str, partition_key: str) -> Path:
    return Path(root) / spec_path / partition_key


def read_parquet_partition(directory: Path) -> pd.DataFrame:
    files = sorted(p for p in directory.glob("*.parquet") if not p.name.startswith((".", "_")))
    if not files:
        raise FileNotFoundError(f"no parquet files in {directory}")
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def publish(df: pd.DataFrame, root: Path, spec: DatasetSpec, partition_key: str, run_id: uuid.UUID) -> Path:
    """Write to a temporary file, move it into place, then remove earlier
    publications of the same partition."""
    out_dir = partition_dir(root, spec.path, partition_key)
    out_dir.mkdir(parents=True, exist_ok=True)
    final = out_dir / f"part-{run_id}.parquet"
    tmp = out_dir / f".part-{run_id}.parquet.tmp"
    df.to_parquet(tmp, index=False)
    os.replace(tmp, final)
    for old in out_dir.glob("part-*.parquet"):
        if old != final:
            old.unlink()
    return final


def _landing_name(spec: DatasetSpec) -> str:
    return "landing." + spec.dataset_id.split(".", 1)[1]


def gate_frame(conn, spec: DatasetSpec, df: pd.DataFrame, partition_key: str, ctx: EvalContext, *,
               governed_root: Path | None = None, mode: str = "gate", lineage_input: str | None = None,
               job_name: str | None = None) -> GateReport:
    if mode not in ("gate", "audit"):
        raise ValueError("mode must be 'gate' or 'audit'")
    if mode == "gate" and governed_root is None:
        raise ValueError("gate mode publishes, so it needs a governed_root")
    job = job_name or f"lhgov.{mode}"
    run_id = lineage.start_run(conn, job, {"dataset": spec.dataset_id, "partition": partition_key, "mode": mode})
    runlog.register_dataset(conn, spec)
    runlog.start(conn, run_id, spec, partition_key, mode, lineage.code_version())
    report = GateReport(run_id, spec.dataset_id, partition_key, mode, "error")
    evaluation: Evaluation | None = None
    try:
        evaluation = evaluate(df, spec, ctx)
        if evaluation.blocked:
            # A blocked partition is held whole; nothing is published and no
            # row-level quarantine is recorded (dq_result keeps the counts).
            evaluation.quarantined = evaluation.quarantined.iloc[0:0]
        report.rows_in = evaluation.rows_in
        report.rows_quarantined = len(evaluation.quarantined)
        report.rows_dropped = evaluation.rows_dropped
        report.results = evaluation.results
        report.block_reasons = evaluation.block_reasons
        if evaluation.blocked:
            report.status = "blocked"
        elif mode == "gate":
            report.published_path = publish(evaluation.accepted, governed_root, spec, partition_key, run_id)
            report.rows_published = len(evaluation.accepted)
            report.status = evaluation.status
        else:
            findings = any(r.outcome in ("warned", "quarantined") for r in evaluation.results)
            report.status = "passed_with_findings" if findings else "passed"
        runlog.finish(conn, run_id, spec, partition_key, report.status, evaluation,
                      report.rows_published if mode == "gate" else None)
        source = lineage_input or _landing_name(spec)
        if spec.source_id and mode == "gate":
            lineage.add_edge(conn, run_id, f"source.{spec.source_id}", source, source_id=spec.source_id,
                             output_partition=partition_key, rows_out=evaluation.rows_in)
        if mode == "gate":
            lineage.add_edge(conn, run_id, source, spec.dataset_id, source_id=spec.source_id,
                             input_partition=partition_key, output_partition=partition_key,
                             rows_in=evaluation.rows_in, rows_out=report.rows_published)
            if report.rows_quarantined:
                lineage.add_edge(conn, run_id, source, "governance.quarantine", source_id=spec.source_id,
                                 input_partition=partition_key, rows_in=evaluation.rows_in,
                                 rows_out=report.rows_quarantined)
        lineage.finish_run(conn, run_id, report.status)
    except Exception:
        conn.rollback()
        runlog.finish(conn, run_id, spec, partition_key, "error", None, None)
        lineage.finish_run(conn, run_id, "error")
        raise
    return report


def load_references(spec: DatasetSpec, specs: dict[str, DatasetSpec], root: Path, partition_key: str) -> dict[str, pd.DataFrame]:
    refs: dict[str, pd.DataFrame] = {}
    for ref_id in spec.references:
        ref_spec = specs[ref_id]
        directory = partition_dir(root, ref_spec.path, partition_key)
        try:
            frame = read_parquet_partition(directory)
        except FileNotFoundError:
            continue
        refs[ref_id], _, _ = coerce_to_contract(frame, ref_spec)
    return refs


def gate_lakehouse_partition(conn, spec: DatasetSpec, specs: dict[str, DatasetSpec], ingest_date: dt.date,
                             raw_root: Path, governed_root: Path | None, mode: str = "gate",
                             calendar: pd.DatetimeIndex | None = None) -> GateReport:
    partition_key = partition_key_for(ingest_date)
    df = read_parquet_partition(partition_dir(raw_root, spec.path, partition_key))
    prev_rows, prev_series = runlog.previous_counts(conn, spec.dataset_id, partition_key)
    ctx = EvalContext(
        as_of=pd.Timestamp(ingest_date),
        now=pd.Timestamp.now(tz="UTC"),
        references=load_references(spec, specs, raw_root, partition_key),
        calendar=calendar,
        previous_rows=prev_rows,
        previous_series=prev_series,
    )
    return gate_frame(conn, spec, df, partition_key, ctx, governed_root=governed_root, mode=mode)


def passthrough(conn, raw_root: Path, governed_root: Path, rel_path: str, partition_key: str) -> int:
    """Copy a landing partition that has no dataset spec into the governed
    root, recording it in lineage and the run log as ungated, so the gap in
    coverage is visible rather than silent."""
    src = partition_dir(raw_root, rel_path, partition_key)
    dst = partition_dir(governed_root, rel_path, partition_key)
    if not src.exists():
        return 0
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    files = list(dst.glob("*"))
    dataset = "bronze." + Path(rel_path).name
    run_id = lineage.start_run(conn, "lhgov.passthrough", {"path": rel_path, "partition": partition_key})
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO governance.dq_run (run_id, dataset_id, partition_key, mode, started_at, finished_at,
                                              status, rule_set_hash, code_version)
               VALUES (%s, %s, %s, 'passthrough', clock_timestamp(), clock_timestamp(), 'passed', 'ungated', %s)""",
            (str(run_id), dataset, partition_key, lineage.code_version()),
        )
    conn.commit()
    lineage.add_edge(conn, run_id, "landing." + Path(rel_path).name, dataset, input_partition=partition_key,
                     output_partition=partition_key)
    lineage.finish_run(conn, run_id, "passed")
    return len(files)
