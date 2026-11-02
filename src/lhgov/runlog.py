"""Writes gate results to governance.dq_run, dq_result and quarantine, and
manages the quarantine lifecycle (open -> released / discarded)."""
from __future__ import annotations

import datetime as dt
import json
import uuid

import pandas as pd

from lhgov.db import Json, execute_values
from lhgov.rules.engine import Evaluation
from lhgov.rules.spec import DatasetSpec

SUCCESS_STATUSES = ("published", "published_with_quarantine", "passed", "passed_with_findings")


def register_dataset(conn, spec: DatasetSpec) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO governance.dataset (dataset_id, layer, source_id, primary_key, contract, rule_set_hash)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (dataset_id) DO UPDATE SET layer = EXCLUDED.layer, source_id = EXCLUDED.source_id,
                   primary_key = EXCLUDED.primary_key, contract = EXCLUDED.contract,
                   rule_set_hash = EXCLUDED.rule_set_hash""",
            (spec.dataset_id, spec.layer, spec.source_id, list(spec.primary_key), Json(spec.contract),
             spec.rule_set_hash()),
        )
    conn.commit()


def previous_counts(conn, dataset_id: str, partition_key: str) -> tuple[int | None, int | None]:
    """Row and series counts of the last successful run on an earlier partition."""
    with conn.cursor() as cur:
        cur.execute(
            """SELECT rows_in, series_in FROM governance.dq_run
               WHERE dataset_id = %s AND partition_key < %s AND status = ANY(%s)
               ORDER BY partition_key DESC, finished_at DESC LIMIT 1""",
            (dataset_id, partition_key, list(SUCCESS_STATUSES)),
        )
        row = cur.fetchone()
    return (row[0], row[1]) if row else (None, None)


def start(conn, run_id: uuid.UUID, spec: DatasetSpec, partition_key: str, mode: str, code_version: str) -> dt.datetime:
    started = dt.datetime.now(dt.timezone.utc)
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO governance.dq_run (run_id, dataset_id, partition_key, mode, started_at, status,
                                              rule_set_hash, code_version)
               VALUES (%s, %s, %s, %s, %s, 'running', %s, %s)""",
            (str(run_id), spec.dataset_id, partition_key, mode, started, spec.rule_set_hash(), code_version),
        )
    conn.commit()
    return started


def _payloads(frame: pd.DataFrame) -> list[dict]:
    clean = frame.drop(columns=[c for c in frame.columns if c.startswith("__")])
    return json.loads(clean.to_json(orient="records", date_format="iso", default_handler=str))


def finish(conn, run_id: uuid.UUID, spec: DatasetSpec, partition_key: str, status: str,
           evaluation: Evaluation | None, rows_published: int | None) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """UPDATE governance.dq_run
               SET finished_at = clock_timestamp(), status = %s, rows_in = %s, rows_published = %s,
                   rows_quarantined = %s, rows_dropped = %s, series_in = %s, block_reasons = %s
               WHERE run_id = %s""",
            (status,
             evaluation.rows_in if evaluation else None,
             rows_published,
             len(evaluation.quarantined) if evaluation else None,
             evaluation.rows_dropped if evaluation else None,
             evaluation.series_in if evaluation else None,
             evaluation.block_reasons if evaluation else None,
             str(run_id)),
        )
    if evaluation is not None:
        execute_values(
            conn,
            """INSERT INTO governance.dq_result (run_id, rule_id, kind, severity, rows_checked, rows_failed,
                                                 pass_rate, outcome, detail, findings) VALUES %s""",
            [(str(run_id), r.rule_id, r.kind, r.severity, r.rows_checked, r.rows_failed, round(r.pass_rate, 6),
              r.outcome, r.detail or None, Json(r.findings) if r.findings else None) for r in evaluation.results],
        )
        q = evaluation.quarantined
        if len(q):
            execute_values(
                conn,
                """INSERT INTO governance.quarantine (run_id, dataset_id, partition_key, row_key, rule_ids, payload)
                   VALUES %s""",
                [(str(run_id), spec.dataset_id, partition_key, key, list(rules), Json(payload))
                 for key, rules, payload in zip(q["__row_key"], q["__rule_ids"], _payloads(q))],
            )
    conn.commit()


def list_quarantine(conn, dataset_id: str | None = None, status: str = "open", limit: int = 50) -> pd.DataFrame:
    sql = """SELECT quarantine_id, dataset_id, partition_key, row_key, rule_ids, status, quarantined_at
             FROM governance.quarantine WHERE status = %s"""
    params: list = [status]
    if dataset_id:
        sql += " AND dataset_id = %s"
        params.append(dataset_id)
    sql += " ORDER BY quarantine_id LIMIT %s"
    params.append(limit)
    with conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def resolve(conn, quarantine_ids: list[int], status: str, note: str) -> int:
    """Mark quarantined rows released (fixed or accepted after review) or
    discarded. Released rows are exported for re-ingestion and gated again;
    release is a review decision, not a bypass of the rules."""
    if status not in ("released", "discarded"):
        raise ValueError("status must be 'released' or 'discarded'")
    if not note.strip():
        raise ValueError("a resolution note is required")
    with conn.cursor() as cur:
        cur.execute(
            """UPDATE governance.quarantine SET status = %s, resolved_at = clock_timestamp(), resolution_note = %s
               WHERE quarantine_id = ANY(%s) AND status = 'open'""",
            (status, note, quarantine_ids),
        )
        n = cur.rowcount
    conn.commit()
    return n


def released_payloads(conn, dataset_id: str) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT payload FROM governance.quarantine WHERE dataset_id = %s AND status = 'released' ORDER BY quarantine_id",
            (dataset_id,),
        )
        return pd.DataFrame([r[0] for r in cur.fetchall()])
