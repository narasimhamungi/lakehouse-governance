"""Postgres helpers: connections, DDL, and conversion of pandas/numpy values
into plain Python values that psycopg2 can adapt."""
from __future__ import annotations

import datetime as dt
import math
from importlib import resources
from typing import Any, Iterable

import numpy as np
import pandas as pd
import psycopg2
import psycopg2.extras

from lhgov.settings import DbParams, db_params

DDL_FILES = ("governance.sql", "refdata.sql", "broker.sql")


def connect(params: DbParams | None = None):
    p = params or db_params()
    return psycopg2.connect(host=p.host, port=p.port, dbname=p.dbname, user=p.user, password=p.password)


def ensure_database(params: DbParams) -> None:
    """Create `params.dbname` if it does not exist (used by the demo only)."""
    admin = connect(params.with_db("postgres"))
    admin.autocommit = True
    try:
        with admin.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (params.dbname,))
            if cur.fetchone() is None:
                cur.execute(f'CREATE DATABASE "{params.dbname}"')
    finally:
        admin.close()


def read_sql_file(name: str) -> str:
    return resources.files("lhgov.sql").joinpath(name).read_text(encoding="utf-8")


def apply_ddl(conn, files: Iterable[str] = DDL_FILES) -> None:
    """Idempotent: every statement is CREATE ... IF NOT EXISTS or CREATE OR REPLACE."""
    with conn.cursor() as cur:
        for name in files:
            cur.execute(read_sql_file(name))
    conn.commit()


def py(value: Any) -> Any:
    """Convert numpy/pandas scalars to values psycopg2 adapts natively."""
    if value is None or value is pd.NaT:  # NaT subclasses datetime: test it before the datetime branch below
        return None
    if isinstance(value, (np.integer,)):
        return int(value)
    if isinstance(value, (np.floating, float)):
        f = float(value)
        return None if math.isnan(f) else f
    if isinstance(value, (np.bool_,)):
        return bool(value)
    if isinstance(value, pd.Timestamp):
        return None if pd.isna(value) else value.to_pydatetime()
    if isinstance(value, (dt.datetime, dt.date, str, int, bool)):
        return value
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return value


def rows(df: pd.DataFrame, columns: list[str]) -> list[tuple]:
    return [tuple(py(v) for v in record) for record in df[columns].itertuples(index=False, name=None)]


def execute_values(conn, query: str, values: list[tuple], page_size: int = 1000) -> None:
    if not values:
        return
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, query, values, page_size=page_size)


Json = psycopg2.extras.Json
