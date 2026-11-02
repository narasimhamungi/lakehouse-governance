"""Shared fixtures. Database tests use a real Postgres (the same reasoning as
marketdata-lakehouse's suite: constraint behaviour, SCD-2 merges and role
privileges are exactly what a mock would get wrong).

The test database defaults to lhgov_test on localhost with the lakehouse's
docker-compose credentials; override with LHGOV_TEST_DB_*. Without a
reachable database the db-marked tests are skipped, unless
LHGOV_REQUIRE_DB=1 (set in CI), in which case they fail.
"""
from __future__ import annotations

import datetime as dt
import os

import pandas as pd
import pytest

from lhgov import refdata
from lhgov.db import apply_ddl, connect, ensure_database, read_sql_file
from lhgov.rules.checks import EvalContext
from lhgov.rules.spec import parse_dataset_spec
from lhgov.settings import CONFIG_DIR, test_db_params

AS_OF = dt.date(2026, 10, 28)


def make_ctx(**kw) -> EvalContext:
    base = dict(as_of=pd.Timestamp(AS_OF), now=pd.Timestamp("2026-10-28 18:00", tz="UTC"))
    base.update(kw)
    return EvalContext(**base)


def make_spec(rules: list[dict], contract: dict | None = None, **extra):
    raw = {
        "dataset": "bronze.test_prices", "path": "bronze/test_prices",
        "primary_key": ["ticker", "date"], "series_key": ["ticker"], "date_column": "date",
        "contract": contract or {"ticker": "string", "date": "datetime", "close": "float", "adj_close": "float",
                                 "volume": "int", "split": "float"},
        "optional_columns": ["split"], "rules": rules,
    }
    raw.update(extra)
    return parse_dataset_spec(raw)


@pytest.fixture(scope="session")
def db_params():
    params = test_db_params()
    try:
        ensure_database(params)
        connect(params).close()
    except Exception as exc:  # noqa: BLE001
        if os.environ.get("LHGOV_REQUIRE_DB") == "1":
            pytest.fail(f"test database unavailable: {exc}")
        pytest.skip(f"no test database ({exc})")
    return params


def _reset(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT nspname FROM pg_namespace WHERE nspname LIKE 'ent\\_%'")
        for (schema,) in cur.fetchall():
            cur.execute(f'DROP SCHEMA "{schema}" CASCADE')
        cur.execute("DROP SCHEMA IF EXISTS governance, refdata, broker CASCADE")
        cur.execute("DROP TABLE IF EXISTS public.fact_price_daily_consensus, public.fact_macro_rate, "
                    "public.dim_security, public.dim_date CASCADE")
    conn.commit()


@pytest.fixture
def conn(db_params):
    c = connect(db_params)
    _reset(c)
    apply_ddl(c)
    with c.cursor() as cur:
        cur.execute(read_sql_file("lakehouse_gold_standin.sql"))
    c.commit()
    refdata.load_seeds(c, CONFIG_DIR / "refdata")
    yield c
    c.rollback()
    c.close()
