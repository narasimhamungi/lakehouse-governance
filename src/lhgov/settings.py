"""Configuration, read from the environment (and a local .env).

The database variables reuse marketdata-lakehouse's names (MDL_DB_*), so one
.env file serves both repos and the governance schema sits in the same
Postgres database as the gold layer it governs.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(override=True)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
# Shipped inside the package so the defaults exist however lhgov is installed;
# LHGOV_CONFIG_DIR points at another directory with the same layout.
CONFIG_DIR = Path(os.environ.get("LHGOV_CONFIG_DIR", Path(__file__).resolve().parent / "config"))
OUTPUT_DIR = Path(os.environ.get("LHGOV_OUTPUT_DIR", PROJECT_ROOT / "outputs"))
DOCS_DIR = PROJECT_ROOT / "docs"


@dataclass(frozen=True)
class DbParams:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    def with_db(self, dbname: str) -> "DbParams":
        return DbParams(self.host, self.port, dbname, self.user, self.password)


def db_params() -> DbParams:
    """The governed database: marketdata-lakehouse's gold database by default."""
    return DbParams(
        host=os.environ.get("MDL_DB_HOST", "localhost"),
        port=int(os.environ.get("MDL_DB_PORT", "5432")),
        dbname=os.environ.get("MDL_DB_NAME", "marketdata_lakehouse"),
        user=os.environ.get("MDL_DB_USER", "mdl"),
        password=os.environ.get("MDL_DB_PASSWORD", "mdl_local_dev"),
    )


def demo_db_params() -> DbParams:
    """A separate database for `lhgov demo`, so the demo's stand-in gold
    tables can never be written into the real lakehouse database."""
    return db_params().with_db(os.environ.get("LHGOV_DEMO_DB", "lhgov_demo"))


def test_db_params() -> DbParams:
    return DbParams(
        host=os.environ.get("LHGOV_TEST_DB_HOST", "localhost"),
        port=int(os.environ.get("LHGOV_TEST_DB_PORT", "5432")),
        dbname=os.environ.get("LHGOV_TEST_DB_NAME", "lhgov_test"),
        user=os.environ.get("LHGOV_TEST_DB_USER", "mdl"),
        password=os.environ.get("LHGOV_TEST_DB_PASSWORD", "mdl_local_dev"),
    )


def lakehouse_data_root() -> Path | None:
    value = os.environ.get("LHGOV_RAW_ROOT")
    return Path(value) if value else None


def governed_data_root() -> Path:
    return Path(os.environ.get("LHGOV_GOVERNED_ROOT", PROJECT_ROOT / "data" / "governed"))
