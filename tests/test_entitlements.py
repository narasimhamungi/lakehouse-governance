import datetime as dt

import psycopg2
import pytest
import yaml

from lhgov.entitlements import EntitlementDenied, Gateway, PolicyError
from lhgov.entitlements.gateway import Filter
from lhgov.entitlements.policy import apply_policy, compile_policy, load_policy, parse_policy
from lhgov.settings import CONFIG_DIR

pytestmark = pytest.mark.db
POLICY_PATH = CONFIG_DIR / "entitlements.yml"


def seed_gold(conn):
    """Two tickers in two sectors, priced yesterday and today, plus broker quotes
    one minute and one hour old."""
    today, yesterday = dt.date.today(), dt.date.today() - dt.timedelta(days=1)
    with conn.cursor() as cur:
        for d in (yesterday, today):
            cur.execute("""INSERT INTO public.dim_date VALUES (%s, %s, %s, 1, %s, 'm', %s, 0, 'd', true, true)""",
                        (int(d.strftime("%Y%m%d")), d, d.year, d.month, d.day))
        cur.execute("""INSERT INTO public.dim_security (ticker, company_name, gics_sector, figi, effective_from)
                       VALUES ('TECH', 'Tech Co', 'Information Technology', 'F1', %s),
                              ('BANK', 'Bank Co', 'Financials', 'F2', %s) RETURNING security_key""", (yesterday, yesterday))
        for d in (yesterday, today):
            for key in (1, 2):
                cur.execute("""INSERT INTO public.fact_price_daily_consensus VALUES (%s, %s, 100, 'yfinance',
                               ARRAY['yfinance'], NULL, 'single_source')""", (key, int(d.strftime("%Y%m%d"))))
        cur.execute("""INSERT INTO broker.quote (msg_id, venue, seq_no, instrument_id, quote_ts, bid_px, ask_px, mid_px)
                       VALUES ('m1', 'V', 1, 'SYN-UST-10Y', now() - interval '1 minute', 99, 99.1, 99.05),
                              ('m2', 'V', 2, 'SYN-UST-10Y', now() - interval '1 hour', 98, 98.1, 98.05)""")
    conn.commit()


@pytest.fixture
def gw(conn):
    seed_gold(conn)
    policy = load_policy(POLICY_PATH)
    apply_policy(conn, policy)
    return Gateway(conn, policy)


def audit(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT principal, decision, reason FROM governance.access_audit ORDER BY audit_id")
        return cur.fetchall()


def test_allowed_read_returns_only_licensed_columns(gw):
    frame = gw.read("bob@rates", "refdata.instruments")
    assert list(frame.columns) == ["instrument_id", "name", "instrument_type", "currency"]


def test_row_filters_apply_sector_and_t_plus_one(gw):
    full = gw.read("alice@research", "gold.prices")
    assert len(full) == 4
    client = gw.read("client-tech-001", "gold.prices")
    assert set(client["ticker"]) == {"TECH"}
    assert client["date"].max() == dt.date.today() - dt.timedelta(days=1)
    assert list(client.columns) == ["date", "ticker", "adj_close"]


def test_delayed_licence_hides_recent_quotes(gw):
    assert len(gw.read("bob@rates", "silver.broker_quotes")) == 2
    delayed = gw.read("carol@delayed", "silver.broker_quotes")
    assert delayed["mid_px"].astype(float).tolist() == [98.05]
    assert list(delayed.columns) == ["quote_ts", "instrument_id", "tenor", "mid_px"]


def test_prices_read_only_the_current_security_key(conn, gw):
    """An SCD-2 change leaves an older load of the same dates under the superseded key."""
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO public.dim_security (ticker, company_name, gics_sector, figi, effective_from,
                       effective_to, is_current) VALUES ('TECH', 'Tech Co', 'Information Technology', 'F1',
                       '2020-01-01', '2020-12-31', false) RETURNING security_key""")
        stale = cur.fetchone()[0]
        cur.execute("""INSERT INTO public.fact_price_daily_consensus
                       SELECT %s, date_key, 93, 'yfinance', ARRAY['yfinance'], NULL, 'single_source'
                       FROM public.dim_date""", (stale,))
    conn.commit()
    prices = gw.read("alice@research", "gold.prices")
    assert len(prices) == 4 and (prices["adj_close"] == 100).all()


@pytest.mark.parametrize("principal, dataset, kwargs, reason", [
    ("client-tech-001", "gold.macro_rates", {}, "no grant"),
    ("client-tech-001", "gold.prices", {"columns": ["ticker", "gics_sector"]}, "not licensed"),
    ("client-tech-001", "gold.prices", {"filters": [Filter("gics_sector", "=", "Financials")]}, "unlicensed column"),
    ("mallory", "gold.prices", {}, "unknown or inactive"),
])
def test_unauthorised_reads_are_denied_and_audited(conn, gw, principal, dataset, kwargs, reason):
    with pytest.raises(EntitlementDenied, match=reason):
        gw.read(principal, dataset, **kwargs)
    assert audit(conn)[-1][:2] == (principal, "denied")


def test_database_enforces_the_policy_without_the_gateway_checks(conn, gw):
    with pytest.raises(EntitlementDenied, match="permission denied"):
        gw.execute_as("carol@delayed", "SELECT * FROM broker.quote")
    with pytest.raises(EntitlementDenied, match="permission denied"):
        gw.execute_as("carol@delayed", "SELECT * FROM ent_rates_desk.silver_broker_quotes")
    with pytest.raises(EntitlementDenied, match="permission denied"):
        gw.execute_as("client-tech-001", "SELECT * FROM public.fact_price_daily_consensus")
    rows = gw.execute_as("carol@delayed", "SELECT count(*) FROM ent_research_delayed.silver_broker_quotes")
    assert rows == [(1,)]
    assert [d for _, d, _ in audit(conn)] == ["denied", "denied", "denied", "allowed"]


def test_audit_log_is_append_only(conn, gw):
    gw.read("alice@research", "gold.prices")
    with pytest.raises(psycopg2.errors.RaiseException, match="append-only"):
        with conn.cursor() as cur:
            cur.execute("DELETE FROM governance.access_audit")
    conn.rollback()


def test_removing_a_grant_removes_the_view(conn, gw):
    raw = yaml.safe_load(POLICY_PATH.read_text(encoding="utf-8"))
    del raw["roles"]["rates_desk"]["grants"]["refdata.instruments"]
    policy = parse_policy(raw)
    apply_policy(conn, policy)
    gw = Gateway(conn, policy)
    with pytest.raises(EntitlementDenied, match="no grant"):
        gw.read("bob@rates", "refdata.instruments")
    with pytest.raises(EntitlementDenied, match="does not exist|permission denied"):
        gw.execute_as("bob@rates", "SELECT * FROM ent_rates_desk.refdata_instruments")


def test_catalog_mirrors_the_policy(conn, gw):
    with conn.cursor() as cur:
        cur.execute("SELECT row_filter FROM governance.ent_policy WHERE role_name = 'client_tech_fund'")
        (filt,) = cur.fetchone()
    assert "Information Technology" in filt and "-1 day" in filt


@pytest.mark.parametrize("mutate, message", [
    (lambda r: r["roles"]["rates_desk"]["grants"].update({"gold.unknown": {"columns": "all"}}), "unknown dataset"),
    (lambda r: r["roles"]["rates_desk"]["grants"]["refdata.instruments"].update({"columns": ["secret"]}), "unknown columns"),
    (lambda r: r["roles"]["client_tech_fund"]["grants"]["gold.prices"]["row_filter"].append(
        {"column": "date", "op": "<=", "relative": "yesterday"}), "relative"),
    (lambda r: r["roles"]["client_tech_fund"]["grants"]["gold.prices"]["row_filter"].append(
        {"column": "date", "op": "~", "value": 1}), "unknown op"),
    (lambda r: r["principals"].update({"eve": "nobody"}), "unknown role"),
    (lambda r: r["roles"].update({"Bad Name": {"grants": {}}}), "lower case"),
])
def test_policy_validation(mutate, message):
    raw = yaml.safe_load(POLICY_PATH.read_text(encoding="utf-8"))
    mutate(raw)
    with pytest.raises(PolicyError, match=message):
        parse_policy(raw)


def test_compiled_views_are_security_barrier(conn):
    stmts = [s.as_string(conn) for s in compile_policy(load_policy(POLICY_PATH))]
    views = [s for s in stmts if s.startswith("CREATE VIEW")]
    assert views and all("security_barrier = true" in s for s in views)
