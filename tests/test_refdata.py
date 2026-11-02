import datetime as dt

import pandas as pd
import psycopg2
import pytest

from lhgov import refdata

pytestmark = pytest.mark.db
D1, D2, D3 = dt.date(2026, 1, 5), dt.date(2026, 3, 2), dt.date(2026, 6, 1)


def snap(**over):
    base = {"instrument_id": ["FIGI_A", "FIGI_B"], "name": ["Alpha Inc", "Beta Corp"], "sector": ["Tech", "Health"],
            "country_iso2": ["US", "IE"], "currency": ["USD", "USD"]}
    base.update(over)
    return pd.DataFrame(base)


def versions(conn, iid):
    with conn.cursor() as cur:
        cur.execute("SELECT sector, valid_from, valid_to, is_current FROM refdata.instrument WHERE instrument_id = %s "
                    "ORDER BY valid_from", (iid,))
        return cur.fetchall()


def test_seeds_loaded(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM refdata.country")
        assert cur.fetchone()[0] == 20
        cur.execute("SELECT parent_theme_id FROM refdata.theme WHERE theme_id = 'ai_compute'")
        assert cur.fetchone()[0] == "technology"
        cur.execute("SELECT is_synthetic FROM refdata.source WHERE source_id = 'synthetic_broker'")
        assert cur.fetchone()[0] is True


def test_scd2_opens_changes_and_is_idempotent(conn):
    first = refdata.apply_instrument_snapshot(conn, snap(), D1)
    assert (first.opened, first.changed) == (2, 0)
    again = refdata.apply_instrument_snapshot(conn, snap(), D1)
    assert (again.opened, again.unchanged) == (0, 2)
    change = refdata.apply_instrument_snapshot(conn, snap(sector=["Tech", "Industrials"]), D2)
    assert (change.changed, change.unchanged) == (1, 1)
    assert versions(conn, "FIGI_B") == [("Health", D1, D2, False), ("Industrials", D2, None, True)]
    assert refdata.instrument_as_of(conn, "FIGI_B", D2 - dt.timedelta(days=1))["sector"] == "Health"
    assert refdata.instrument_as_of(conn, "FIGI_B", D2)["sector"] == "Industrials"


def test_same_day_change_is_a_correction_not_a_new_version(conn):
    refdata.apply_instrument_snapshot(conn, snap(), D1)
    out = refdata.apply_instrument_snapshot(conn, snap(name=["Alpha Inc.", "Beta Corp"]), D1)
    assert out.corrected_same_day == 1 and len(versions(conn, "FIGI_A")) == 1


def test_backdated_snapshot_is_refused(conn):
    refdata.apply_instrument_snapshot(conn, snap(), D2)
    with pytest.raises(ValueError, match="older than the current version"):
        refdata.apply_instrument_snapshot(conn, snap(sector=["X", "Y"]), D1)


def test_partial_snapshot_does_not_close_missing_ids_but_full_one_does(conn):
    refdata.apply_instrument_snapshot(conn, snap(), D1)
    partial = refdata.apply_instrument_snapshot(conn, snap().iloc[[0]], D2)
    assert partial.closed == 0 and versions(conn, "FIGI_B")[-1][3] is True
    full = refdata.apply_instrument_snapshot(conn, snap().iloc[[0]], D3, full_snapshot=True)
    assert full.closed == 1 and versions(conn, "FIGI_B")[-1][2] == D3


def test_ticker_rename_and_reuse(conn):
    refdata.apply_ticker_snapshot(conn, pd.DataFrame({"ticker": ["FB", "XYZ"], "instrument_id": ["FIGI_META", "FIGI_OLD"]}), D1)
    renamed = refdata.apply_ticker_snapshot(conn, pd.DataFrame({"ticker": ["META"], "instrument_id": ["FIGI_META"]}), D2)
    assert (renamed.opened, renamed.closed) == (1, 1)
    assert refdata.resolve_ticker(conn, "FB", D1) == "FIGI_META"
    assert refdata.resolve_ticker(conn, "FB", D2) is None
    assert refdata.resolve_ticker(conn, "META", D2) == "FIGI_META"
    reused = refdata.apply_ticker_snapshot(conn, pd.DataFrame({"ticker": ["XYZ"], "instrument_id": ["FIGI_NEW"]}), D3)
    assert reused.closed == 1
    assert refdata.resolve_ticker(conn, "XYZ", D2) == "FIGI_OLD"
    assert refdata.resolve_ticker(conn, "XYZ", D3) == "FIGI_NEW"


def test_exclusion_constraint_rejects_overlapping_ticker_validity(conn):
    refdata.apply_ticker_snapshot(conn, pd.DataFrame({"ticker": ["ABC"], "instrument_id": ["FIGI_1"]}), D1)
    with pytest.raises(psycopg2.errors.ExclusionViolation):
        with conn.cursor() as cur:
            cur.execute("INSERT INTO refdata.ticker_map (ticker, instrument_id, valid_from) VALUES ('ABC', 'FIGI_2', %s)", (D2,))
    conn.rollback()


def test_sync_from_lakehouse_keys_on_figi_and_flags_missing_ones(conn):
    with conn.cursor() as cur:
        cur.execute("""INSERT INTO public.dim_security (ticker, company_name, gics_sector, figi, effective_from)
                       VALUES ('AAA', 'A Co', 'Energy', 'BBG000000AAA', %s), ('BBB', 'B Co', 'Utilities', NULL, %s)""", (D1, D1))
    conn.commit()
    inst, tick, provisional = refdata.sync_from_lakehouse(conn, D1)
    assert inst.opened == 2 and tick.opened == 2 and provisional == ["BBB"]
    assert refdata.resolve_ticker(conn, "BBB", D1) == "MDL:BBB"


def test_theme_tags_are_idempotent(conn):
    tags = pd.DataFrame([{"instrument_id": "FIGI_A", "theme_id": "cybersecurity", "valid_from": D1, "note": "x"}])
    refdata.tag_themes(conn, tags)
    refdata.tag_themes(conn, tags)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM refdata.instrument_theme")
        assert cur.fetchone()[0] == 1
