"""Reference data: seed dimensions (country, source, theme), the SCD Type 2
instrument master and the ticker map.

Validity is half-open, [valid_from, valid_to). A change effective on day d
closes the old version with valid_to = d and opens the new one with
valid_from = d, so exactly one version answers any as-of question.
"""
from __future__ import annotations

import datetime as dt
import hashlib
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

from lhgov.db import execute_values, py

INSTRUMENT_ATTRS = ("name", "instrument_type", "exchange_mic", "country_iso2", "currency", "sector")


@dataclass
class ScdSummary:
    opened: int = 0
    changed: int = 0
    closed: int = 0
    unchanged: int = 0
    corrected_same_day: int = 0
    notes: list[str] = field(default_factory=list)


def _csv(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, keep_default_na=False).replace({"": None})


def load_seeds(conn, refdata_dir: Path) -> dict[str, int]:
    countries = _csv(refdata_dir / "countries.csv")
    sources = _csv(refdata_dir / "sources.csv")
    themes = _csv(refdata_dir / "themes.csv")
    execute_values(
        conn,
        """INSERT INTO refdata.country (iso2, iso3, name, region, currency) VALUES %s
           ON CONFLICT (iso2) DO UPDATE SET iso3 = EXCLUDED.iso3, name = EXCLUDED.name,
               region = EXCLUDED.region, currency = EXCLUDED.currency""",
        [tuple(r) for r in countries[["iso2", "iso3", "name", "region", "currency"]].itertuples(index=False)],
    )
    execute_values(
        conn,
        """INSERT INTO refdata.source (source_id, name, provider, kind, licence, update_frequency, typical_latency,
                                      url, is_synthetic) VALUES %s
           ON CONFLICT (source_id) DO UPDATE SET name = EXCLUDED.name, provider = EXCLUDED.provider,
               kind = EXCLUDED.kind, licence = EXCLUDED.licence, update_frequency = EXCLUDED.update_frequency,
               typical_latency = EXCLUDED.typical_latency, url = EXCLUDED.url, is_synthetic = EXCLUDED.is_synthetic""",
        [(r.source_id, r.name, r.provider, r.kind, r.licence, r.update_frequency, r.typical_latency, r.url,
          str(r.is_synthetic).lower() == "true") for r in sources.itertuples(index=False)],
    )
    # Parents first: insert without parents, then link.
    execute_values(
        conn,
        """INSERT INTO refdata.theme (theme_id, name, description) VALUES %s
           ON CONFLICT (theme_id) DO UPDATE SET name = EXCLUDED.name, description = EXCLUDED.description""",
        [(r.theme_id, r.name, r.description) for r in themes.itertuples(index=False)],
    )
    with conn.cursor() as cur:
        for r in themes.itertuples(index=False):
            cur.execute("UPDATE refdata.theme SET parent_theme_id = %s WHERE theme_id = %s", (r.parent_theme_id, r.theme_id))
    conn.commit()
    return {"countries": len(countries), "sources": len(sources), "themes": len(themes)}


def attr_hash(values: dict) -> str:
    blob = "|".join("" if values.get(a) is None or pd.isna(values.get(a)) else str(values.get(a)) for a in INSTRUMENT_ATTRS)
    return hashlib.sha256(blob.encode()).hexdigest()[:16]


def _normalise_snapshot(snapshot: pd.DataFrame) -> pd.DataFrame:
    if "instrument_id" not in snapshot.columns:
        raise ValueError("instrument snapshot needs an instrument_id column")
    snap = snapshot.copy()
    for a in INSTRUMENT_ATTRS:
        if a not in snap.columns:
            snap[a] = None
    snap = snap[["instrument_id", *INSTRUMENT_ATTRS]].astype(object).where(snap.notna(), None)
    if snap["instrument_id"].isna().any():
        raise ValueError("instrument_id may not be null")
    if snap["instrument_id"].duplicated().any():
        dupes = snap.loc[snap["instrument_id"].duplicated(), "instrument_id"].tolist()[:5]
        raise ValueError(f"instrument snapshot repeats ids: {dupes}")
    snap["attr_hash"] = [attr_hash(r) for r in snap.to_dict("records")]
    return snap


def apply_instrument_snapshot(conn, snapshot: pd.DataFrame, as_of: dt.date, source_id: str | None = None,
                              full_snapshot: bool = False) -> ScdSummary:
    """Merge a dated snapshot into the SCD-2 instrument master.

    New ids open a version; changed attributes close the current version and
    open a new one; unchanged ids are left alone, so re-applying a snapshot is
    a no-op. Ids missing from the snapshot are closed only when
    full_snapshot=True: absence from a partial file is not evidence of a
    delisting. A snapshot older than the current version is refused, because
    inserting history in the middle needs a rebuild, not a merge."""
    snap = _normalise_snapshot(snapshot)
    summary = ScdSummary()
    with conn.cursor() as cur:
        cur.execute("SELECT instrument_id, attr_hash, valid_from FROM refdata.instrument WHERE is_current")
        current = {iid: (h, vf) for iid, h, vf in cur.fetchall()}
        stale = [iid for iid in snap["instrument_id"] if iid in current and current[iid][1] > as_of]
        if stale:
            raise ValueError(f"snapshot as_of {as_of} is older than the current version of {stale[:5]}; "
                             "back-dated history needs a rebuild")
        inserts = []
        for rec in snap.to_dict("records"):
            iid = rec["instrument_id"]
            values = tuple(py(rec[a]) for a in INSTRUMENT_ATTRS)
            if iid not in current:
                inserts.append((iid, *values, rec["attr_hash"], as_of, None, True, source_id))
                summary.opened += 1
                continue
            old_hash, old_from = current[iid]
            if old_hash == rec["attr_hash"]:
                summary.unchanged += 1
            elif old_from == as_of:
                cur.execute(
                    f"""UPDATE refdata.instrument SET {", ".join(f"{a} = %s" for a in INSTRUMENT_ATTRS)},
                            attr_hash = %s, source_id = %s
                        WHERE instrument_id = %s AND is_current""",
                    (*values, rec["attr_hash"], source_id, iid),
                )
                summary.corrected_same_day += 1
            else:
                cur.execute(
                    "UPDATE refdata.instrument SET valid_to = %s, is_current = FALSE WHERE instrument_id = %s AND is_current",
                    (as_of, iid),
                )
                inserts.append((iid, *values, rec["attr_hash"], as_of, None, True, source_id))
                summary.changed += 1
        if full_snapshot:
            gone = set(current) - set(snap["instrument_id"])
            for iid in gone:
                if current[iid][1] < as_of:
                    cur.execute(
                        "UPDATE refdata.instrument SET valid_to = %s, is_current = FALSE WHERE instrument_id = %s AND is_current",
                        (as_of, iid),
                    )
                    summary.closed += 1
    execute_values(
        conn,
        f"""INSERT INTO refdata.instrument (instrument_id, {", ".join(INSTRUMENT_ATTRS)}, attr_hash, valid_from,
                                            valid_to, is_current, source_id) VALUES %s""",
        inserts,
    )
    conn.commit()
    return summary


def apply_ticker_snapshot(conn, mapping: pd.DataFrame, as_of: dt.date, source_id: str | None = None) -> ScdSummary:
    """Merge (ticker, instrument_id) pairs effective on as_of.

    A ticker that now points at a different instrument (reuse) closes the old
    mapping; an instrument that now trades under a new ticker (rename, e.g.
    FB -> META) closes its old ticker. The exclusion constraints on
    refdata.ticker_map reject any overlap this logic might miss."""
    summary = ScdSummary()
    pairs = mapping[["ticker", "instrument_id"]].dropna().drop_duplicates()
    with conn.cursor() as cur:
        cur.execute("SELECT ticker, instrument_id, valid_from FROM refdata.ticker_map WHERE valid_to IS NULL")
        rows = cur.fetchall()
        by_ticker = {t: (i, vf) for t, i, vf in rows}
        by_instrument = {i: (t, vf) for t, i, vf in rows}

        def close(ticker: str, valid_from: dt.date) -> None:
            if valid_from >= as_of:  # opened today: a same-day correction removes it
                cur.execute("DELETE FROM refdata.ticker_map WHERE ticker = %s AND valid_from = %s", (ticker, valid_from))
                summary.corrected_same_day += 1
            else:
                cur.execute("UPDATE refdata.ticker_map SET valid_to = %s WHERE ticker = %s AND valid_to IS NULL",
                            (as_of, ticker))
                summary.closed += 1

        for ticker, iid in pairs.itertuples(index=False):
            current_for_ticker = by_ticker.get(ticker)
            if current_for_ticker and current_for_ticker[0] == iid:
                summary.unchanged += 1
                continue
            if current_for_ticker:
                close(ticker, current_for_ticker[1])
                by_instrument.pop(current_for_ticker[0], None)
            previous_ticker = by_instrument.get(iid)
            if previous_ticker:
                close(previous_ticker[0], previous_ticker[1])
                by_ticker.pop(previous_ticker[0], None)
            cur.execute(
                "INSERT INTO refdata.ticker_map (ticker, instrument_id, valid_from, source_id) VALUES (%s, %s, %s, %s)",
                (ticker, iid, as_of, source_id),
            )
            by_ticker[ticker] = (iid, as_of)
            by_instrument[iid] = (ticker, as_of)
            summary.opened += 1
    conn.commit()
    return summary


def resolve_ticker(conn, ticker: str, on: dt.date) -> str | None:
    with conn.cursor() as cur:
        cur.execute("SELECT refdata.resolve_ticker(%s, %s)", (ticker, on))
        return cur.fetchone()[0]


def instrument_as_of(conn, instrument_id: str, on: dt.date) -> dict | None:
    with conn.cursor() as cur:
        cur.execute(
            f"""SELECT instrument_id, {", ".join(INSTRUMENT_ATTRS)}, valid_from, valid_to
                FROM refdata.instrument
                WHERE instrument_id = %s AND valid_from <= %s AND (valid_to IS NULL OR %s < valid_to)""",
            (instrument_id, on, on),
        )
        row = cur.fetchone()
        if row is None:
            return None
        return dict(zip([d[0] for d in cur.description], row))


def tag_themes(conn, tags: pd.DataFrame) -> int:
    """tags: instrument_id, theme_id, valid_from, note. Re-tagging is idempotent."""
    values = [(r.instrument_id, r.theme_id, pd.Timestamp(r.valid_from).date(), getattr(r, "note", None))
              for r in tags.itertuples(index=False)]
    execute_values(
        conn,
        """INSERT INTO refdata.instrument_theme (instrument_id, theme_id, valid_from, note) VALUES %s
           ON CONFLICT (instrument_id, theme_id, valid_from) DO UPDATE SET note = EXCLUDED.note""",
        values,
    )
    conn.commit()
    return len(values)


def sync_from_lakehouse(conn, as_of: dt.date) -> tuple[ScdSummary, ScdSummary, list[str]]:
    """Build the instrument master and ticker map from marketdata-lakehouse's
    current dim_security rows. The FIGI is the instrument id; a security
    without one gets a provisional 'MDL:<ticker>' id, returned so it can be
    fixed upstream rather than silently keyed on a ticker."""
    with conn.cursor() as cur:
        cur.execute("SELECT ticker, company_name, gics_sector, figi FROM public.dim_security WHERE is_current")
        rows = cur.fetchall()
    frame = pd.DataFrame(rows, columns=["ticker", "company_name", "gics_sector", "figi"])
    provisional = frame.loc[frame["figi"].isna(), "ticker"].tolist()
    frame["instrument_id"] = frame["figi"].where(frame["figi"].notna(), "MDL:" + frame["ticker"])
    snapshot = pd.DataFrame({
        "instrument_id": frame["instrument_id"],
        "name": frame["company_name"],
        "instrument_type": "Common Stock",
        "currency": "USD",
        "sector": frame["gics_sector"],
    })
    inst = apply_instrument_snapshot(conn, snapshot, as_of, source_id="marketdata_lakehouse")
    tick = apply_ticker_snapshot(conn, frame[["ticker", "instrument_id"]], as_of, source_id="marketdata_lakehouse")
    return inst, tick, provisional
