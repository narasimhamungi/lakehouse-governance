"""Synthetic broker-style quote feed.

SYNTHETIC DATA. This module uses no vendor data and no vendor format
specification. It imitates the general shape of an interdealer broker's
quote stream (a header with venue, sequence number and send time; a body
with an instrument block, bid and ask blocks and a quote condition) so the
same adapter pattern used for the lakehouse's real sources can be shown on
a rates feed: land raw messages, normalise them, gate them, publish them.

Instruments are four synthetic US Treasury benchmarks. Yields follow a small
random walk; prices come from the yields with standard semi-annual bond
pricing, so bid/ask prices and yields stay mutually consistent.
"""
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from lhgov.db import execute_values, rows

VENUE = "SYNBRK"
INSTRUMENTS = (
    # id, tenor, years to maturity, coupon (%), starting mid yield (%)
    ("SYN-UST-2Y", "2Y", 2, 3.875, 3.95),
    ("SYN-UST-5Y", "5Y", 5, 3.750, 3.85),
    ("SYN-UST-10Y", "10Y", 10, 4.125, 4.10),
    ("SYN-UST-30Y", "30Y", 30, 4.500, 4.55),
)
CONDITIONS = {"F": "firm", "I": "indicative"}
QUOTE_COLUMNS = ["msg_id", "venue", "seq_no", "instrument_id", "tenor", "quote_ts", "bid_px", "ask_px", "mid_px",
                 "bid_yld", "ask_yld", "bid_size", "ask_size", "condition"]


def bond_price(coupon_pct: float, yield_pct: float, years: float) -> float:
    """Clean price per 100 face of a semi-annual bond on a coupon date."""
    c, y, n = coupon_pct / 200.0, yield_pct / 200.0, int(round(years * 2))
    if abs(y) < 1e-12:
        return 100.0 * (1 + c * n)
    annuity = (1 - (1 + y) ** -n) / y
    return 100.0 * (c * annuity + (1 + y) ** -n)


@dataclass(frozen=True)
class SeededDefect:
    name: str
    row_key: str        # msg_id of the affected message
    expected_rule: str  # rule that must catch it
    severity: str       # severity of that rule in config/datasets/silver_broker_quotes.yml


def _message(seq: int, ts: pd.Timestamp, inst: tuple, bid_y: float, ask_y: float, bid_sz: float, ask_sz: float,
             cond: str = "F") -> dict:
    iid, tenor, years, coupon, _ = inst
    return {
        "hdr": {"msgId": f"{VENUE}-{seq:08d}", "seq": seq, "venue": VENUE,
                "sentAt": ts.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"},
        "body": {
            "instrument": {"id": iid, "tenor": tenor, "type": "GOVT"},
            # A higher yield is a lower price, so the bid (buyer) quotes the higher yield.
            "bid": {"px": round(bond_price(coupon, bid_y, years), 6), "yld": round(bid_y, 5), "sz": bid_sz},
            "ask": {"px": round(bond_price(coupon, ask_y, years), 6), "yld": round(ask_y, 5), "sz": ask_sz},
            "cond": cond,
        },
    }


def generate_feed(start: pd.Timestamp, ticks_per_instrument: int = 120, interval_seconds: int = 30,
                  seed: int = 7, with_defects: bool = True) -> tuple[list[dict], list[SeededDefect]]:
    """Messages in send order plus the list of defects seeded into them."""
    rng = np.random.default_rng(seed)
    start = pd.Timestamp(start).tz_convert("UTC") if pd.Timestamp(start).tzinfo else pd.Timestamp(start, tz="UTC")
    raw: list[tuple[pd.Timestamp, tuple, float, float, float, float, str]] = []
    for k, inst in enumerate(INSTRUMENTS):
        mid = inst[4]
        for t in range(ticks_per_instrument):
            mid += rng.normal(0, 0.002)  # 0.2bp per tick
            half = 0.004 + 0.002 * k      # wider markets further out the curve
            ts = start + pd.Timedelta(seconds=t * interval_seconds + k * 3 + int(rng.integers(0, 3)))
            raw.append((ts, inst, mid + half, mid - half, float(rng.choice([5, 10, 25, 50])),
                        float(rng.choice([5, 10, 25, 50])), "F" if rng.random() > 0.1 else "I"))
    raw.sort(key=lambda r: r[0])
    messages = [_message(i + 1, *r) for i, r in enumerate(raw)]
    defects: list[SeededDefect] = []
    if not with_defects:
        return messages, defects

    def ids_for(iid: str) -> list[str]:
        return [m["hdr"]["msgId"] for m in messages if m["body"]["instrument"]["id"] == iid]

    def find(msg_id: str) -> int:
        return next(i for i, m in enumerate(messages) if m["hdr"]["msgId"] == msg_id)

    two, five, ten, thirty = (ids_for(inst[0]) for inst in INSTRUMENTS)

    def seed(name: str, msg_id: str, rule: str, severity: str = "quarantine") -> dict:
        defects.append(SeededDefect(name, msg_id, rule, severity))
        return messages[find(msg_id)]

    m = seed("crossed_quote", ten[30], "crossed_quote")
    m["body"]["bid"]["px"], m["body"]["ask"]["px"] = m["body"]["ask"]["px"] + 0.05, m["body"]["bid"]["px"]
    seed("negative_size", two[40], "size_positive")["body"]["bid"]["sz"] = -10.0
    seed("missing_bid", five[50], "bid_ask_present")["body"]["bid"]["px"] = None
    seed("yield_in_wrong_units", thirty[60], "yield_range")["body"]["ask"]["yld"] = 45.0
    seed("unknown_condition", two[70], "known_condition")["body"]["cond"] = "X"
    m = seed("future_timestamp", five[80], "future_quote")
    m["hdr"]["sentAt"] = (pd.Timestamp.now(tz="UTC") + pd.Timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    m = seed("off_market_print", ten[90], "mid_spike")  # fat finger: three points rich for one message
    m["body"]["bid"]["px"] = round(m["body"]["bid"]["px"] + 3.0, 6)
    m["body"]["ask"]["px"] = round(m["body"]["ask"]["px"] + 3.0, 6)

    original = messages[find(thirty[20])]
    dup = json.loads(json.dumps(original))  # same msgId resent with a different price
    dup["body"]["bid"]["px"] = round(dup["body"]["bid"]["px"] - 0.25, 6)
    messages.insert(find(thirty[20]) + 1, dup)
    defects.append(SeededDefect("conflicting_resend", thirty[20], "duplicate_msg", "quarantine"))

    resent = json.loads(json.dumps(messages[find(two[10])]))  # exact resend: collapsed, not quarantined
    messages.insert(find(two[10]) + 1, resent)

    stale = five[90:115]  # the 5Y quote freezes for 25 messages
    frozen = messages[find(stale[0])]["body"]
    for msg_id in stale[1:]:
        body = messages[find(msg_id)]["body"]
        body["bid"], body["ask"] = dict(frozen["bid"]), dict(frozen["ask"])
    defects.append(SeededDefect("stale_quotes", stale[-1], "stale_mid", "warn"))

    defect_ids = {d.row_key for d in defects} | set(stale)
    last_seq = max(m["hdr"]["seq"] for m in messages)
    gap = [last_seq - 10, last_seq - 9, last_seq - 8]
    assert not any(m["hdr"]["msgId"] in defect_ids for m in messages if m["hdr"]["seq"] in gap)
    messages = [m for m in messages if m["hdr"]["seq"] not in gap]
    defects.append(SeededDefect("dropped_messages", f"{VENUE}-{gap[0]:08d}", "sequence_gap", "warn"))
    return messages, defects


def write_jsonl(messages: list[dict], path: Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for m in messages:
            fh.write(json.dumps(m) + "\n")
    return path


def read_jsonl(path: Path) -> list[dict]:
    with Path(path).open(encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def normalise(messages: list[dict]) -> pd.DataFrame:
    """Flatten feed messages into the silver.broker_quotes columns. Values are
    carried as received; judging them is the gate's job, not the adapter's."""
    recs = []
    for m in messages:
        hdr, body = m.get("hdr", {}), m.get("body", {})
        inst, bid, ask = body.get("instrument", {}), body.get("bid", {}), body.get("ask", {})
        bid_px, ask_px = bid.get("px"), ask.get("px")
        recs.append({
            "msg_id": hdr.get("msgId"), "venue": hdr.get("venue"), "seq_no": hdr.get("seq"),
            "instrument_id": inst.get("id"), "tenor": inst.get("tenor"), "quote_ts": hdr.get("sentAt"),
            "bid_px": bid_px, "ask_px": ask_px,
            "mid_px": (bid_px + ask_px) / 2 if bid_px is not None and ask_px is not None else None,
            "bid_yld": bid.get("yld"), "ask_yld": ask.get("yld"),
            "bid_size": bid.get("sz"), "ask_size": ask.get("sz"),
            "condition": CONDITIONS.get(body.get("cond"), body.get("cond")),
        })
    return pd.DataFrame(recs, columns=QUOTE_COLUMNS)


def load_quotes(conn, df: pd.DataFrame, run_id: uuid.UUID) -> int:
    """Upsert published quotes into broker.quote (idempotent on msg_id)."""
    frame = df[QUOTE_COLUMNS].copy()
    frame["run_id"] = str(run_id)
    execute_values(
        conn,
        f"""INSERT INTO broker.quote ({", ".join(QUOTE_COLUMNS)}, run_id) VALUES %s
            ON CONFLICT (msg_id) DO UPDATE SET {", ".join(f"{c} = EXCLUDED.{c}" for c in QUOTE_COLUMNS if c != "msg_id")},
                run_id = EXCLUDED.run_id""",
        rows(frame, QUOTE_COLUMNS + ["run_id"]),
    )
    conn.commit()
    return len(frame)
