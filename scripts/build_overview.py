"""Build the one-page overview (docs/overview.pdf and docs/overview.png).

The demo figures are read from outputs/demo/demo_summary.json (run `lhgov demo` first).
The first-run figures come from the gate run on marketdata-lakehouse described in the README;
that data is not in this repo, so they are quoted here rather than recomputed.
"""

from __future__ import annotations

import json
import re
import textwrap
from collections import Counter
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DEMO, DOCS = ROOT / "outputs" / "demo" / "demo_summary.json", ROOT / "docs"
REPO_URL = "github.com/narasimhamungi/lakehouse-governance"

INK, INK2, GRID = "#191919", "#666666", "#e7e7e7"
FILL, EDGE = "#eef5fd", "#b6d5f8"
STATUS = {"published": ("#0aac23", "Published"), "published_with_quarantine": ("#fbb315", "Published, rows held"),
          "blocked": ("#dc3c3d", "Blocked")}
W, H = 210, 297

# First gate run on marketdata-lakehouse, ingest_date=2026-10-27 (README, "First run on the lakehouse").
FIRST_RUN = [
    "582 future-dated rows held back (498 yfinance, 82 Tiingo, 2 FRED). They exposed a real bug in the "
    "lakehouse: each ingest fetched up to the day it ran, not up to the partition's own date. The fix went "
    "into marketdata-lakehouse.",
    "3 one-day spikes (PCG in October 2019, OKE and HIG in March 2020) checked against market reports, found "
    "to be real moves and recorded as reviewed exceptions instead of quarantined every day.",
    "1,521 LEN rows flagged as an unadjusted split turned out to be the Millrose spin-off. The rule now leaves "
    "events that small unjudged and says so.",
]
BLIND_SPOTS = ("Not caught: a plausible wrong value inside every band, an error both vendors share, a day every "
               "series misses, a ticker mapped to the wrong instrument, and a unit change inside a valid type.")

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 7.5, "text.color": INK})


def box(fig, x, y, w, h):
    ax = fig.add_axes([x / W, 1 - (y + h) / H, w / W, h / H])
    ax.set_xlim(0, w)
    ax.set_ylim(h, 0)
    ax.axis("off")  # millimetres, y down
    return ax


def node(ax, x, y, w, h, text, fc=FILL, ec=EDGE, size=6.8, weight="normal"):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0,rounding_size=1.2", fc=fc, ec=ec, lw=0.6))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=size, linespacing=1.25, weight=weight)


def arrow(ax, a, b, dashed=False):
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle="-|>", mutation_scale=7, color=INK2, lw=0.7,
                                 linestyle="--" if dashed else "-", shrinkA=0, shrinkB=0))


def text_block(fig, x, y, paras, width, size=7.4, gap=1.0, bullet=True):
    lh = size * 0.3528 * 1.38
    for p in paras:
        for i, line in enumerate(textwrap.wrap(p, width)):
            fig.text(x / W, 1 - y / H, (("•  " if i == 0 else "    ") if bullet else "") + line,
                     fontsize=size, va="top", color=INK)
            y += lh
        y += gap
    return y


def chip(ax, x, y, status):
    color, label = STATUS[status]
    ax.add_patch(FancyBboxPatch((x, y - 1.5), 2.4, 3.0, boxstyle="round,pad=0,rounding_size=0.6", fc=color, lw=0))
    ax.text(x + 3.6, y, label, va="center", fontsize=6.4)


def block_reason(raw: str) -> str:
    if raw.startswith("schema_contract"):
        return "missing " + raw.split("missing", 1)[1].strip(" []'")
    rate = re.search(r"([0-9.]+)% exceeds", raw)
    return f"{float(rate.group(1)):.0f}% of rows failed" if rate else raw.split(":")[0]


def build() -> None:
    d = json.loads(DEMO.read_text())
    if not d.get("synthetic"):
        raise SystemExit("expected the synthetic demo summary")
    catches = d["catches"]
    kinds = Counter((c["dataset"], c["defect"].split(" (")[0]) for c in catches)
    caught_kinds = {k for k in kinds if all(c["caught"] for c in catches
                                            if (c["dataset"], c["defect"].split(" (")[0]) == k)}
    gates = d["gates"]
    blocked = [g for g in gates if g["status"] == "blocked"]
    checks = d["entitlement_checks"]
    allowed = sum(c["decision"] == "allowed" for c in checks)
    denied = len(checks) - allowed

    fig = plt.figure(figsize=(W / 25.4, H / 25.4))
    M = 14
    fig.text(M / W, 1 - 13 / H, "Data-quality gates and access control for a market-data lakehouse",
             fontsize=13.5, weight="bold", va="top")
    fig.text(M / W, 1 - 21 / H, "Sits between ingestion and the silver/gold build of marketdata-lakehouse. "
             "Decides which rows go downstream, records why,\nand controls who can read the result, down to "
             "the column and row, even when someone bypasses the app and queries Postgres.",
             fontsize=8, color=INK2, va="top", linespacing=1.35)

    # architecture
    a = box(fig, M, 33, W - 2 * M, 62)
    node(a, 0, 6, 30, 22, "Landing partitions\nyfinance, Tiingo,\nFRED, OpenFIGI,\nbroker quote feed")
    node(a, 40, 6, 36, 22, "Rules engine\n18 rule kinds in YAML\nwarn / quarantine / fail\ntime-series checks",
         fc="#dbeafc", weight="bold")
    node(a, 88, 0, 34, 9, "Publish accepted rows", fc="#e6f6e8", ec="#9fd8a8")
    node(a, 88, 12.5, 34, 9, "Quarantine: row + reason", fc="#fff4d6", ec="#f5d27a")
    node(a, 88, 25, 34, 9, "Block whole partition", fc="#fde4e4", ec="#f0a3a3")
    node(a, 134, 6, 48, 22, "Silver / gold build\n(Postgres star schema,\nin marketdata-lakehouse)", fc="#f4f4f4",
         ec="#c2c2c2")
    arrow(a, (30, 17), (40, 17))
    for yy in (4.5, 17, 29.5):
        arrow(a, (76, 17), (88, yy))
    arrow(a, (122, 4.5), (134, 12))
    node(a, 0, 40, 40, 20, "Reference data\nSCD-2 instrument master\nkeyed on FIGI; ticker\nhistory, no overlaps")
    node(a, 48, 40, 34, 20, "Lineage\nevery job writes its\ninputs, outputs and\nrow counts")
    node(a, 136, 40, 46, 20, "Entitlements\none Postgres role and one\nschema of secured views\nper role (columns + rows)")
    node(a, 90, 40, 38, 20, "Gateway\nruns each read under\nthe role, audits every\nallowed or denied read")
    arrow(a, (159, 28), (159, 40))
    arrow(a, (136, 50), (128, 50))

    # headline numbers
    tiles = [(f"{len(caught_kinds)} of {len(kinds)}", f"kinds of seeded defect caught\n({len(catches)} rows or events in all)"),
             (f"{len(blocked)}", "partitions blocked whole:\nbroken schema, 30% null closes"),
             (f"{allowed} / {denied}", "reads allowed / denied,\nevery one audited"),
             ("582", "future-dated rows held on the\nfirst real run (a lakehouse bug)")]
    tw = (W - 2 * M - 12) / 4
    for i, (v, lab) in enumerate(tiles):
        t = fig.add_axes([(M + i * (tw + 4)) / W, 1 - (100 + 19) / H, tw / W, 19 / H])
        t.axis("off")
        t.add_patch(FancyBboxPatch((0, 0), 1, 1, boxstyle="round,pad=0,rounding_size=0.05", fc="#f9f9f9", ec=GRID,
                                   lw=0.6, transform=t.transAxes))
        t.text(0.07, 0.70, v, fontsize=13, weight="bold", va="center", transform=t.transAxes)
        t.text(0.07, 0.30, lab, fontsize=6.5, color=INK2, va="center", transform=t.transAxes, linespacing=1.3)

    # gate runs table
    fig.text(M / W, 1 - 125 / H, "Gate runs in the demo (synthetic partitions)", fontsize=8.5, weight="bold", va="top")
    g = box(fig, M, 131, W - 2 * M, 6 + 6 * len(gates))
    cols = [(0, "Dataset"), (44, "Partition"), (70, "Rows in"), (88, "Published"), (104, "Held"), (126, "Outcome")]
    for x, h in cols:
        num = x in (70, 88, 104)
        g.text(x + 14 if num else x, 2, h, fontsize=6.6, color=INK2, va="center", ha="right" if num else "left")
    g.plot([0, W - 2 * M], [4.5, 4.5], color=GRID, lw=0.6)
    for i, r in enumerate(gates):
        y = 8.5 + 6 * i
        g.text(0, y, r["dataset"], fontsize=6.6, va="center")
        g.text(44, y, r["partition"].replace("ingest_date=", ""), fontsize=6.6, va="center")
        for x, k in ((70, "rows_in"), (88, "published"), (104, "quarantined")):
            g.text(x + 14, y, f"{r[k]:,}", fontsize=6.6, va="center", ha="right")
        chip(g, 126, y, r["status"])
        if r["block_reasons"]:
            g.text(146, y, f"({block_reason(r['block_reasons'][0])})", fontsize=6.2, color=INK2, va="center")

    # entitlement checks
    ty = 131 + 6 + 6 * len(gates) + 5
    fig.text(M / W, 1 - ty / H, "Who can read what (demo access checks)", fontsize=8.5, weight="bold", va="top")
    e = box(fig, M, ty + 6, W - 2 * M, 4 + 5 * len(checks))
    for i, c in enumerate(checks):
        y = 2 + 5 * i
        ok = c["decision"] == "allowed"
        e.add_patch(FancyBboxPatch((0, y - 1.5), 2.4, 3.0, boxstyle="round,pad=0,rounding_size=0.6",
                                   fc="#0aac23" if ok else "#dc3c3d", lw=0))
        e.text(3.6, y, "Allowed" if ok else "Denied", fontsize=6.4, va="center")
        e.text(20, y, c["check"], fontsize=6.6, va="center")
        detail = f"{c['rows']:,} rows" if ok else (c.get("reason") or c.get("error") or "")
        e.text(100, y, detail, fontsize=6.2, color=INK2, va="center")

    # first real run
    fy = ty + 6 + 4 + 5 * len(checks) + 4
    fig.text(M / W, 1 - fy / H, "First run on the real lakehouse (partition 2026-10-27)", fontsize=8.5,
             weight="bold", va="top")
    end = text_block(fig, M, fy + 6, FIRST_RUN, 132)
    end = text_block(fig, M, end + 1, [BLIND_SPOTS], 132, bullet=False, size=7.0)

    foot = (f"Demo figures from outputs/demo/demo_summary.json ({d['as_of']}, synthetic tickers SYN* and a simulated "
            f"broker feed; no vendor data). First-run figures are from the README's record of the gate run on "
            f"marketdata-lakehouse, whose data is not in this repo. Built by scripts/build_overview.py. {REPO_URL}")
    fig.add_artist(plt.Line2D([M / W, 1 - M / W], [1 - (end + 2) / H] * 2, color=GRID, lw=0.6))
    text_block(fig, M, end + 4.5, [foot], 150, size=6.2, bullet=False)

    DOCS.mkdir(exist_ok=True)
    fig.savefig(DOCS / "overview.pdf")
    fig.savefig(DOCS / "overview.png", dpi=150)
    plt.close(fig)
    print(f"wrote {DOCS / 'overview.pdf'} and overview.png")


if __name__ == "__main__":
    build()
