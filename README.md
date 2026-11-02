# lakehouse-governance

Data-quality gates, quarantine, reference data, lineage and entitlements for
[marketdata-lakehouse](https://github.com/narasimhamungi/marketdata-lakehouse). It sits between the
lakehouse's ingestion and its silver/gold build, decides which rows are allowed downstream, records why, and
controls who can read the result.

## Problem

marketdata-lakehouse ingests five public sources into bronze Parquet and builds a Postgres star schema. Its
quality checks are all-or-nothing: in the Airflow DAG a failed bronze suite fails the whole run, and a value
that cannot be parsed crashes the silver build (`pd.to_numeric(errors="raise")`). There is no way to hold back a
few bad rows and publish the rest, no record of which rows were held, no lineage beyond the code itself, a
ticker-keyed security dimension, and no access control: anyone with the database password reads every column
of every table.

## Why it matters

A market-data platform is judged on whether consumers can trust and are allowed to see what it serves.
Quant and data-platform teams need four things a pipeline alone does not give them: gates that stop bad data
without stopping the whole feed, an audit trail of what was held back and why, reference data that answers
"what was this instrument called on that date", and licensing controls that hold up when someone bypasses the
application and queries the database directly.

## What was built

| Component | What it does |
|---|---|
| Rules engine (`lhgov.rules`) | 18 rule kinds configured in YAML per dataset, each with a severity: **warn** (record, publish), **quarantine** (hold the row), **fail** (block the partition). Values that cannot be cast to the contract type are quarantined instead of crashing the build. A row a reviewer has accepted is listed as an exception on its rule, with a note and a review date. |
| Time-series checks | Trading-day gaps, series that stop updating, stale runs of identical values, robust-z outliers on log returns (exact rolling median/MAD), one-day spikes that reverse, splits the vendor never back-adjusted, and large moves with no corporate action behind them. |
| Write-Audit-Publish (`lhgov.wap`) | Reads a landing partition, audits it, and publishes only accepted rows to a governed root with the lakehouse's own directory layout. Re-gating replaces the earlier publication. A partition whose quarantine rate exceeds its limit is blocked whole. |
| Run log and quarantine | `governance.dq_run`, `dq_result` (pass rate per rule per run) and `quarantine` (raw row payload, rule ids, open → released/discarded with a required note). |
| Reference data (`lhgov.refdata`) | Country, source and theme dimensions; an SCD Type 2 instrument master keyed on FIGI; a ticker map whose Postgres exclusion constraints make overlapping ticker validity impossible. Point-in-time lookups by ticker or instrument. |
| Lineage (`lhgov.lineage`) | Every job writes a run and its input→output edges with row counts. Rendered as Mermaid and Graphviz; lakehouse jobs lhgov does not run are declared in config and drawn dashed. |
| Entitlements (`lhgov.entitlements`) | A YAML policy (role → dataset → columns + row filter) compiled into one Postgres role and one schema of `security_barrier` views per role. A gateway runs every read under the role (`SET LOCAL ROLE`) and writes an append-only audit row for each allowed or denied request. |
| Synthetic broker feed (`lhgov.adapters.synthetic_broker`) | A rates quote stream with a header/body message shape, sequence numbers and quote conditions, normalised and gated by the same engine. **Synthetic data**: no vendor data or vendor specification was used. |

## Data and tools

Python 3.11+, pandas, NumPy, PyArrow, PostgreSQL 16 (psycopg2), PyYAML, pytest, GitHub Actions with a Postgres
service container. The rules run on the lakehouse's bronze Parquet (yfinance, Tiingo, constituents, FRED,
OpenFIGI); entitlements and reference data live in the lakehouse's Postgres database in their own schemas
(`governance`, `refdata`, `broker`, `ent_*`).

The key findings come from `lhgov demo`, which runs on **synthetic** partitions (tickers `SYNA`… and the
`SYNBRK` feed) in a separate database. The first gate run on the real lakehouse partitions is reported
separately below.

## Methodology

**Severity decides what happens to data, not how alarming the message is.**
- *Quarantine* when the row is wrong and its neighbours are fine: a null close, a negative price, high below
  low, a fat-finger print that reverses the next day, two versions of the same key that disagree. Downstream
  keeps running on the rest of the partition.
- *Fail* when the partition as a whole cannot be trusted: a missing contract column, a feed that is days stale,
  a partition that shrank by more than 20% against the previous run. Publishing part of it would create silent holes.
- *Warn* when the data may well be right: a +40% move with no corporate action (could be news), a series that
  stopped (could be a delisting), a 3% disagreement with the second vendor.
- A quarantine-rate circuit breaker turns mass quarantine into a block: if more than `max_quarantine_rate` of a
  partition would be held back, the cause is upstream and a human should look before anything is published.

**Exact duplicates are collapsed, conflicting ones are held.** A re-delivered identical row carries no
information; two rows with the same key and different values mean nobody knows which is right.

**Late data** arrives in a later ingest partition and is gated by the same rules. The lakehouse's gold loaders
upsert on their natural keys, so a late or corrected row replaces the earlier value instead of duplicating it.
Released quarantine rows are exported and landed again, so they pass through the gate a second time; release is a
review decision, not a bypass.

**Reviewed exceptions live in the spec.** The lakehouse lands its full price history in every partition, so a
real 30% move that a rule flags would be quarantined again every day. A row rule can list `exceptions` that name
the row by contract columns; each needs a `note` and a `reviewed` date, the rule set hash changes with them, and
the rule's result reports how many rows they excepted.

**Split adjustment** is judged on the split day by which hypothesis the adjusted return is closer to: about
zero (adjusted) or −log(ratio) (not adjusted). When the vendor missed the adjustment, the series' pre-split
history is held back, because every one of those values is overstated by the ratio. One day's return can only
separate the two when the ratio is large against the series' ordinary moves, so an event whose log ratio is
under six robust standard deviations of the series' daily log returns is reported as not judged instead.

**Entitlements are enforced by the database.** Roles own nothing and are granted only their own views; the base
tables are never granted. The gateway's checks produce clear error messages, but `execute_as` shows that raw
SQL under the same role is refused by Postgres. Row filters live in the view definition, so a caller cannot
skip them.

## Key findings (synthetic demo)

From `outputs/demo/demo_report.md` (regenerate with `lhgov demo`):

- **53 of 53 seeded defects caught** by the rule designed for each: 38 rows quarantined from the 10,390-row
  yfinance partition, 9 from the 479-message broker feed, and the warn-level defects (gaps, a frozen series, a
  stopped series, an unrecorded halving, a vendor disagreement, dropped sequence numbers) reported with the
  series named in the findings.
- **Two partitions blocked**: one missing `adj_close` (schema contract), one with 30% null closes
  (quarantine-rate breaker). Nothing from either was published.
- **Entitlements**: 5 allowed and 5 denied reads, all audited. The T+1, technology-only client saw only
  Information Technology names up to the previous day; the delayed-licence seat saw 469 of the 501 broker
  quotes (the live batch was under 15 minutes old); raw SQL against the base table and another role's view was
  refused by Postgres.
- **Reference data**: a ticker change (`SYNB` → `SYNBX`) and a sector reclassification resolve correctly as of
  either date; two securities without a FIGI received provisional `MDL:` ids and were listed for follow-up.
- A clean 850,000-row partition (500 series × 1,700 days) is gated in about 6 seconds on a 2-vCPU machine with
  no rule firing.

Lineage of the demo run: [outputs/demo/lineage.md](outputs/demo/lineage.md).

## First run on the lakehouse

`lhgov gate` on marketdata-lakehouse's real bronze partitions for `ingest_date=2026-10-27` (S&P 500 constituents
with yfinance history from 2019, a Tiingo sample, FRED, OpenFIGI). What the rules held back, and why:

- **Future-dated rows (582): a labelling defect in the lakehouse.** 498 yfinance rows (one per ticker, dated
  2026-10-28), 82 Tiingo rows (41 tickers, 2026-10-28 and 2026-10-29) and 2 FRED rows (2026-10-28) sat in the
  partition labelled 2026-10-27. The lakehouse labels a partition with the date it is given (the DAG's
  `data_interval_start`, or the date passed to its run script), but every ingest function fetches through
  `date.today()`, so a partition also holds whatever was published between its label and the day it ran. The
  rule is right to hold these rows; the fix belongs in the lakehouse (fetch through the partition's own date).
- **One-day spikes (3): real moves.** PCG on 2019-10-28 (about −24% to a record low, then +33% the next day),
  OKE and HIG on 2020-03-18 (−28% and −21%, then +33% and +28%), checked against market reports. They are now
  reviewed exceptions in the yfinance and Tiingo specs rather than daily quarantine entries.
- **Split not adjusted (1,521 LEN rows, 2019-01-02 to 2025-01-17): a false positive, now fixed.** Yahoo's feed
  has a split for LEN on 2025-01-21, the record date of Lennar's spin-off of Millrose Properties (one Millrose
  share for every two Lennar shares, per Lennar's 8-K); data vendors list the event as a 1000:1033 split. A 3.3%
  ratio is inside an ordinary day's move for LEN, so the nearest-hypothesis call meant nothing; the rule now
  leaves such events unjudged and says so.
- **Two defects found by the data-serving layer's live run**: pandas `NaT` reached Postgres as the text
  `'NaT'`, and the `gold.prices` view joined every SCD-2 version of a security rather than the current one.
  Both are fixed, with tests.
- The lakehouse's OpenFIGI partition held 3 mappings, so 500 of the 503 instruments in the reference master
  carry provisional `MDL:` ids until the lakehouse maps them.

## What the gates do not catch

- **Plausible wrong values.** A price off by 0.3% passes every row rule and the 0.5% vendor band.
- **Errors both vendors share.** Cross-source reconciliation only finds disagreement.
- **A day every series misses.** The default trading calendar is derived from the data (as `dim_date` is in the
  lakehouse), so a feed-wide outage is invisible to the gap check; `freshness` and `row_count` catch it only
  when it is the latest day. Supplying an exchange calendar closes this.
- **Wrong reference data.** If the instrument master maps a ticker to the wrong FIGI, every check passes on the
  wrong instrument.
- **Semantic changes inside a valid type**, such as a vendor switching a column from pounds to pence.

## Running it

```bash
pip install -e ".[dev]"
cp .env.example .env              # same MDL_DB_* settings as marketdata-lakehouse
lhgov validate-config
lhgov demo                        # synthetic run in database lhgov_demo; report in outputs/demo/
```

Against marketdata-lakehouse (its Postgres from `docker compose up -d`):

```bash
lhgov init-db                                             # governance, refdata, broker schemas + seeds
lhgov gate --all --ingest-date 2026-10-28 \
    --raw-root ../marketdata-lakehouse/data --governed-root ../marketdata-lakehouse/data_governed \
    --passthrough bronze/nport_holdings
# then build silver/gold from the governed root: MDL_DATA_ROOT=../marketdata-lakehouse/data_governed
lhgov refdata sync-lakehouse --as-of 2026-10-28
lhgov entitlements apply
lhgov entitlements read --principal client-tech-001 --dataset gold.prices
lhgov lineage render                                      # docs/lineage.md and docs/lineage.dot
lhgov quarantine list --dataset bronze.yfinance_prices
```

`gate` exits with code 2 when any partition is blocked, so an orchestrator can stop the downstream build.

Tests: `pytest` (97 tests). Database tests run against `lhgov_test` on localhost with the lakehouse's
docker-compose credentials and are skipped if no database is reachable; CI sets `LHGOV_REQUIRE_DB=1` so they
cannot be skipped there.

## Layout

```
src/lhgov/config/datasets/*.yml     contract and rules per dataset
src/lhgov/config/entitlements.yml   roles, grants, row filters, principals
src/lhgov/config/refdata/*.csv      countries, sources, themes
src/lhgov/config/lineage_declared.yml
src/lhgov/rules/          spec, checks, time-series checks, engine
src/lhgov/wap.py          write-audit-publish over lakehouse partitions
src/lhgov/refdata.py      SCD-2 instrument master and ticker map
src/lhgov/entitlements/   policy compiler and gateway
src/lhgov/adapters/       synthetic broker feed
src/lhgov/sql/            DDL for governance, refdata and broker schemas
outputs/demo/             report, summary and lineage from the synthetic demo
```

## Insight demonstrated

The useful question for each check is not "is this bad" but "what should happen to the data when it is":
hold the row, stop the partition, or tell someone. Making that decision explicit per rule, recording it per
run, and enforcing access in the database rather than the application is what separates a governed platform
from a pipeline with checks attached.

## Employer takeaway

Data-quality gating with quarantine and circuit breakers, time-series integrity checks for market data, an SCD-2
security master with database-enforced validity, run-level lineage, and role-based column and row entitlements
with an audit trail, built on the stack of an existing market-data lakehouse and tested against a real Postgres.

MIT licence.
