# lhgov demo report (synthetic data)

Run on synthetic partitions for 2026-10-28 in database `lhgov_demo`. Tickers SYN* and the SYNBRK broker feed are simulated; no vendor data is involved. Regenerate with `lhgov demo`.

## Gate runs

| dataset | partition | status | rows_in | published | quarantined | dropped | block_reasons |
|---|---|---|---|---|---|---|---|
| bronze.yfinance_prices | ingest_date=2026-10-28 | published_with_quarantine | 10390 | 10351 | 38 | 1 | - |
| bronze.tiingo_prices | ingest_date=2026-10-28 | published | 1560 | 1560 | 0 | 0 | - |
| silver.broker_quotes | ingest_date=2026-10-28 | published_with_quarantine | 479 | 469 | 9 | 1 | - |
| silver.broker_quotes | ingest_date=2026-10-29 | published | 32 | 32 | 0 | 0 | - |
| bronze.yfinance_prices | ingest_date=2026-10-29 | blocked | 10440 | 0 | 0 | 0 | schema_contract: missing ['adj_close'] |
| bronze.tiingo_prices | ingest_date=2026-10-29 | blocked | 1566 | 0 | 0 | 0 | quarantine rate 30.0% exceeds 2.0%: systemic break upstream, partition blocked |


## Seeded defects: 53 of 53 caught

| dataset | defect | severity | rule | key | how |
|---|---|---|---|---|---|
| bronze.yfinance_prices | null close | quarantine | close_not_null | SYNA\|2026-03-19 | quarantined by close_not_null |
| bronze.yfinance_prices | negative price | quarantine | positive_prices | SYNB\|2026-04-02 | quarantined by positive_prices |
| bronze.yfinance_prices | high below low | quarantine | high_ge_low | SYNB\|2026-04-16 | quarantined by high_ge_low |
| bronze.yfinance_prices | conflicting duplicate (first) | quarantine | duplicate_key | SYND\|2026-04-30 | quarantined by duplicate_key |
| bronze.yfinance_prices | conflicting duplicate (second) | quarantine | duplicate_key | SYND\|2026-04-30#2 | quarantined by duplicate_key |
| bronze.yfinance_prices | future-dated row | quarantine | future_dated | SYNF\|2026-11-02 | quarantined by future_dated |
| bronze.yfinance_prices | fat-finger print | quarantine | price_spike | SYNG\|2026-06-11 | quarantined by price_spike |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-10-30 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-10-31 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-03 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-04 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-05 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-06 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-07 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-10 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-11 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-12 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-13 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-14 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-17 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-18 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-19 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-20 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-21 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-24 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-25 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-26 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-27 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-11-28 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-12-01 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-12-02 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-12-03 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-12-04 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-12-05 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-12-08 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-12-09 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | split not back-adjusted | quarantine | split_not_adjusted | SYNH\|2025-12-10 | quarantined by split_not_adjusted |
| bronze.yfinance_prices | frozen close | warn | stale_close | SYNI | reported by stale_close (3 flagged) |
| bronze.yfinance_prices | missing trading days | warn | trading_day_gaps | SYNJ | reported by trading_day_gaps (3 flagged) |
| bronze.yfinance_prices | unparseable volume | quarantine | type_coercion | SYNK\|2026-09-03 | quarantined by type_coercion |
| bronze.yfinance_prices | series stopped updating | warn | series_lag | SYNL | reported by series_lag (1 flagged) |
| bronze.yfinance_prices | halving with no split recorded | warn | unexplained_jump | SYNM | reported by unexplained_jump (3 flagged) |
| bronze.tiingo_prices | vendor disagreement | warn | vs_yfinance_adj_close | SYNE | reported by vs_yfinance_adj_close (1 flagged) |
| silver.broker_quotes | crossed_quote | quarantine | crossed_quote | SYNBRK-00000123 | quarantined by crossed_quote |
| silver.broker_quotes | negative_size | quarantine | size_positive | SYNBRK-00000161 | quarantined by size_positive |
| silver.broker_quotes | missing_bid | quarantine | bid_ask_present | SYNBRK-00000202 | quarantined by bid_ask_present |
| silver.broker_quotes | yield_in_wrong_units | quarantine | yield_range | SYNBRK-00000244 | quarantined by yield_range |
| silver.broker_quotes | unknown_condition | quarantine | known_condition | SYNBRK-00000281 | quarantined by known_condition |
| silver.broker_quotes | future_timestamp | quarantine | future_quote | SYNBRK-00000322 | quarantined by future_quote |
| silver.broker_quotes | off_market_print | quarantine | mid_spike | SYNBRK-00000363 | quarantined by mid_spike |
| silver.broker_quotes | conflicting_resend | quarantine | duplicate_msg | SYNBRK-00000084 | quarantined by duplicate_msg |
| silver.broker_quotes | stale_quotes | warn | stale_mid | SYN-UST-5Y | reported by stale_mid (5 flagged) |
| silver.broker_quotes | dropped_messages | warn | sequence_gap | 470 | reported by sequence_gap (3 flagged) |


## Rule results, bronze.yfinance_prices

| rule | severity | outcome | failed | checked | pass_rate |
|---|---|---|---|---|---|
| schema_contract | fail | pass | 0 | 10 | 1.0 |
| type_coercion | quarantine | quarantined | 1 | 10390 | 0.999904 |
| key_not_null | quarantine | pass | 0 | 10390 | 1.0 |
| close_not_null | quarantine | quarantined | 1 | 10390 | 0.999904 |
| duplicate_key | quarantine | quarantined | 2 | 10390 | 0.999808 |
| positive_prices | quarantine | quarantined | 1 | 10390 | 0.999904 |
| volume_non_negative | quarantine | pass | 0 | 10389 | 1.0 |
| high_ge_low | quarantine | quarantined | 1 | 10390 | 0.999904 |
| open_close_inside_range | warn | warned | 9 | 10389 | 0.999134 |
| future_dated | quarantine | quarantined | 1 | 10390 | 0.999904 |
| freshness | fail | pass | 0 | 1 | 1.0 |
| partition_volume | fail | pass | 0 | 1 | 1.0 |
| trading_day_gaps | warn | warned | 3 | 10390 | 0.999711 |
| series_lag | warn | warned | 1 | 40 | 0.975 |
| stale_close | warn | warned | 3 | 10389 | 0.999711 |
| return_outlier | warn | warned | 4 | 9550 | 0.999581 |
| price_spike | quarantine | quarantined | 1 | 10310 | 0.999903 |
| split_not_adjusted | quarantine | quarantined | 30 | 520 | 0.942308 |
| unexplained_jump | warn | warned | 3 | 10350 | 0.99971 |


## Entitlement checks

| check | decision | detail |
|---|---|---|
| alice@research reads gold.prices | allowed | 10351 rows; columns ['date', 'ticker', 'gics_sector', 'adj_close', 'primary_source', 'sources_available', 'pct_diff', 'reconciliation_flag'] |
| client-tech-001 reads gold.prices | allowed | 1300 rows; columns ['date', 'ticker', 'adj_close'] |
| client-tech-001 asks for gics_sector | denied | columns not licensed to client_tech_fund: ['gics_sector'] |
| client-tech-001 reads gold.macro_rates | denied | role client_tech_fund has no grant on gold.macro_rates |
| bob@rates reads silver.broker_quotes | allowed | 501 rows; columns ['msg_id', 'venue', 'seq_no', 'instrument_id', 'tenor', 'quote_ts', 'bid_px', 'ask_px', 'mid_px', 'bid_yld', 'ask_yld', 'bid_size', 'ask_size', 'condition'] |
| carol@delayed reads silver.broker_quotes | allowed | 469 rows; columns ['quote_ts', 'instrument_id', 'tenor', 'mid_px'] |
| carol@delayed raw SQL on broker.quote | denied | database refused: permission denied for schema broker |
| carol@delayed raw SQL on another role's view | denied | database refused: permission denied for schema ent_rates_desk |
| mallory reads gold.prices | denied | unknown or inactive principal |
| alice@research filters gold.prices to one ticker | allowed | 5 rows; columns ['date', 'ticker', 'gics_sector', 'adj_close', 'primary_source', 'sources_available', 'pct_diff', 'reconciliation_flag'] |


Audit log: {'allowed': 5, 'denied': 5}. Client rows limited to Information Technology names: True; latest date visible to the T+1 client: 2026-10-28. Broker rows visible real-time: 501; on the delayed licence: 469.


## Reference data

```json
{
  "day1_instruments": {
    "opened": 40,
    "changed": 0,
    "closed": 0,
    "unchanged": 0,
    "corrected_same_day": 0,
    "notes": []
  },
  "day1_tickers": {
    "opened": 40,
    "changed": 0,
    "closed": 0,
    "unchanged": 0,
    "corrected_same_day": 0,
    "notes": []
  },
  "day2_instruments": {
    "opened": 0,
    "changed": 1,
    "closed": 0,
    "unchanged": 39,
    "corrected_same_day": 0,
    "notes": []
  },
  "day2_tickers": {
    "opened": 1,
    "changed": 0,
    "closed": 1,
    "unchanged": 39,
    "corrected_same_day": 0,
    "notes": []
  },
  "provisional_ids": [
    "SYNY",
    "SYNZ"
  ],
  "resolve_SYNB_day1": "SYNFIGI00015",
  "resolve_SYNB_day2": null,
  "resolve_SYNBX_day2": "SYNFIGI00015",
  "SYNC_sector_day1": "Consumer Discretionary",
  "SYNC_sector_day2": "Industrials",
  "SYNB_instrument": "SYNFIGI00015"
}
```


Lineage graph: [lineage.md](lineage.md).
