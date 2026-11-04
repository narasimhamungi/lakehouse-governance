# Claims ledger

Generated 2026-11-04 from the live gate on real bronze partitions (2026-10-27, re-gated 2026-10-30). Tags: Demonstrated / Inferred / Assumed / Unsupported.

| Claim | Tag | Evidence |
|---|---|---|
| Rules engine with quarantine, severities and run log; time-series checks; SCD-2 refdata; lineage; DB-enforced entitlements | Demonstrated on synthetic data and a real Postgres | 97 tests, CI with Postgres service |
| Gated about 1.04 million real bronze rows across five datasets in one run | Demonstrated | live run log, 2026-10-27 partitions |
| Found a partition-labelling defect in the lakehouse (582 future-dated rows) | Demonstrated (rule output) + cause confirmed from lakehouse code | README "First run on the lakehouse" section |
| Caught an unadjusted split in real data | Not supported — the one flagged event (LEN) was a false positive (Millrose spin-off), now guarded by `min_separation_sd` | README limitations section |
| Reviewed exceptions stop real moves recurring in quarantine | Demonstrated | re-gate run, 2026-10-30: three spikes excepted, LEN not re-flagged |
| An unauthorised role is denied and audited | Demonstrated | tests + demo: 5 allowed, 5 denied |
| Broker integration | Unsupported — the adapter is synthetic | README must label it synthetic, not a live broker feed |

## Action
No overclaim found if README already states the LEN split as a false positive (now guarded) and labels the broker adapter synthetic — confirm both lines are present; if README instead reads as "caught a real unadjusted split" or implies a live broker connection, correct both.
