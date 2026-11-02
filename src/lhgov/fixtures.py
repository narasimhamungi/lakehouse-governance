"""Synthetic partitions shaped like marketdata-lakehouse's bronze outputs,
with a catalogue of seeded defects and the rule expected to catch each.

SYNTHETIC DATA: tickers (SYNA, SYNB, ...) and prices are simulated. These
fixtures exist so every rule can be shown to fire on a known input; the
live run against the real lakehouse partitions is a separate step.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

SECTORS = ["Information Technology", "Health Care", "Financials", "Industrials", "Energy",
           "Consumer Discretionary", "Communication Services", "Utilities"]


@dataclass(frozen=True)
class ExpectedCatch:
    dataset_id: str
    defect: str
    rule_id: str
    severity: str
    row_key: str | None = None   # quarantine-severity defects: the row that must be held back
    series: str | None = None    # warn-severity defects: the series that must appear in findings


def tickers(n: int) -> list[str]:
    letters = [chr(c) for c in range(ord("A"), ord("Z") + 1)]
    names = [f"SYN{a}" for a in letters] + [f"SX{a}{b}" for a in letters for b in letters]
    return names[:n]


def sector_of(ticker: str) -> str:
    return SECTORS[sum(map(ord, ticker)) % len(SECTORS)]


def make_yfinance_partition(as_of: dt.date, n_tickers: int = 40, periods: int = 260, seed: int = 11) -> pd.DataFrame:
    """Clean yfinance-shaped history: close is split-adjusted, adj_close is
    split- and dividend-adjusted, stock_splits marks split days."""
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range(end=pd.Timestamp(as_of), periods=periods)
    frames = []
    for k, ticker in enumerate(tickers(n_tickers)):
        vol = 0.012 + 0.01 * rng.random()
        rets = rng.normal(0.0003, vol, periods)
        close = (20 + 200 * rng.random()) * np.exp(np.cumsum(rets))
        open_ = close * np.exp(rng.normal(0, vol / 3, periods))
        span = np.abs(rng.normal(0, vol / 2, periods))
        high = np.maximum(open_, close) * (1 + span)
        low = np.minimum(open_, close) * (1 - span)
        div_factor = 1 - 0.00004 * (periods - 1 - np.arange(periods))  # older prices adjusted down
        frame = pd.DataFrame({
            "ticker": ticker, "date": dates, "open": open_, "high": high, "low": low, "close": close,
            "adj_close": close * div_factor, "volume": rng.integers(200_000, 5_000_000, periods),
            "dividends": 0.0, "stock_splits": 0.0,
        })
        frames.append(frame)
    df = pd.concat(frames, ignore_index=True)
    # SYNC splits 4-for-1 at day 150; yfinance's close and adj_close are already adjusted.
    split_day = dates[150]
    df.loc[(df.ticker == "SYNC") & (df.date == split_day), "stock_splits"] = 4.0
    return df


def make_tiingo_partition(yf: pd.DataFrame, sample: list[str], seed: int = 12) -> pd.DataFrame:
    """Tiingo-shaped rows for a sample: close is unadjusted for splits."""
    rng = np.random.default_rng(seed)
    part = yf[yf.ticker.isin(sample)].copy().reset_index(drop=True)
    noise = 1 + rng.normal(0, 0.00005, len(part))
    out = pd.DataFrame({
        "date": part["date"], "ticker": part["ticker"],
        "adj_open": part["open"] * noise, "adj_high": part["high"] * noise, "adj_low": part["low"] * noise,
        "adj_close": part["adj_close"] * noise, "adj_volume": part["volume"].astype(float),
    })
    factor = pd.Series(1.0, index=part.index)
    for ticker, grp in part.groupby("ticker"):
        splits = grp[grp.stock_splits > 0]
        for _, s in splits.iterrows():  # undo the split adjustment before the split day
            factor.loc[grp.index[grp.date < s.date]] *= s.stock_splits
    out["open"], out["high"], out["low"], out["close"] = (part["open"] * factor, part["high"] * factor,
                                                          part["low"] * factor, part["close"] * factor)
    out["volume"] = (part["volume"] / factor).round().astype("int64")
    return out[["date", "open", "high", "low", "close", "adj_close", "adj_open", "adj_high", "adj_low",
                "adj_volume", "volume", "ticker"]]


def _key(ticker: str, day: pd.Timestamp, n: int = 1) -> str:
    base = f"{ticker}|{day.date().isoformat()}"
    return base if n == 1 else f"{base}#{n}"


def seed_price_defects(yf: pd.DataFrame, tg: pd.DataFrame, as_of: dt.date
                       ) -> tuple[pd.DataFrame, pd.DataFrame, list[ExpectedCatch]]:
    """Inject one instance of each defect class. Returns the damaged frames
    and what each rule must report."""
    yf, tg = yf.copy(), tg.copy()
    dates = sorted(yf.date.unique())
    day = lambda i: pd.Timestamp(dates[i])  # noqa: E731
    exp: list[ExpectedCatch] = []
    Y, T = "bronze.yfinance_prices", "bronze.tiingo_prices"

    def at(ticker, i):
        return (yf.ticker == ticker) & (yf.date == day(i))

    yf.loc[at("SYNA", 100), "close"] = np.nan
    exp.append(ExpectedCatch(Y, "null close", "close_not_null", "quarantine", row_key=_key("SYNA", day(100))))

    yf.loc[at("SYNB", 110), "low"] = -1.0
    exp.append(ExpectedCatch(Y, "negative price", "positive_prices", "quarantine", row_key=_key("SYNB", day(110))))

    hi, lo = yf.loc[at("SYNB", 120), "high"].iloc[0], yf.loc[at("SYNB", 120), "low"].iloc[0]
    yf.loc[at("SYNB", 120), ["high", "low"]] = [lo, hi]
    exp.append(ExpectedCatch(Y, "high below low", "high_ge_low", "quarantine", row_key=_key("SYNB", day(120))))

    conflict = yf.loc[at("SYND", 130)].copy()
    conflict["close"] *= 1.01
    yf = pd.concat([yf, conflict], ignore_index=True)
    exp.append(ExpectedCatch(Y, "conflicting duplicate (first)", "duplicate_key", "quarantine", row_key=_key("SYND", day(130))))
    exp.append(ExpectedCatch(Y, "conflicting duplicate (second)", "duplicate_key", "quarantine", row_key=_key("SYND", day(130), 2)))

    yf = pd.concat([yf, yf.loc[at("SYNE", 140)].copy()], ignore_index=True)  # exact re-delivery: collapsed

    future = yf.loc[at("SYNF", len(dates) - 1)].copy()
    future["date"] = pd.Timestamp(as_of) + pd.offsets.BDay(3)
    yf = pd.concat([yf, future], ignore_index=True)
    exp.append(ExpectedCatch(Y, "future-dated row", "future_dated", "quarantine",
                             row_key=_key("SYNF", pd.Timestamp(as_of) + pd.offsets.BDay(3))))

    yf.loc[at("SYNG", 160), ["close", "adj_close"]] *= 10
    exp.append(ExpectedCatch(Y, "fat-finger print", "price_spike", "quarantine", row_key=_key("SYNG", day(160))))

    # SYNH splits 2-for-1 at day 30 but the vendor never back-adjusted: the
    # whole series halves on the split day.
    h = yf.ticker == "SYNH"
    yf.loc[h & (yf.date >= day(30)), ["open", "high", "low", "close", "adj_close"]] /= 2
    yf.loc[at("SYNH", 30), "stock_splits"] = 2.0
    for i in range(30):
        exp.append(ExpectedCatch(Y, "split not back-adjusted", "split_not_adjusted", "quarantine",
                                 row_key=_key("SYNH", day(i))))

    i_rows = yf.index[(yf.ticker == "SYNI") & yf.date.isin([day(i) for i in range(200, 208)])]
    yf.loc[i_rows, "close"] = yf.loc[i_rows[0], "close"]
    exp.append(ExpectedCatch(Y, "frozen close", "stale_close", "warn", series="SYNI"))

    yf = yf[~((yf.ticker == "SYNJ") & yf.date.isin([day(i) for i in (210, 211, 212)]))]
    exp.append(ExpectedCatch(Y, "missing trading days", "trading_day_gaps", "warn", series="SYNJ"))

    yf["volume"] = yf["volume"].astype("int64").astype(str)  # vendor ships numbers as text
    yf.loc[(yf.ticker == "SYNK") & (yf.date == day(220)), "volume"] = "N/A"
    exp.append(ExpectedCatch(Y, "unparseable volume", "type_coercion", "quarantine", row_key=_key("SYNK", day(220))))

    yf = yf[~((yf.ticker == "SYNL") & (yf.date > day(len(dates) - 11)))]
    exp.append(ExpectedCatch(Y, "series stopped updating", "series_lag", "warn", series="SYNL"))

    m = yf.ticker == "SYNM"
    yf.loc[m & (yf.date >= day(240)), ["open", "high", "low", "close", "adj_close"]] /= 2
    exp.append(ExpectedCatch(Y, "halving with no split recorded", "unexplained_jump", "warn", series="SYNM"))

    t_row = (tg.ticker == "SYNE") & (tg.date == day(180))
    tg.loc[t_row, "adj_close"] *= 1.03
    exp.append(ExpectedCatch(T, "vendor disagreement", "vs_yfinance_adj_close", "warn", series="SYNE"))
    return yf.reset_index(drop=True), tg.reset_index(drop=True), exp


def write_partition(root: Path, rel_path: str, ingest_date: dt.date, df: pd.DataFrame,
                    filename: str = "part-0.parquet") -> Path:
    out = Path(root) / rel_path / f"ingest_date={ingest_date.isoformat()}"
    out.mkdir(parents=True, exist_ok=True)
    path = out / filename
    df.to_parquet(path, index=False)
    return path


TIINGO_SAMPLE = ["SYNC", "SYNE", "SYNP", "SYNQ", "SYNR", "SYNS"]


def build_landing(root: Path, as_of: dt.date, n_tickers: int = 40) -> list[ExpectedCatch]:
    """Write a damaged yfinance partition and a Tiingo sample partition."""
    yf_clean = make_yfinance_partition(as_of, n_tickers)
    tg_clean = make_tiingo_partition(yf_clean, TIINGO_SAMPLE)
    yf, tg, expected = seed_price_defects(yf_clean, tg_clean, as_of)
    write_partition(root, "bronze/yfinance_prices", as_of, yf)
    write_partition(root, "bronze/tiingo_prices", as_of, tg)
    return expected
