"""py() and rows(): pandas/numpy values to what psycopg2 adapts."""
import datetime as dt

import numpy as np
import pandas as pd

from lhgov.db import py, rows


def test_missing_values_become_null():
    # pandas' NaT is a datetime subclass, so it has to be caught before the datetime branch
    assert py(pd.NaT) is None and py(None) is None and py(np.nan) is None
    assert py(np.datetime64("NaT", "ns")) is None


def test_scalars_become_python_types():
    assert py(np.int64(3)) == 3 and type(py(np.int64(3))) is int
    assert py(np.float32(1.5)) == 1.5 and py(np.bool_(True)) is True
    assert py(pd.Timestamp("2026-10-28")) == dt.datetime(2026, 10, 28)
    assert py("text") == "text" and py(dt.date(2026, 10, 28)) == dt.date(2026, 10, 28)


def test_rows_from_a_frame_with_missing_dates():
    df = pd.DataFrame({"d": pd.to_datetime(["2026-10-27", None]), "x": [1.0, np.nan]})
    assert rows(df, ["d", "x"]) == [(dt.datetime(2026, 10, 27), 1.0), (None, None)]
