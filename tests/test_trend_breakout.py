import numpy as np
import pandas as pd
import pytest
from src.trade_execution.trend_breakout import (TrendParams, add_indicators, entry_signal, initial_stop, klines_to_closed_df,
                                                position_size, trailed_stop)
P = TrendParams()


def bars(closes):
    c = np.asarray(closes, float)
    return pd.DataFrame({"open": c, "high": c + 1, "low": c - 1, "close": c})


def test_signals_need_both_the_trend_and_the_breakout():
    up = np.linspace(100, 200, 300)
    assert entry_signal(add_indicators(bars(up), P).iloc[-1]) is None       # +0.33/bar: under the 20-bar high (+1)
    assert entry_signal(add_indicators(bars([*up, 210]), P).iloc[-1]) == "buy"
    assert entry_signal(add_indicators(bars([*up[::-1], 90]), P).iloc[-1]) == "sell"
    assert entry_signal(add_indicators(bars([*np.linspace(300, 100, 300), *[100] * 25, 105]), P).iloc[-1]) is None  # against trend


def test_no_lookahead():
    rng = np.random.default_rng(1); c = 100 + rng.normal(0, 1, 500).cumsum()
    full, cut = add_indicators(bars(c), P), add_indicators(bars(c[:400]), P)
    pd.testing.assert_series_equal(full.iloc[399], cut.iloc[-1])


def test_forming_bar_is_ignored():
    k = [[0, 1, 1, 1, 1, 1, 99, 0], [100, 1, 1, 1, 1, 1, 199, 0]]
    assert len(klines_to_closed_df(k, now_ms=150)) == 1


def test_stop_only_tightens():
    assert initial_stop("buy", 100, 2, P) == 95 and initial_stop("sell", 100, 2, P) == 105
    assert trailed_stop("long", 95, 110, 2, P) == 104 and trailed_stop("long", 104, 100, 2, P) == 104
    assert trailed_stop("short", 105, 90, 2, P) == 96 and trailed_stop("short", 96, 100, 2, P) == 96


def test_size_loses_the_risk_at_the_stop_and_is_capped():
    assert position_size(1000, 0.02, 52883, 52883 - 1427, P) * 1427 == pytest.approx(20)
    assert position_size(1000, 0.10, 100, 99, P) * 100 == pytest.approx(3000)
