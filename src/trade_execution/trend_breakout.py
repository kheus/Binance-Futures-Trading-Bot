"""Regime-filtered breakout trend following (replaces the LSTM signal path).

Rules, evaluated once per CLOSED bar of `timeframe` (default 4h):
  - regime : long only above EMA(ema_len), short only below it
  - entry  : close breaks the highest high (long) / lowest low (short) of the previous
             `donchian` bars
  - stop   : entry -/+ stop_atr * ATR at entry
  - trail  : at each bar close the stop moves to close -/+ trail_atr * ATR, never backwards
  - no take-profit: the trailing stop is the only exit
  - size   : risk_per_trade of capital lost at the stop, notional capped at max_leverage x capital

The pure functions below are shared by the live bot and the backtest, so both trade the
exact same rules. Backtested on Binance 1h/4h klines Nov 2025 - Dec 2026 with 0.05% fees:
small positive results on 4h, nothing guaranteed going forward.
"""
import time
from dataclasses import dataclass

import numpy as np
import pandas as pd
import talib


@dataclass(frozen=True)
class TrendParams:
    timeframe: str = "4h"
    ema_len: int = 200
    donchian: int = 20
    atr_len: int = 14
    stop_atr: float = 2.5
    trail_atr: float = 3.0
    max_leverage: float = 3.0

    @classmethod
    def from_config(cls, cfg):
        cfg = cfg or {}
        fields = cls.__dataclass_fields__
        return cls(**{k: fields[k].type(v) if fields[k].type in (int, float, str) else v
                      for k, v in cfg.items() if k in fields})

    @property
    def min_bars(self):
        # EMA needs a long warm-up to match a long-history computation; 3x its length is
        # within ~0.1% of the converged value.
        return max(self.ema_len * 3, self.donchian + self.atr_len + 2)


def add_indicators(df, p: TrendParams):
    """df: OHLC DataFrame of CLOSED bars, oldest first. Returns a copy with ema, atr,
    don_hi / don_lo (extremes of the previous `donchian` bars, current bar excluded)."""
    out = df.copy()
    c = out["close"].astype(float).values
    h = out["high"].astype(float).values
    l = out["low"].astype(float).values
    out["ema"] = talib.EMA(c, p.ema_len)
    out["atr"] = talib.ATR(h, l, c, p.atr_len)
    out["don_hi"] = pd.Series(h, index=out.index).rolling(p.donchian).max().shift(1)
    out["don_lo"] = pd.Series(l, index=out.index).rolling(p.donchian).min().shift(1)
    return out


def entry_signal(row):
    """'buy', 'sell' or None for one bar of add_indicators() output."""
    if any(np.isnan(row[k]) for k in ("ema", "atr", "don_hi", "don_lo")):
        return None
    if row["close"] > row["ema"] and row["close"] > row["don_hi"]:
        return "buy"
    if row["close"] < row["ema"] and row["close"] < row["don_lo"]:
        return "sell"
    return None


def is_long(side):
    return str(side).lower() in ("buy", "long")


def initial_stop(side, entry_price, atr, p: TrendParams):
    dist = p.stop_atr * atr
    return entry_price - dist if is_long(side) else entry_price + dist


def trailed_stop(side, current_stop, close, atr, p: TrendParams):
    """Chandelier trail: only ever tightens."""
    if is_long(side):
        return max(current_stop, close - p.trail_atr * atr)
    return min(current_stop, close + p.trail_atr * atr)


def position_size(capital, risk_per_trade, entry_price, stop_price, p: TrendParams):
    dist = abs(entry_price - stop_price)
    if dist <= 0 or entry_price <= 0:
        return 0.0
    return min(capital * risk_per_trade / dist, capital * p.max_leverage / entry_price)


def klines_to_closed_df(klines, now_ms):
    """Binance klines -> OHLC DataFrame of closed bars only (the last kline is usually the
    still-forming bar: acting on it would repaint the signal)."""
    rows = [k for k in klines if int(k[6]) < now_ms]
    df = pd.DataFrame([[int(k[0]), int(k[6]), float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[5])]
                       for k in rows],
                      columns=["open_time", "close_time", "open", "high", "low", "close", "volume"])
    df.index = pd.to_datetime(df["open_time"], unit="ms")
    return df


_UNIT_MS = {"m": 60_000, "h": 3_600_000, "d": 86_400_000, "w": 604_800_000}


def interval_ms(timeframe):
    return int(timeframe[:-1]) * _UNIT_MS[timeframe[-1]]


class TrendRunner:
    """Live side of the strategy: fetches closed bars from the exchange and keeps the latest
    indicator row per symbol, which the stop policy and the strategy loop share."""

    def __init__(self, client, params: TrendParams, logger=None):
        self.client = client
        self.p = params
        self.logger = logger
        self.last_row = {}       # symbol -> last closed bar with indicators

    def refresh(self, symbol, now_ms):
        limit = min(1500, self.p.min_bars + 2)
        klines = self.client.klines(symbol=symbol, interval=self.p.timeframe, limit=limit)
        df = klines_to_closed_df(klines, now_ms)
        if len(df) < self.p.min_bars:
            raise ValueError(f"only {len(df)} closed {self.p.timeframe} bars for {symbol}, need {self.p.min_bars}")
        row = add_indicators(df, self.p).iloc[-1]
        self.last_row[symbol] = row
        return row

    def due(self, symbol, now_ms, settle_ms=5_000):
        """True when a bar newer than the cached one should have closed by now."""
        row = self.last_row.get(symbol)
        return row is None or now_ms >= int(row["close_time"]) + 1 + interval_ms(self.p.timeframe) + settle_ms

    def stop_policy(self, symbol, position_type, entry_price):
        """Stop for a position entered at entry_price: the initial ATR stop, already trailed to
        the latest close (so a position restored after a restart is not given a looser stop
        than the one it had)."""
        row = self.last_row.get(symbol)
        if row is None:
            row = self.refresh(symbol, int(time.time() * 1000))
        atr = float(row["atr"])
        stop = initial_stop(position_type, entry_price, atr, self.p)
        return trailed_stop(position_type, stop, float(row["close"]), atr, self.p)
