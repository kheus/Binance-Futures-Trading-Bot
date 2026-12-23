"""Checks of scripts/bot_report.py on made-up failures (no network, no database)."""
import datetime as dt
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
import bot_report as r  # noqa: E402

D = dt.datetime
H = dt.timedelta(hours=1)


def line(t, msg, level="INFO"):
    return f"{t:%Y-%m-%d %H:%M:%S},123 - {level} - {msg}\n"


def ev(sym, close, ema=100, hi=110, lo=90):
    return f"[Trend] {sym} 4h bar closed at {close:.2f} | EMA200={ema:.2f} ATR=5.00 high20={hi:.2f} low20={lo:.2f}"


def test_position_without_stop_is_critical():
    assert r.check_positions({"ETHUSDT": -0.1}, [], {"ETHUSDT": 0.1})[0]
    # a stop on the wrong side protects nothing
    assert r.check_positions({"ETHUSDT": -0.1}, [("ETHUSDT", "SELL")], {"ETHUSDT": 0.1})[0]
    assert r.check_positions({"ETHUSDT": -0.1}, [("ETHUSDT", "BUY")], {"ETHUSDT": 0.1}) == ([], [])
    assert r.check_positions({}, [], {}) == ([], [])


def test_database_mismatch_and_orphan_stop():
    assert "not on Binance" in r.check_positions({}, [], {"BTCUSDT": 0.01})[1][0]
    assert "not recorded" in r.check_positions({"BTCUSDT": 0.01}, [("BTCUSDT", "SELL")], {})[1][0]
    assert "quantity differs" in r.check_positions({"BTCUSDT": 0.01}, [("BTCUSDT", "SELL")], {"BTCUSDT": 0.02})[1][0]
    assert "without a position" in r.check_positions({}, [("BTCUSDT", "SELL")], {})[1][0]


def test_bar_closes_follow_utc():
    assert r.bar_closes(D(2026, 12, 22, 7), D(2026, 12, 22, 16), 4 * H) == [D(2026, 12, 22, 8), D(2026, 12, 22, 12), D(2026, 12, 22, 16)]
    assert r.bar_closes(D(2026, 12, 22, 7), D(2026, 12, 22, 12), 1 * H) == [D(2026, 12, 22, 9)]


def test_late_bar_loses_the_signal():
    rows = r.parse([line(D(2026, 12, 22, 8, 0, 9), ev("A", 100)), line(D(2026, 12, 22, 14, 30), ev("A", 120))], D(2026, 12, 22))
    bars = r.check_bars(r.evaluations(rows), [D(2026, 12, 22, 8), D(2026, 12, 22, 12)], ["A"], D(2026, 12, 22, 15))
    assert [(b["missed"], b["signal"]) for b in bars] == [(False, None), (True, "LONG")]
    # never analysed: missed, but only once the 15 minutes have passed
    c = [D(2026, 12, 22, 16)]
    assert r.check_bars([], c, ["A"], D(2026, 12, 22, 16, 5)) == []
    assert r.check_bars([], c, ["A"], D(2026, 12, 22, 16, 20))[0]["missed"]


def test_signals_match_the_strategy():
    sig = lambda *a, **k: r.evaluations(r.parse([line(D(2026, 1, 1), ev("A", *a, **k))], D(2026, 1, 1)))[0]["signal"]
    assert (sig(120), sig(80), sig(105)) == ("LONG", "SHORT", None)
    assert sig(120, ema=130) is None and sig(80, ema=70) is None


def test_gaps():
    rows = r.parse([line(D(2026, 1, 1, 1), "x"), line(D(2026, 1, 1, 1, 4), "x"), line(D(2026, 1, 1, 3), "x")], D(2026, 1, 1))
    assert r.find_gaps(rows) == [(D(2026, 1, 1, 1, 4), D(2026, 1, 1, 3))]


def test_secrets_are_removed_and_errors_grouped():
    m = "HTTPSConnectionPool: url: /fapi/v3/account?recvWindow=10000&signature=abc{} (Caused by x) listenKey=SECRET /bot123:TOK-EN/send"
    rows = r.parse([line(D(2026, 1, 1, h), m.format(h), "ERROR") for h in (1, 2)], D(2026, 1, 1))
    g = r.group_errors(rows)
    assert len(g) == 1 and g[0]["n"] == 2
    assert not any(s in g[0]["msg"] for s in ("abc", "SECRET", "TOK-EN", "signature"))


def test_a_short_wake_up_is_one_pause():
    rows = r.parse([line(D(2026, 1, 1, h, m), "x") for h, m in ((1, 0), (3, 0), (5, 0), (5, 1), (5, 4))], D(2026, 1, 1))
    assert r.find_gaps(rows) == [(D(2026, 1, 1, 1), D(2026, 1, 1, 5))]


def test_signal_is_lost_only_without_a_position():
    t = D(2026, 1, 1, 8)
    bars = [dict(close=t, symbol="A", signal="SHORT", missed=True), dict(close=t, symbol="B", signal=None, missed=True),
            dict(close=t, symbol="C", signal="LONG", missed=False)]
    assert r.lost_signals(bars, []) == bars[:1]
    assert r.lost_signals(bars, [("B", t - H, None)]) == bars[:1]
    assert r.lost_signals(bars, [("A", t - H, t - H / 2)]) == bars[:1]
    assert r.lost_signals(bars, [("A", t - H, t + H)]) == [] == r.lost_signals(bars, [("A", t - H, None)])


if __name__ == "__main__":   # works without pytest
    for name, f in list(globals().items()):
        if name.startswith("test_"):
            f()
            print("ok", name)
