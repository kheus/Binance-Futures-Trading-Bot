"""Light mode: the real db_handler and drawdown guard on a SQLite file (no PostgreSQL)."""
import importlib.util
import os
import time
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from src.risk.drawdown_guard import DrawdownGuard, resume

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OPEN = "SELECT trade_id, symbol, side, quantity, price, stop_loss FROM trades WHERE is_trailing = TRUE AND status IN ('new', 'OPEN')"
T0 = 1798200037000


@pytest.fixture
def load(tmp_path, monkeypatch):
    monkeypatch.setenv("BOT_LIGHT", "1")
    monkeypatch.setenv("SQLITE_PATH", str(tmp_path / "x" / "bot.sqlite3"))

    def _load():  # each call = a restart of the bot on the same file
        spec = importlib.util.spec_from_file_location("light_db", os.path.join(ROOT, "src", "database", "db_handler.py"))
        db = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(db)
        db.create_tables()
        return db
    return _load


def trade(**k):
    return {**dict(order_id=1, symbol="ETHUSDT", side="buy", quantity=np.float64(.251), price=1609.14, stop_loss=1529.38,
                   timestamp=T0, is_trailing=True, trade_id="1798199999999", strategy="trend_breakout"), **k}


def test_trade_survives_a_restart_and_closes(load):
    db = load()
    assert db.insert_trade(trade())
    assert db.insert_trade(trade(stop_loss=1540.0, strategy=None))  # same trade_id: updated, never doubled
    db = load()
    assert db.execute_query(OPEN, fetch=True) == [("1798199999999", "ETHUSDT", "buy", .251, 1609.14, 1540.0)]
    db.execute_query("UPDATE trades SET stop_loss = %s WHERE trade_id = %s", (1550.5, "1798199999999"))
    assert db.update_trade_on_close("ETHUSDT", "1798199999999", 1550.5, pnl=-14.9)
    assert db.execute_query(OPEN, fetch=True) == []
    status, pnl, strategy, opened, closed = db.execute_query(
        "SELECT status, pnl, strategy, timestamp, closed_at FROM trades", fetch=True)[0]
    assert (status, pnl, strategy) == ("CLOSED", -14.9, "trend_breakout")
    assert opened == datetime.fromtimestamp(T0 / 1000, timezone.utc)
    assert abs(closed - datetime.now(timezone.utc)) < timedelta(seconds=10)


def test_sync_close_query_and_orders(load):
    db = load()
    db.insert_trade(trade())
    db.execute_query("UPDATE trades SET status = 'CLOSED', exit_price = %s, pnl = %s, closed_at = NOW() WHERE trade_id = %s",
                     (np.float64(1600), 1.0, "1798199999999"))
    assert db.execute_query("SELECT exit_price, status FROM trades", fetch=True) == [(1600.0, "CLOSED")]
    order = dict(orderId=5, clientOrderId="trade_5", symbol="ETHUSDT", side="BUY", origQty="1", price="2", status="NEW", time=T0)
    assert db.insert_or_update_order(order) and db.insert_or_update_order({**order, "status": "FILLED"})
    assert db.execute_query("SELECT order_id, status FROM orders", fetch=True) == [("trade_5", "FILLED")]


def test_signals_prices_metrics_and_cleanup(load):
    db = load()
    now = int(time.time() * 1000)
    for _ in range(2):  # duplicates are skipped
        assert db.insert_signal("ETHUSDT", now, "buy", 1600.0, strategy="trend_breakout")
        assert db.insert_metrics("ETHUSDT", dict(timestamp=now, rsi=np.float64(50)))
        for t in (now, now - 8 * 86_400_000):
            candle = pd.DataFrame([dict(open=1, high=2, low=1, close=2, volume=3)], index=pd.to_datetime([t], unit="ms"))
            assert db.insert_price_data(candle, "ETHUSDT")
    count = lambda t: db.execute_query(f"SELECT COUNT(*) FROM {t}", fetch=True)[0][0]
    assert (count("signals"), count("metrics"), count("price_data")) == (1, 1, 2)
    db.insert_trade(trade(timestamp=now - 400 * 86_400_000))
    db.clean_old_data()
    assert (count("price_data"), count("trades")) == (1, 1)  # trades are never cleaned


class Account:
    wallet = 5000.0

    def account(self, **k):
        return dict(assets=[dict(asset="USDT", walletBalance=self.wallet, unrealizedProfit=0, marginBalance=self.wallet)])

    def get_income_history(self, **k):
        return []


def test_drawdown_guard_halt_survives_a_restart_until_resumed(load):
    acc = Account()
    guard = lambda db: DrawdownGuard(acc, 1000, .02, db.execute_query)
    db = load()
    g = guard(db); g.refresh()
    assert g.state["peak_equity"] == 1000 and not g.state["halted"]
    acc.wallet -= 250; g.refresh()
    assert g.state["tier"] == "reduced"
    acc.wallet -= 150; g.refresh()
    assert g.state["halted"]
    acc.wallet += 390
    db = load(); g = guard(db); g.refresh()
    assert g.state["halted"]
    assert db.execute_query("SELECT halted_at FROM risk_guard", fetch=True)[0][0].tzinfo
    assert "resumed" in resume(db.execute_query, "test resume")
    g = guard(db); g.refresh()
    assert not g.state["halted"]
    t, event = db.execute_query("SELECT time, event FROM risk_events ORDER BY id DESC LIMIT 1", fetch=True)[0]
    assert event == "resume" and f"{t:%Y}" == f"{datetime.now(timezone.utc):%Y}"


def test_dashboard_connection_cannot_write(load):
    db = load()
    db.insert_trade(trade())
    db.execute_query("PRAGMA query_only = ON")  # what src/dashboard/app.py does at start in light mode
    assert db.execute_query("SELECT COUNT(*) FROM trades", fetch=True) == [(1,)]
    with pytest.raises(Exception, match="readonly"):
        db.execute_query("DELETE FROM trades")
