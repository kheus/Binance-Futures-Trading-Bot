"""Runs the real order code, and the real strategy step of main_bot.py, against a fake exchange."""
import ast
import logging
import os
import types
import pandas as pd
import pytest
from binance.error import ClientError, ServerError
from src.trade_execution import order_manager as om
from src.trade_execution import ultra_aggressive_trailing as uat
from src.trade_execution.entry_retry import EntryRetrier
from src.trade_execution.trend_breakout import TrendParams, entry_signal, trailed_stop
T0 = 1_766_448_000_000
MIN = 60_000


class Exchange:
    """BTC at 50000. `fail[name]` is a list of exceptions raised by the next calls of `name`."""
    def __init__(self): self.pos, self.orders, self.stops, self.fail, self.lost_reply, self.sent = 0.0, {}, {}, {}, False, 0
    def _maybe(self, name):
        if self.fail.get(name): raise self.fail[name].pop(0)
    def exchange_info(self):
        self._maybe("exchange_info")
        return {"symbols": [{"symbol": "BTCUSDT", "pricePrecision": 2, "quantityPrecision": 3, "filters": [
            {"filterType": "PRICE_FILTER", "tickSize": "0.1"}, {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
            {"filterType": "MIN_NOTIONAL", "notional": "50"}]}]}
    def ticker_price(self, symbol): self._maybe("price"); return {"price": "50000"}
    def account(self, **_): return {"assets": [{"asset": "USDT", "availableBalance": "5000"}]}
    def get_position_risk(self, symbol): self._maybe("position"); return [{"symbol": symbol, "positionAmt": str(self.pos), "entryPrice": "50000"}]
    def new_order(self, symbol, side, quantity, newClientOrderId, reduceOnly=False, **_):
        self._maybe("order"); self.sent += 1
        self.pos = 0.0 if reduceOnly else self.pos + (quantity if side == "BUY" else -quantity)
        o = {"orderId": self.sent, "status": "FILLED", "avgPrice": "50000", "executedQty": str(quantity), "updateTime": T0}
        self.orders[newClientOrderId] = o
        if self.lost_reply: self.lost_reply = False; raise ConnectionError("reply lost")
        return o
    def query_order(self, symbol, orderId=None, origClientOrderId=None, **_):
        self._maybe("query")
        if origClientOrderId not in self.orders: raise ClientError(400, -2013, "Order does not exist.", {})
        return self.orders[origClientOrderId]
    def sign_request(self, method, path, params):
        self._maybe("stop" if method == "POST" else "stop_other")
        if method == "POST": i = len(self.stops) + 100; self.stops[i] = params["triggerPrice"]; return {"algoId": i}
        if method == "DELETE": self.stops.pop(params["algoId"], None)
        return {}


NAMES = {"_enter_position", "_book_entry", "_try_entry", "_recover_entry", "_is_protected", "_trail_stop", "_retry_trail", "_trend_step"}


@pytest.fixture
def bot(monkeypatch):
    ex = Exchange()
    monkeypatch.setattr(uat.time, "sleep", lambda s: None)
    monkeypatch.setattr(om, "ts_manager", uat.TrailingStopManager(ex, stop_policy=lambda s, side, e: e - 1000 if side == "long" else e + 1000,
                                                                  take_profit_pct=None, auto_trail=False))
    row = pd.Series(dict(close=50000., atr=400., ema=45000., don_hi=49900., don_lo=48000., close_time=T0))
    b = types.SimpleNamespace(ex=ex, row=row, alerts=[], db=[], due=True)
    class Runner:
        last_row = {}
        def due(self, s, now): d, b.due = b.due, False; return d
        def refresh(self, s, now): return b.row
    g = dict(ts_manager=om.ts_manager, order_manager=om.EnhancedOrderManager(ex, ["BTCUSDT"]), current_positions={"BTCUSDT": None},
             trend_runner=Runner(), TREND_PARAMS=TrendParams(), TREND_MAX_ENTRY_DELAY_MS=15 * MIN, LEVERAGE=3, STRATEGY="trend_breakout",
             MAX_CONCURRENT_TRADES=2, logger=logging.getLogger("t"), client=ex, entry_signal=entry_signal, trailed_stop=trailed_stop,
             format_price=uat.format_price, _pending_trail={}, insert_trade=b.db.append, execute_query=lambda *a: b.db.append(a),
             record_trade_metric=lambda d: None, send_telegram_alert=b.alerts.append, _alert_signal_skipped=lambda s, a, r: b.alerts.append(r),
             drawdown_guard=types.SimpleNamespace(entry_terms=lambda: (0.02, 1000), unavailable=False),
             _exchange_has_position=lambda s: any(float(p["positionAmt"]) for p in ex.get_position_risk(s)))
    path = os.path.join(os.path.dirname(__file__), "..", "src", "processing_core", "main_bot.py")
    tree = ast.parse(open(path, encoding="utf-8").read())
    tree.body = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in NAMES]
    exec(compile(tree, path, "exec"), g)
    g["entry_retrier"] = EntryRetrier(g["_try_entry"], g["_recover_entry"], b.alerts.append, 15 * MIN)
    b.g, b.step = g, lambda minutes: g["_trend_step"]("BTCUSDT", T0 + int(minutes * MIN))
    b.position = lambda: g["current_positions"]["BTCUSDT"]
    return b


def protected_once(b, entries=1):
    return b.position() and b.ex.pos == 0.02 and len(b.ex.stops) == 1 and b.ex.sent == entries and not b.g["entry_retrier"].pending


def test_normal_entry(bot):
    bot.step(0); assert protected_once(bot)
    bot.step(.5); assert protected_once(bot)


@pytest.mark.parametrize("call,error", [("price", ConnectionError()), ("exchange_info", ConnectionError()), ("position", ConnectionError()),
                                        ("order", ConnectionError()), ("order", ServerError(503, "x")), ("order", ClientError(400, -1021, "timestamp", {}))])
def test_temporary_failure_is_retried(bot, call, error):
    bot.ex.fail[call] = [error]
    bot.step(0); assert not bot.position() and bot.ex.pos == 0
    bot.step(.5); assert not bot.position() or protected_once(bot)
    bot.step(1); assert protected_once(bot)


def test_order_filled_but_reply_lost_is_protected_not_doubled(bot):
    bot.ex.lost_reply = True
    bot.step(0); assert bot.ex.pos == 0.02 and not bot.ex.stops
    bot.step(.5); assert protected_once(bot)


def test_lost_order_is_still_recovered_after_15_minutes(bot):
    bot.ex.lost_reply = True; bot.step(0)
    bot.ex.fail["query"] = [ConnectionError()] * 40
    for i in range(40): bot.step(.5 * (i + 1))
    assert not bot.ex.stops
    bot.step(21); assert protected_once(bot)


def test_stop_and_flatten_both_failing_keeps_trying_to_protect(bot):
    bot.ex.fail.update(stop=[ConnectionError()] * 3)
    real = bot.ex.new_order
    def order(**k):
        if k.get("reduceOnly"): raise ConnectionError()
        return real(**k)
    bot.ex.new_order = order
    bot.step(0); assert bot.ex.pos == 0.02 and not bot.ex.stops
    bot.step(.5); assert protected_once(bot)


def test_position_listed_by_the_periodic_sync_still_gets_its_stop(bot):
    # The sync writes every exchange position into current_positions, stop or not.
    bot.ex.lost_reply = True
    bot.step(0)
    bot.g["order_manager"].check_open_position("BTCUSDT", None, bot.g["current_positions"])
    assert bot.position() and not bot.ex.stops
    bot.step(.5); assert protected_once(bot) and bot.position()["trade_id"] == str(T0) and len(bot.db) == 1


def test_unprotected_position_listed_by_the_sync_after_a_failed_flatten(bot):
    bot.ex.fail.update(stop=[ConnectionError()] * 3)
    real = bot.ex.new_order
    def order(**k):
        if k.get("reduceOnly"): raise ConnectionError()
        return real(**k)
    bot.ex.new_order = order
    bot.step(0)
    bot.g["order_manager"].check_open_position("BTCUSDT", None, bot.g["current_positions"])
    bot.step(.5); assert protected_once(bot)


def test_entry_flattened_for_lack_of_a_stop_is_not_retried(bot):
    bot.ex.fail["stop"] = [ConnectionError()] * 3
    bot.step(0); bot.step(.5)
    assert bot.ex.pos == 0 and bot.ex.sent == 2 and not bot.g["entry_retrier"].pending


def test_refusals_are_final(bot):
    bot.ex.fail["order"] = [ClientError(400, -2019, "Margin is insufficient.", {})]
    bot.step(0); bot.step(.5); assert bot.ex.sent == 0


def test_abandoned_after_15_minutes_with_few_alerts(bot):
    bot.ex.fail["price"] = [ConnectionError()] * 100
    for i in range(40): bot.step(.5 * i)
    assert bot.ex.sent == 0 and not bot.g["entry_retrier"].pending and len(bot.alerts) == 2


def test_failed_stop_move_is_retried_before_the_next_bar(bot):
    bot.step(0)
    bot.row["close"], bot.due = 52000., True
    bot.ex.fail["stop"] = [ConnectionError()]
    bot.step(240); assert list(bot.ex.stops.values()) == [49000]   # old stop kept
    bot.step(240.5); assert list(bot.ex.stops.values()) == [50800] and not bot.g["_pending_trail"]


def test_pending_stop_move_is_dropped_when_the_position_closes(bot):
    bot.step(0)
    bot.g["_pending_trail"]["BTCUSDT"] = ("old", 50800.)
    bot.step(1); assert not bot.g["_pending_trail"] and list(bot.ex.stops.values()) == [49000]
