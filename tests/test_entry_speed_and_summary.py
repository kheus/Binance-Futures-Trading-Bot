"""The stop follows an entry at once, and the daily summary works with a position open."""
import ast
import logging
import os
import types
from datetime import datetime

import pytest

from src.trade_execution import ultra_aggressive_trailing as uat
from test_entry_retry import Exchange, bot, protected_once  # noqa: F401 (bot is a fixture)

MAIN = os.path.join(os.path.dirname(__file__), "..", "src", "processing_core", "main_bot.py")


def test_no_rules_download_between_the_entry_and_its_stop(bot, monkeypatch):
    calls = []
    for name in ("exchange_info", "new_order", "sign_request"):
        real = getattr(Exchange, name)
        monkeypatch.setattr(Exchange, name, lambda self, *a, _n=name, _r=real, **k: (calls.append(_n), _r(self, *a, **k))[1])
    bot.step(0)
    assert protected_once(bot)
    assert calls.count("exchange_info") == 1
    assert calls[calls.index("new_order"):][:2] == ["new_order", "sign_request"]


def test_rules_are_refreshed_hourly_and_survive_a_failed_refresh(monkeypatch):
    ex, now = Exchange(), [1000.0]
    monkeypatch.setattr(uat.time, "time", lambda: now[0])
    first = uat.get_exchange_precision(ex, "BTCUSDT")
    ex.fail["exchange_info"] = [ConnectionError()]
    assert uat.get_exchange_precision(ex, "BTCUSDT") == first and ex.fail["exchange_info"]  # not even asked
    now[0] += uat.RULES_TTL + 1
    assert uat.get_exchange_precision(ex, "BTCUSDT") == first and not ex.fail["exchange_info"]  # asked, failed, kept
    other = Exchange()
    other.fail["exchange_info"] = [ConnectionError()]
    assert "min_notional" not in uat.get_exchange_precision(other, "BTCUSDT")  # never read: the entry is refused


@pytest.mark.parametrize("amt,notional,pnl,text", [
    ("0.285", "453.0132", "-15.9999", "LONG ETHUSDT 0.285 @ 1645.66 · unrealized -16.00 · stop 1576.81"),
    ("-0.5", "-800", "10", "SHORT ETHUSDT 0.5 @ 1620.00 · unrealized +10.00 · stop 1576.81")])
def test_daily_summary_with_an_open_position(amt, notional, pnl, text):
    position = dict(symbol="ETHUSDT", positionAmt=amt, notional=notional, unrealizedProfit=pnl)  # no entryPrice
    account = dict(assets=[dict(asset="USDT", walletBalance="4978.98", availableBalance="4800")], positions=[position])
    g = dict(IS_TESTNET=True, datetime=datetime, client=types.SimpleNamespace(account=lambda **k: account),
             ts_manager=types.SimpleNamespace(stops={"ETHUSDT": types.SimpleNamespace(stop_loss_price=1576.81, active=True)}),
             _refresh_guard=lambda: None, risk_state=dict(cumulative_pnl=0.0),
             drawdown_guard=types.SimpleNamespace(summary=lambda: "guard"), TREND_MODE=False)
    tree = ast.parse(open(MAIN, encoding="utf-8").read())
    tree.body = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_daily_summary_text"]
    exec(compile(tree, MAIN, "exec"), g)
    assert text in g["_daily_summary_text"]()


def test_raw_responses_and_signed_urls_stay_out_of_the_console():
    tree = ast.parse(open(MAIN, encoding="utf-8").read())
    line = next(n for n in tree.body if isinstance(n, ast.Expr) and "console_handler.addFilter" in ast.unparse(n))
    keep = eval(compile(ast.Expression(line.value.args[0]), MAIN, "eval"), {"logging": logging})
    record = lambda level, msg: logging.LogRecord("root", level, "", 0, msg, None, None)
    assert not keep(record(logging.DEBUG, "raw response from server:{...}"))
    assert not keep(record(logging.DEBUG, "url: https://x/fapi?signature=abc"))
    assert keep(record(logging.DEBUG, "other")) and keep(record(logging.ERROR, "url: broken"))
