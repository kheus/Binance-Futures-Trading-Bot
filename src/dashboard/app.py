"""Read-only web dashboard for the trading bot.

    python -m src.dashboard.app            (from the project root, with BOT_DB_NAME set)
    -> http://127.0.0.1:8050

It only READS: the Binance account (balance, positions, protective stops), the bot's
database (trades) and its log file. It never places or cancels an order, and it listens on
127.0.0.1 only, so it is not reachable from the network. API keys never leave the server.
"""
import os
import re
import socket
import threading
import time
from collections import deque
from datetime import datetime, timezone

import yaml
from flask import Flask, jsonify, send_from_directory
from binance.um_futures import UMFutures

from src.database.db_handler import execute_query, DBNAME, LIGHT
from src.trade_execution.trend_breakout import (
    TrendParams, add_indicators, klines_to_closed_df, entry_signal, interval_ms,
)

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
STATIC = os.path.join(os.path.dirname(__file__), "static")
LOG_FILE = os.path.join(ROOT, "logs", "main_bot.log")
HOST, PORT = "127.0.0.1", int(os.getenv("DASHBOARD_PORT", "8050"))

with open(os.path.join(ROOT, "config", "config.yaml"), encoding="utf-8-sig") as f:
    CONFIG = yaml.safe_load(f)
BINANCE = CONFIG["binance"]
STRATEGY_CFG = CONFIG.get("strategy") or {}
STRATEGY = STRATEGY_CFG.get("name", "trend_breakout")
PARAMS = TrendParams.from_config(STRATEGY_CFG)
SYMBOLS = BINANCE["symbols"]
CAPITAL = float(BINANCE["capital"])
IS_TESTNET = "testnet" in BINANCE["base_url"]

if LIGHT:  # same SQLite file as the bot: this process must never be able to write to it
    execute_query("PRAGMA query_only = ON")

client = UMFutures(key=BINANCE["api_key"], secret=BINANCE["api_secret"], base_url=BINANCE["base_url"])
app = Flask(__name__, static_folder=None)
app.config["SEND_FILE_MAX_AGE_DEFAULT"] = 0  # always serve the current JS/CSS

# ---------------------------------------------------------------- small TTL cache
_cache, _cache_lock = {}, threading.Lock()


def cached(key, ttl, fn):
    """Binance has rate limits and several browser tabs may poll: reuse recent answers."""
    now = time.time()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    value = fn()
    with _cache_lock:
        _cache[key] = (now, value)
    return value


def _f(x, default=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def _iso(dt):
    return dt.astimezone(timezone.utc).isoformat() if dt else None


# ---------------------------------------------------------------- log reading
LOG_TS = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}),\d{3} - (\w+) - (.*)$")
# Lines worth showing in the activity feed, with a short French label.
EVENTS = [
    (re.compile(r"breakout signal: (BUY|SELL)"), "signal"),
    (re.compile(r"\[Trend\] \w+ \w+ bar closed"), "eval"),
    (re.compile(r"Trade executed"), "entry"),
    (re.compile(r"Position closed"), "exit"),
    (re.compile(r"stop trailed to"), "trail"),
    (re.compile(r"\[RiskGuard\]|\[DrawdownGuard\]"), "risk"),
    (re.compile(r"CrashProtector|CRASH"), "crash"),
    (re.compile(r"Emergency|flattening|flattened"), "emergency"),
    (re.compile(r"\[Strategy\] trend_breakout"), "start"),
    (re.compile(r"Restored trailing stop"), "restore"),
]
NOISE = re.compile(r"Telegram|api\.telegram|raw response|\[Price Fetch\] Inserted")


def _tail_lines(path, max_bytes=3_000_000):
    """Last lines of the log (reads only the end of the file)."""
    try:
        size = os.path.getsize(path)
        with open(path, "rb") as fh:
            fh.seek(max(0, size - max_bytes))
            data = fh.read().decode("utf-8", errors="replace")
        lines = data.splitlines()
        return lines[1:] if size > max_bytes else lines
    except OSError:
        return []


def read_log():
    events, problems = deque(maxlen=60), deque(maxlen=30)
    last_line_ts = last_eval_ts = last_start_ts = None
    halted = False
    for line in _tail_lines(LOG_FILE):
        m = LOG_TS.match(line.lstrip("\ufeff"))
        if not m:
            continue
        ts_s, level, msg = m.groups()
        ts = datetime.strptime(ts_s, "%Y-%m-%d %H:%M:%S")
        last_line_ts = ts
        if "[Trend]" in msg and "bar closed" in msg:
            last_eval_ts = ts
        if NOISE.search(msg):
            continue
        for rx, kind in EVENTS:
            if rx.search(msg):
                if kind == "start":
                    last_start_ts, halted = ts, False
                events.append({"time": ts_s, "kind": kind, "text": msg})
                break
        if "Max drawdown breached" in msg:
            halted = True
        if level in ("WARNING", "ERROR", "CRITICAL"):
            problems.append({"time": ts_s, "level": level, "text": msg[:400]})
    local = lambda d: d.astimezone().isoformat() if d else None  # log times are local time
    return {
        "events": list(reversed(events)),
        "problems": list(reversed(problems)),
        "last_line": local(last_line_ts),
        "last_eval": local(last_eval_ts),
        "last_start": local(last_start_ts),
        "halted": halted,
    }


# ---------------------------------------------------------------- data builders
def account_snapshot():
    acc = client.account()
    usdt = next((a for a in acc.get("assets", []) if a["asset"] == "USDT"), {})
    positions = []
    for p in client.get_position_risk():
        amt = _f(p.get("positionAmt"))
        if amt == 0:
            continue
        sym = p["symbol"]
        algo = client.sign_request("GET", "/fapi/v1/openAlgoOrders", {"symbol": sym})
        stops = [{"price": _f(o.get("triggerPrice")), "qty": _f(o.get("quantity")),
                  "bot": str(o.get("clientAlgoId", "")).startswith("TS"), "type": o.get("orderType") or o.get("type")}
                 for o in (algo if isinstance(algo, list) else [])]
        entry, mark, qty = _f(p.get("entryPrice")), _f(p.get("markPrice")), abs(amt)
        long = amt > 0
        stop = next((s["price"] for s in stops if s["bot"]), stops[0]["price"] if stops else None)
        at_stop = None if stop is None else (stop - entry) * qty * (1 if long else -1)
        positions.append({
            "symbol": sym, "side": "long" if long else "short", "qty": qty, "entry": entry, "mark": mark,
            "upnl": _f(p.get("unRealizedProfit")), "notional": abs(_f(p.get("notional"))),
            "liquidation": _f(p.get("liquidationPrice")) or None, "stop": stop, "stops": stops,
            "pnl_at_stop": at_stop,   # negative = risk still open, positive = profit locked by the stop
        })
    return {
        "wallet": _f(usdt.get("walletBalance")), "unrealized": _f(usdt.get("unrealizedProfit")),
        "available": _f(usdt.get("availableBalance")), "margin_balance": _f(usdt.get("marginBalance")),
        "positions": positions,
    }


def guard_snapshot():
    """Drawdown guard state written by the bot (risk_guard table), or None before its first check."""
    try:
        rows = execute_query("SELECT tier, halted, drawdown, peak_equity, bot_equity, halted_at, updated_at "
                             "FROM risk_guard WHERE id = 1", fetch=True)
    except Exception:
        return None
    if not rows:
        return None
    tier, halted, dd, peak, eq, halted_at, upd = rows[0]
    return {"tier": tier, "halted": bool(halted), "drawdown": _f(dd), "peak": _f(peak), "equity": _f(eq, None),
            "halted_at": _iso(halted_at), "updated": _iso(upd),
            "reduce_at": BINANCE.get("drawdown_reduce_pct", 0.20), "reduced_risk": BINANCE.get("reduced_risk_per_trade", 0.01),
            "halt_at": BINANCE.get("max_drawdown_pct", 0.35), "risk": BINANCE.get("risk_per_trade", 0.01)}


def health(log):
    kafka = None if LIGHT else False  # None: light mode runs without Kafka
    try:
        if not LIGHT:
            with socket.create_connection(("127.0.0.1", 9092), timeout=0.5):
                kafka = True
    except OSError:
        pass
    candles = {}
    try:
        for sym, ts in execute_query("SELECT symbol, max(timestamp) FROM price_data GROUP BY symbol", fetch=True):
            if sym in SYMBOLS and ts:
                candles[sym] = datetime.fromtimestamp(int(ts) / 1000, timezone.utc).isoformat()
    except Exception:
        pass
    return {"kafka": kafka, "candles": candles, "bot_last_log": log["last_line"],
            "last_eval": log["last_eval"], "last_start": log["last_start"],
            "halted": bool((cached("guard", 10, guard_snapshot) or {}).get("halted"))}


def trades_snapshot():
    rows = execute_query(
        """SELECT trade_id, symbol, side, quantity, price, exit_price, stop_loss, pnl, status,
                  timestamp, closed_at, strategy
           FROM trades ORDER BY timestamp DESC LIMIT 500""", fetch=True)
    trades = [{
        "trade_id": r[0], "symbol": r[1], "side": "long" if str(r[2]).lower() in ("buy", "long") else "short",
        "qty": _f(r[3]), "entry": _f(r[4]), "exit": _f(r[5], None), "stop": _f(r[6], None),
        "pnl": _f(r[7], None), "status": "closed" if str(r[8]).upper() == "CLOSED" else "open",
        "opened": _iso(r[9]), "closed": _iso(r[10]), "strategy": r[11] or "inconnue",
    } for r in rows]
    return trades


def strategy_snapshot():
    now_ms = int(time.time() * 1000)
    out = []
    for sym in SYMBOLS:
        kl = client.klines(symbol=sym, interval=PARAMS.timeframe, limit=min(1500, PARAMS.min_bars + 2))
        closed = add_indicators(klines_to_closed_df(kl, now_ms), PARAMS)
        last = closed.iloc[-1]
        forming = kl[-1] if int(kl[-1][6]) >= now_ms else None
        price = _f(forming[4]) if forming else _f(last["close"])
        bars = [{"t": int(r.open_time), "o": r.open, "h": r.high, "l": r.low, "c": r.close,
                 "ema": None if r.ema != r.ema else r.ema,
                 "hi": None if r.don_hi != r.don_hi else r.don_hi,
                 "lo": None if r.don_lo != r.don_lo else r.don_lo} for r in closed.tail(120).itertuples()]
        if forming:
            bars.append({"t": int(forming[0]), "o": _f(forming[1]), "h": _f(forming[2]), "l": _f(forming[3]),
                         "c": _f(forming[4]), "ema": None, "hi": None, "lo": None, "forming": True})
        ema, hi, lo = float(last["ema"]), float(last["don_hi"]), float(last["don_lo"])
        # Next bar's breakout levels = extremes of the last `donchian` CLOSED bars.
        next_hi = float(closed["high"].tail(PARAMS.donchian).max())
        next_lo = float(closed["low"].tail(PARAMS.donchian).min())
        regime = "up" if float(last["close"]) > ema else "down"
        trigger = next_hi if regime == "up" else next_lo
        out.append({
            "symbol": sym, "price": price, "close": float(last["close"]), "ema": ema, "atr": float(last["atr"]),
            "don_hi": hi, "don_lo": lo, "next_hi": next_hi, "next_lo": next_lo,
            "regime": regime, "trigger": trigger,
            "distance_pct": (trigger - price) / price * 100 if regime == "up" else (price - trigger) / price * 100,
            "signal_last_bar": entry_signal(last),
            "last_close_time": int(last["close_time"]),
            "next_close_time": int(last["close_time"]) + interval_ms(PARAMS.timeframe),
            "bars": bars,
        })
    return out


# ---------------------------------------------------------------- routes
@app.route("/")
def index():
    return send_from_directory(STATIC, "index.html")


@app.route("/static/<path:name>")
def static_files(name):
    return send_from_directory(STATIC, name)


@app.route("/api/overview")
def api_overview():
    log = cached("log", 5, read_log)
    try:
        account = cached("account", 10, account_snapshot)
        account_error = None
    except Exception as e:
        account, account_error = None, str(e)
    return jsonify({
        "server_time": datetime.now(timezone.utc).isoformat(),
        "network": "testnet" if IS_TESTNET else "live",
        "database": DBNAME,
        "config": {
            "symbols": SYMBOLS, "capital": CAPITAL, "leverage": BINANCE.get("leverage"),
            "risk_per_trade": BINANCE.get("risk_per_trade", 0.01),
            "max_concurrent_trades": BINANCE.get("max_concurrent_trades", 1),
            "max_drawdown_pct": BINANCE.get("max_drawdown_pct", 0.05),
            "strategy": STRATEGY, "params": PARAMS.__dict__,
        },
        "account": account, "account_error": account_error,
        "health": health(log),
        "guard": cached("guard", 10, guard_snapshot),
        "events": log["events"], "problems": log["problems"],
    })


@app.route("/api/trades")
def api_trades():
    return jsonify(cached("trades", 10, trades_snapshot))


@app.route("/api/strategy")
def api_strategy():
    try:
        return jsonify(cached("strategy", 60, strategy_snapshot))
    except Exception as e:
        return jsonify({"error": str(e)}), 502


if __name__ == "__main__":
    print(f"Dashboard: http://{HOST}:{PORT}  (database {DBNAME}, {'testnet' if IS_TESTNET else 'LIVE'})")
    app.run(host=HOST, port=PORT, threaded=True, debug=False)
