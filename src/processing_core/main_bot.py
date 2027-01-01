import eventlet
eventlet.monkey_patch()
import asyncio
import yaml
import pandas as pd
import talib
import logging
from logging.handlers import RotatingFileHandler
from binance.um_futures import UMFutures
from binance.websocket.um_futures.websocket_client import UMFuturesWebsocketClient
from src.data_ingestion.data_formatter import format_candle
def train_or_load_model(*args, **kwargs):
    """Legacy LSTM strategy only. TensorFlow is imported on first use, so the trend strategy runs
    without it (it is heavy, and absent from requirements-server.txt)."""
    from src.processing_core.lstm_model import train_or_load_model as _train_or_load
    return _train_or_load(*args, **kwargs)
## from src.processing_core.signal_generator import DataPreprocessor, check_signal,
from src.trade_execution.order_manager import init_trailing_stop_manager, EnhancedOrderManager, crash_protector
from src.trade_execution.sync_orders import get_current_atr, get_current_adx, sync_binance_trades_with_postgres
from src.database.db_handler import insert_trade, insert_signal, insert_metrics, create_tables, insert_price_data, clean_old_data, update_trade_on_close
from src.processing_core.signal_generator import DataPreprocessor, StrategySelector, check_signal
from src.trade_execution.ultra_aggressive_trailing import TrailingStopManager, get_spread, cancel_bot_conditional_orders
from src.monitoring.metrics import record_trade_metric
from src.monitoring.alerting import send_telegram_alert
from src.performance.net_pnl import net_result, trade_start_ms
from src.trade_execution.entry_retry import EntryRetrier
from src.performance.tracker import performance_tracker_loop, evaluate_signals
from src.processing_core.indicators import calculate_indicators
from src.risk.drawdown_guard import DrawdownGuard, GuardUnavailable
from src.trade_execution.trend_breakout import TrendParams, TrendRunner, entry_signal, trailed_stop
from src.trade_execution.ultra_aggressive_trailing import format_price
import sys
import os
import time
import numpy as np
import threading
import io
import platform
import json
from datetime import datetime
from rich.console import Console
from rich.table import Table
from rich.logging import RichHandler
import psycopg2.pool
import signal
from pathlib import Path
from src.database.db_handler import connection_pool, execute_query, LIGHT, DBNAME

# Initialize rich console for enhanced logging
console = Console()

# Force UTF-8 encoding
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8-sig")
sys.stderr.reconfigure(encoding="utf-8-sig")


# === Dossier de logs ===
os.makedirs("logs", exist_ok=True)

# === Fichier log spécifique à main_bot ===
log_file = "logs/main_bot.log"
file_handler = RotatingFileHandler(log_file, maxBytes=2_000_000, backupCount=5)
file_formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
file_handler.setFormatter(file_formatter)
# DEBUG includes every raw Binance response: at that level the 2 MB file rotated every few
# minutes and the trade history in it was lost. The console window keeps DEBUG.
file_handler.setLevel(logging.INFO)

# === Console avec couleurs (via rich) ===
console_handler = RichHandler(rich_tracebacks=True, markup=True)
console_formatter = logging.Formatter("%(message)s")
console_handler.setFormatter(console_formatter)
# Binance's raw responses stay out of the console: rendering the 900 KB list of trading rules took
# rich 7 s on the server, twice between an entry and its stop. The URLs carry request signatures.
console_handler.addFilter(lambda r: r.levelno > logging.DEBUG
                          or not str(r.msg).startswith(("raw response from server:", "url: ")))

# === Configuration globale du logging ===
logging.basicConfig(
    level=logging.DEBUG,  # ← Affiche tout, même DEBUG
    handlers=[file_handler, console_handler],
    encoding="utf-8-sig",
    # lstm_model (imported above) already called basicConfig, which made this call a no-op
    # and sent every bot log to logs/lstm_model.log. force=True makes main_bot's setup win.
    force=True
)

# === Logger spécifique à ce module ===
logger = logging.getLogger("main_bot")

# Réduction du bruit de certains modules
logging.getLogger('socketio').setLevel(logging.CRITICAL)
logging.getLogger('werkzeug').setLevel(logging.WARNING)
logging.getLogger('engineio').setLevel(logging.CRITICAL)


# Load configuration
project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
config_path = os.path.join(project_root, 'config', 'config.yaml')
kafka_config_path = os.path.join(project_root, 'config', 'kafka_config_local.yaml')

# Light mode (BOT_LIGHT=1) runs without Kafka and PostgreSQL: the trend strategy already reads its
# prices from Binance directly, Kafka only fed the legacy indicators.
for config_file in [config_path] if LIGHT else [config_path, kafka_config_path]:
    if not os.path.exists(config_file):
        logger.error(f"❌ [Config Error] Configuration file not found: {config_file}")
        raise FileNotFoundError(f"Configuration file not found: {config_file}")

try:
    with open(config_path, 'r', encoding='utf-8') as f:
        config = yaml.safe_load(f)
    kafka_config = None
    if not LIGHT:
        with open(kafka_config_path, 'r', encoding='utf-8') as f:
            kafka_config = yaml.safe_load(f)
except Exception as e:
    logger.error(f"❌ [Config Error] Failed to load configuration files: {e}")
    raise

required_top_level_keys = ["binance"]
for key in required_top_level_keys:
    if key not in config or not config[key]:
        logger.error(f"❌ [Config Error] Missing or invalid key in config.yaml: {key}")
        raise ValueError(f"Missing or invalid key in config.yaml: {key}")

binance_config = config["binance"]
required_binance_keys = ["symbols", "timeframe", "capital", "leverage"]
for key in required_binance_keys:
    if key not in binance_config or not binance_config[key]:
        logger.error(f"❌ [Config Error] Missing or invalid '{key}' under 'binance' in config.yaml")
        raise ValueError(f"Missing or invalid '{key}' under 'binance' in config.yaml")

SYMBOLS = binance_config["symbols"]
TIMEFRAME = binance_config["timeframe"]
CAPITAL = binance_config["capital"]
LEVERAGE = binance_config["leverage"]
KAFKA_BOOTSTRAP = None if LIGHT else kafka_config["kafka"]["bootstrap_servers"]
MODEL_UPDATE_INTERVAL = 600  # 10 minutes pour réentraînement plus fréquent
METRICS_UPDATE_INTERVAL = 300  # 5 minutes
TRAILING_UPDATE_INTERVAL = binance_config.get("trailing_update_interval", 10)  # Default to 10 seconds
PRICE_FETCH_INTERVAL = 60  # Fetch 1-minute candles every 60 seconds
MAX_CONCURRENT_TRADES = binance_config.get("max_concurrent_trades", 1)  # Limite de trades simultanés
RISK_PER_TRADE = binance_config.get("risk_per_trade", 0.01)  # fraction of capital risked per trade
# Two-tier drawdown guard (src/risk/drawdown_guard.py), measured from the equity peak and stored
# in PostgreSQL: risk drops to REDUCED_RISK past DRAWDOWN_REDUCE, entries halt past DRAWDOWN_HALT.
DRAWDOWN_REDUCE = binance_config.get("drawdown_reduce_pct", 0.20)
REDUCED_RISK = binance_config.get("reduced_risk_per_trade", 0.01)
DRAWDOWN_HALT = binance_config.get("max_drawdown_pct", 0.35)
GUARD_CHECK_SECONDS = 300

# Strategy selection. "trend_breakout" (default) = 4h EMA200 regime + Donchian breakout with
# ATR stops (src/trade_execution/trend_breakout.py). "lstm" = the legacy LSTM/indicator
# signal path, kept for comparison only: a walk-forward replay showed it loses money.
strategy_config = config.get("strategy") or {}
STRATEGY = strategy_config.get("name", "trend_breakout")
TREND_MODE = STRATEGY == "trend_breakout"
TREND_PARAMS = TrendParams.from_config(strategy_config) if TREND_MODE else None
TREND_POLL_SECONDS = 30
TREND_MAX_ENTRY_DELAY_MS = 15 * 60 * 1000  # never enter on a bar that closed longer ago
if LIGHT:
    if not TREND_MODE:
        raise ValueError("Light mode only supports strategy trend_breakout")
    # Testnet and real-money trades must never share a file (they would share the drawdown guard).
    if ("testnet" in binance_config["base_url"]) != DBNAME.endswith("_testnet"):
        raise ValueError(f"BOT_DB_NAME '{DBNAME}' does not match {binance_config['base_url']}: "
                         f"use trading_bot_testnet on the testnet, trading_bot for real money")
DAILY_SUMMARY_HOUR = int((config.get("telegram") or {}).get("daily_summary_hour", 8))  # local time

# Realized PnL since this process started - information only (alerts, daily summary). The
# drawdown guard itself is persistent and lives in drawdown_guard (see _refresh_guard).
risk_state = {"cumulative_pnl": 0.0}

def _record_realized_pnl(pnl):
    risk_state["cumulative_pnl"] += pnl
    _refresh_guard()


def _refresh_guard():
    try:
        drawdown_guard.refresh()
    except GuardUnavailable as e:
        logger.error(f"❌ [DrawdownGuard] Check failed: {e}")
    except NameError:
        pass  # guard not created yet (startup sync)

# Websocket host must match the REST network: a testnet listen key is unknown on the live
# stream host (and vice versa), so the user-data stream silently never delivers fills.
IS_TESTNET = "testnet" in binance_config["base_url"]
WS_STREAM_URL = "wss://fstream.binancefuture.com" if IS_TESTNET else "wss://fstream.binance.com"

# Initialize Binance client
try:
    client = UMFutures(
        key=binance_config["api_key"],
        secret=binance_config["api_secret"],
        base_url=binance_config["base_url"]
    )
except Exception as e:
    logger.error(f"❌ [Binance Client] Failed to initialize client: {e}")
    raise

def _apply_exchange_leverage():
    """Set the configured leverage on Binance for every symbol. The strategy already caps
    notional at max_leverage x capital; a matching exchange leverage makes Binance itself reject
    anything bigger (sizing bug, bad price), independently of this code, and moves the
    liquidation price far from the stop."""
    for symbol in SYMBOLS:
        try:
            r = client.change_leverage(symbol=symbol, leverage=int(LEVERAGE), recvWindow=10000)
            logger.info(f"[Leverage] {symbol} exchange leverage set to {r.get('leverage')}x")
        except Exception as e:
            logger.error(f"❌ [Leverage] Could not set {symbol} leverage to {LEVERAGE}x: {e}")
            send_telegram_alert(f"⚠️ Could not set {symbol} leverage to {LEVERAGE}x on Binance: {e}")


_apply_exchange_leverage()

# Initialize trailing stop manager and order manager
# Tables must exist before the restore/sync below reads them (on a fresh database these ran
# before main() created the schema and failed).
create_tables()
drawdown_guard = DrawdownGuard(client, CAPITAL, RISK_PER_TRADE, execute_query, alert=send_telegram_alert,
                               reduce_at=DRAWDOWN_REDUCE, reduced_risk=REDUCED_RISK, halt_at=DRAWDOWN_HALT)
try:
    drawdown_guard.refresh()
    logger.info(f"[DrawdownGuard] {drawdown_guard.summary()}")
except GuardUnavailable as e:
    logger.error(f"❌ [DrawdownGuard] Initial check failed (entries blocked until it succeeds): {e}")
if TREND_MODE:
    trend_runner = TrendRunner(client, TREND_PARAMS)
    # The strategy owns the stop: ATR-based level, no fixed take-profit, trailed once per
    # closed bar by trend_strategy_loop (not by the 5% / ATR-5m built-in trailing).
    ts_manager = init_trailing_stop_manager(client, stop_policy=trend_runner.stop_policy,
                                            take_profit_pct=None, auto_trail=False)
    # The restore above may have cached bars; clear them so trend_strategy_loop evaluates
    # (and logs) every symbol on its first pass.
    trend_runner.last_row.clear()
    logger.info(f"[Strategy] trend_breakout {TREND_PARAMS}")
else:
    trend_runner = None
    ts_manager = init_trailing_stop_manager(client)
    logger.warning("[Strategy] Legacy LSTM strategy selected")
order_manager = EnhancedOrderManager(client, SYMBOLS)

# Synchronisation initiale des trades
logger.info("[MainBot] Syncing Binance trades with PostgreSQL and internal tracker... 🚀")
current_positions = {symbol: None for symbol in SYMBOLS}
try:
    sync_binance_trades_with_postgres(client, SYMBOLS, ts_manager, current_positions)
except psycopg2.pool.PoolError as e:
    logger.error(f"❌ [MainBot] Failed to sync trades due to connection pool exhaustion: {e}")
    send_telegram_alert(f"Failed to sync trades: connection pool exhausted")
    raise
logger.info("[MainBot] Initial trade sync completed. ✅")
logger.debug(f"[MainBot] Current positions after sync: {current_positions}")

# Initialize Kafka consumer
try:
    if LIGHT:
        consumer = None
        logger.info(f"[Light] Running without Kafka and PostgreSQL, database file: {connection_pool.path}")
    else:
        from confluent_kafka import Consumer
        consumer = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": "trading_bot_group",
            "auto.offset.reset": "latest",
            "security.protocol": "PLAINTEXT"
        })
        logger.info(f"[Kafka] Consumer initialized with bootstrap servers: {KAFKA_BOOTSTRAP} 🛠️")
except Exception as e:
    logger.error(f"❌ [Kafka] Failed to initialize consumer: {e}")
    raise

# Orders that take us OUT of a position: protective stops, take-profits, and the bot's own
# reduce-only closes. Binance reports the bot's stops as STOP_MARKET (not
# TRAILING_STOP_MARKET), so matching on the order type alone missed every stop fill and
# booked it as a brand-new entry.
EXIT_ORDER_TYPES = {"STOP_MARKET", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET", "STOP", "TAKE_PROFIT"}
EXIT_CLIENT_ID_PREFIXES = ("close", "emrgclose", "TS", "tp_")

# Several paths can observe the same close (websocket fill, trailing-stop poller, close
# signal, crash protector). The lock + "take the position out of current_positions first"
# in _close_tracked_position guarantees each close is booked exactly once.
_close_lock = threading.Lock()


def _is_long(side):
    """current_positions/DB use both 'buy'/'sell' and 'long'/'short' - accept either."""
    return str(side).lower() in ("buy", "long")


def _current_price(symbol):
    return float(client.ticker_price(symbol=symbol)['price'])


def _exchange_has_position(symbol):
    positions = client.get_position_risk(symbol=symbol)
    return any(p['symbol'] == symbol and float(p['positionAmt']) != 0 for p in positions)


def _close_tracked_position(symbol, exit_price, source):
    """Book the close of the position tracked for `symbol`: DB update, drawdown guard,
    cancel any remaining protective stop. Returns the PnL, or None if nothing was tracked
    (e.g. another path already booked this close)."""
    with _close_lock:
        position = current_positions.get(symbol)
        current_positions[symbol] = None
    ts_manager.close_position(symbol)  # cancels the tracked stop/TP order, if any
    _sweep_bot_stops_if_flat(symbol)
    if not position:
        return None
    trade_id = position.get('trade_id')
    # Net of real fees and funding (estimated when the fills can't be read).
    result = net_result(client, symbol, position['side'], position['price'], exit_price, position['quantity'],
                        trade_start_ms(trade_id))
    pnl, exit_price = result["net"], result["exit_price"]
    if trade_id:
        execute_query(
            "UPDATE trades SET status = 'CLOSED', exit_price = %s, pnl = %s, closed_at = NOW() WHERE trade_id = %s",
            (exit_price, pnl, trade_id)
        )
    _record_realized_pnl(pnl)
    logger.info(f"[{source}] Position closed for {symbol}, trade_id={trade_id}, exit={exit_price}, net PNL={pnl:.4f} "
                f"(gross {result['gross']:.4f}, fees {result['fees']:.4f}, funding {result['funding']:+.4f}, "
                f"{'exact' if result['exact'] else 'estimated'})")
    side = "LONG" if _is_long(position['side']) else "SHORT"
    send_telegram_alert(
        f"{'✅' if pnl >= 0 else '❌'} Closed {side} {symbol}: entry {float(position['price']):g} → exit {float(exit_price):g}\n"
        f"Net PnL {pnl:+.2f} USDT ({pnl / CAPITAL * 100:+.1f}% of capital), "
        f"gross {result['gross']:+.2f}, fees {result['fees']:.2f}, funding {result['funding']:+.2f}"
        f"{'' if result['exact'] else ' (estimated)'}\n"
        f"Realized since bot start: {risk_state['cumulative_pnl']:+.2f} USDT\n"
        f"{drawdown_guard.summary()}"
    )
    return pnl


# The position endpoint can lag a fresh fill by ~1s (seen on testnet): a single "no position"
# read right after an entry made the bot book a fake close and cancel the stop of a live
# position. Never conclude "flat" from one read.
FLAT_CONFIRM_DELAY = 3


def _confirmed_flat(symbol):
    if _exchange_has_position(symbol):
        return False
    time.sleep(FLAT_CONFIRM_DELAY)
    return not _exchange_has_position(symbol)


def _sweep_bot_stops_if_flat(symbol):
    """Safety net: once the exchange position is flat, no bot stop (clientAlgoId TS...) may stay
    open - one left behind would wait silently and could act on the NEXT position."""
    try:
        if _confirmed_flat(symbol):
            swept = cancel_bot_conditional_orders(client, symbol)
            if swept:
                logger.warning(f"[Cleanup] Cancelled {swept} orphaned bot stop(s) for {symbol}")
    except Exception as e:
        logger.error(f"[Cleanup] Orphaned stop sweep failed for {symbol}: {e}")


def _fill_price(order):
    """'ap' (avg price) is the string "0" until filled - a truthy string, which is why
    `order['ap'] or order['p']` never fell back. Parse each candidate as a number."""
    for key in ("ap", "L", "p"):
        try:
            value = float(order.get(key) or 0)
        except (TypeError, ValueError):
            value = 0.0
        if value > 0:
            return value
    return None


def handle_order_update(message):
    try:
        logger.debug(f"[WebSocket] Received message: {message}")
        if message.get('e') != 'ORDER_TRADE_UPDATE':
            return
        order = message['o']
        symbol = order['s']
        status = order['X'].lower()
        order_type = order['o']
        client_id = order.get('c', '') or ''
        order_id = str(order['i'])
        is_exit = (
            bool(order.get('R'))            # reduce-only
            or bool(order.get('cp'))        # close-position
            or order_type in EXIT_ORDER_TYPES
            or client_id.startswith(EXIT_CLIENT_ID_PREFIXES)
        )
        logger.debug(f"[WebSocket] {symbol} order {order_id} ({order_type}, client_id={client_id}) status={status} exit={is_exit}")

        if status == 'filled':
            price = _fill_price(order)
            if is_exit:
                # A stop / TP / close filled. A partial reduce (position still open) is not a close.
                if _exchange_has_position(symbol):
                    logger.info(f"[WebSocket] Partial exit fill for {symbol} (order {order_id}), position still open")
                    return
                exit_price = price or _current_price(symbol)
                _close_tracked_position(symbol, exit_price, source="WebSocket")
            elif client_id.startswith("trade_"):
                # The bot's own entry: place_enhanced_order already tracks it, inserts it and
                # attaches its stop. Re-inserting/re-stopping it here created duplicates.
                logger.debug(f"[WebSocket] Own entry fill for {symbol} ({client_id}), already handled by the order path")
            else:
                # Entry placed outside the bot (e.g. manually): adopt it and protect it.
                side = 'long' if order['S'].upper() == 'BUY' else 'short'
                quantity = float(order.get('z') or order['q'])
                trade_id = client_id or str(order['T'])
                trade_data = {
                    'order_id': order_id,
                    'symbol': symbol,
                    'side': order['S'].lower(),
                    'quantity': quantity,
                    'price': price,
                    'stop_loss': None,
                    'take_profit': None,
                    'timestamp': order['T'],
                    'pnl': 0.0,
                    'is_trailing': False,
                    'trade_id': trade_id
                }
                current_positions[symbol] = {'side': side, 'quantity': quantity, 'price': price, 'trade_id': trade_id}
                if not ts_manager.has_trailing_stop(symbol):
                    stop_id = ts_manager.initialize_trailing_stop(
                        symbol=symbol,
                        entry_price=price,
                        position_type=side,
                        quantity=quantity,
                        atr=get_current_atr(client, symbol),
                        adx=get_current_adx(client, symbol),
                        trade_id=trade_id,
                        leverage=LEVERAGE
                    )
                    if stop_id:
                        trade_data['is_trailing'] = True
                        logger.info(f"[WebSocket] Adopted external entry and attached stop for {symbol}, trade_id={trade_id}")
                    else:
                        logger.error(f"❌ [WebSocket] Failed to attach protective stop for {symbol}, trade_id={trade_id}")
                        send_telegram_alert(f"Failed to attach protective stop for {symbol} - check position manually")
                insert_trade(trade_data)

            table = Table(title=f"Order Filled for {symbol}")
            table.add_column("Field", style="cyan")
            table.add_column("Value", style="magenta")
            table.add_row("Order ID", order_id)
            table.add_row("Type", order_type)
            table.add_row("Side", order['S'].lower())
            table.add_row("Quantity", str(order.get('z') or order['q']))
            table.add_row("Price", f"{price:.4f}" if price else "N/A")
            table.add_row("Exit", str(is_exit))
            console.log(table)

        elif status in ('canceled', 'rejected', 'expired'):
            # Our own stop replacement cancels the previous stop on purpose - only the ACTIVE
            # stop disappearing is a problem. Never drop the tracker here: that would cancel
            # the stop that is still protecting the position.
            stop = ts_manager.stops.get(symbol)
            if stop and stop.active and str(stop.trailing_stop_order_id) == order_id:
                logger.critical(f"[WebSocket] Active protective stop {order_id} for {symbol} was {status}!")
                send_telegram_alert(f"🚨 Protective stop for {symbol} was {status} - position may be unprotected, check manually")
    except Exception as e:
        logger.error(f"❌ [WebSocket] Error handling order update: {str(e)}")
        send_telegram_alert(f"WebSocket order update error: {str(e)}")

def _on_ws_message(_socket_manager, raw_message):
    """binance-futures-connector 4.x delivers raw JSON strings to the client's on_message."""
    try:
        message = json.loads(raw_message)
    except (TypeError, ValueError):
        logger.warning(f"[WebSocket] Non-JSON message ignored: {raw_message!r:.200}")
        return
    if isinstance(message, dict):
        handle_order_update(message)


# A listen key expires after 60 min without a keepalive: renew well before that.
LISTEN_KEY_RENEW_SECONDS = 1800


def start_websocket():
    max_retries = 5
    retry_delay = 5
    ws_client = None
    while True:
        try:
            # The message handler MUST be given to the constructor: user_data(...) has no
            # callback parameter (it was swallowed by **kwargs), so fills were never handled.
            ws_client = UMFuturesWebsocketClient(stream_url=WS_STREAM_URL, on_message=_on_ws_message)
            listen_key = client.new_listen_key()['listenKey']
            logger.info("[WebSocket] Listen key obtained")
            ws_client.user_data(listen_key=listen_key, id=1)
            logger.info("[WebSocket] WebSocket client initialized. 🌐")
            max_retries, retry_delay = 5, 5  # healthy again: reset the retry budget
            while True:
                eventlet.sleep(LISTEN_KEY_RENEW_SECONDS)
                try:
                    client.renew_listen_key(listen_key)
                    logger.info("[WebSocket] Listen key renewed. 🔄")
                except Exception as e:
                    logger.error(f"❌ [WebSocket] Failed to renew listen key: {e}")
                    send_telegram_alert(f"Failed to renew WebSocket listen key: {str(e)}")
                    try:
                        ws_client.stop()  # don't leak the old connection before reconnecting
                    except Exception:
                        pass
                    break
        except Exception as e:
            logger.error(f"❌ [WebSocket] Failed to initialize WebSocket: {e}")
            send_telegram_alert(f"WebSocket initialization failed: {str(e)}")
            if max_retries > 0:
                logger.info(f"[WebSocket] Retrying in {retry_delay} seconds... (Attempts left: {max_retries})")
                time.sleep(retry_delay)
                max_retries -= 1
                retry_delay *= 2
            else:
                logger.error("[WebSocket] Max retries reached. WebSocket will not be initialized.")
                send_telegram_alert("WebSocket failed after maximum retries. Please check connectivity.")
                break

async def trailing_stop_updater():
    while True:
        try:
            logger.debug("[Trailing Stop] Updater running, checking positions...")
            logger.debug(f"[Trailing Stop] Current positions: {current_positions}")
            logger.debug(f"[Trailing Stop] Trailing stops: {ts_manager.stops}")
            for symbol in SYMBOLS:
                # Vérifier si la position existe sur Binance
                positions = client.get_position_risk(symbol=symbol)
                position = next((p for p in positions if p['symbol'] == symbol and float(p['positionAmt']) != 0), None)
                trade_id = None
                if current_positions.get(symbol):
                    trade_id = current_positions[symbol].get('trade_id')
                # Position fermée sur Binance
                if current_positions.get(symbol) and not position:
                    if not _confirmed_flat(symbol):
                        continue  # fresh fill not yet visible in the position endpoint
                    # Closed on the exchange (stop/TP hit) without the websocket having booked
                    # it yet - book it here with the current price as best estimate.
                    _close_tracked_position(symbol, _current_price(symbol), source="Trailing Stop")
                    continue

                # Position ouverte sur Binance
                if current_positions.get(symbol) and position:
                    if not trade_id:
                        logger.warning(f"[Trailing Stop] No trade_id in current_positions for {symbol}, skipping update")
                        continue
                    trade_id = str(trade_id).replace('trade_', '')  # Normalize trade_id
                    if TREND_MODE:
                        continue  # stops are trailed by trend_strategy_loop
                    if ts_manager.has_trailing_stop(symbol, trade_id):
                        current_price = order_manager.get_current_price(symbol)
                        if current_price:
                            atr = get_current_atr(client, symbol)
                            spread = get_spread(client, symbol)
                            adx = get_current_adx(client, symbol)
                            ts_manager.update_trailing_stop(symbol, current_price, atr, spread, adx, trade_id=trade_id)
                            if ts_manager.has_trailing_stop(symbol, trade_id):
                                table = Table(title=f"Trailing Stop Update for {symbol}")
                                table.add_column("Field", style="cyan")
                                table.add_column("Value", style="magenta")
                                table.add_row("Symbol", symbol)
                                table.add_row("Current Price", f"{current_price:.4f}")
                                table.add_row("Stop Price", f"{ts_manager.stops[symbol].stop_loss_price:.4f}")
                                table.add_row("Trade ID", trade_id)
                                console.log(table)
                                logger.info(f"[Trailing Stop] Updated trailing stop for {symbol} at price {current_price:.4f}, trade_id={trade_id} 🔄")
                        else:
                            logger.warning(f"[Trailing Stop] Failed to get current price for {symbol}")
                    else:
                        logger.warning(f"[Trailing Stop] No active trailing stop for {symbol}, trade_id={trade_id}")
                elif trade_id and ts_manager.has_trailing_stop(symbol, trade_id):
                    logger.warning(f"[Trailing Stop] Inconsistent state: trailing stop exists for {symbol}, trade_id={trade_id} but no position in current_positions")
                    ts_manager.close_position(symbol)
            await asyncio.sleep(TRAILING_UPDATE_INTERVAL)
        except Exception as e:
            logger.error(f"❌ [Trailing Stop] Error in trailing stop updater: {e}")
            send_telegram_alert(f"Error in trailing stop updater: {str(e)}")
            await asyncio.sleep(TRAILING_UPDATE_INTERVAL)

def _alert_signal_skipped(symbol, action, reason):
    side = "LONG" if action == "buy" else "SHORT"
    send_telegram_alert(f"⚠️ Signal {side} {symbol} not executed: {reason}")


def _enter_position(symbol, action, trade_id, max_leverage=None, quiet=False):
    """Risk-checked market entry with an attached protective stop. Returns the order details
    (also tracked in current_positions and the DB) or None when skipped or failed."""
    order_manager.reset_attempt()
    # One position per symbol: a buy signal while already long used to open a SECOND entry,
    # doubling exposure while the stop only covered the new half. Check the exchange too, in
    # case the local state was cleared.
    if current_positions.get(symbol) or _exchange_has_position(symbol):
        logger.info(f"[RiskGuard] Position already open on {symbol}, skipping {action} signal (no pyramiding/flip)")
        _alert_signal_skipped(symbol, action, f"a position is already open on {symbol}")
        return None
    open_trade_count = sum(1 for p in current_positions.values() if p)
    if open_trade_count >= MAX_CONCURRENT_TRADES:
        logger.info(f"[RiskGuard] Max concurrent trades ({MAX_CONCURRENT_TRADES}) reached, skipping {action} signal for {symbol}")
        _alert_signal_skipped(symbol, action, f"the maximum of {MAX_CONCURRENT_TRADES} open trades is reached")
        return None
    # Risk per trade and the capital it applies to come from the drawdown guard: normal or
    # reduced risk by tier, sized on min(configured capital, bot equity, account equity).
    risk, sizing_capital = drawdown_guard.entry_terms()
    if risk is None:
        logger.warning(f"[RiskGuard] {action} signal for {symbol} not taken: {sizing_capital}")
        order_manager.last_retryable = drawdown_guard.unavailable
        if not (quiet and order_manager.last_retryable):
            _alert_signal_skipped(symbol, action, sizing_capital)
        return None
    # place_enhanced_order sizes the trade from risk_per_trade and the stop that will really be
    # placed, and atomically attaches that stop (or flattens on failure).
    details = order_manager.place_enhanced_order(
        action, symbol, sizing_capital, LEVERAGE, trade_id=str(trade_id),
        risk_per_trade=risk, max_leverage=max_leverage
    )
    if not details:
        logger.error(f"❌ [Order] Failed to place {action} order for {symbol}")
        if not (quiet and order_manager.last_retryable):
            _alert_signal_skipped(symbol, action, (getattr(order_manager, "last_skip_reason", None) or "order placement failed (see the log)")
                                  + (" - retrying" if order_manager.last_retryable else ""))
        return None
    return _book_entry(symbol, action, details)


def _book_entry(symbol, action, details):
    """Track a filled and protected entry in memory and in the DB, and announce it."""
    details['strategy'] = STRATEGY
    current_positions[symbol] = {
        'side': 'long' if action == 'buy' else 'short',
        'quantity': details['quantity'],
        'price': details['price'],
        'trade_id': details['trade_id']
    }
    try:
        insert_trade(details)
        logger.info(f"[Main] Trade inserted for {symbol}: {details['order_id']}")
    except Exception as e:
        logger.error(f"❌ [Main] Failed to insert trade for {symbol}: {e}")
        send_telegram_alert(f"Failed to insert trade for {symbol}: {str(e)}")
    record_trade_metric(details)
    send_telegram_alert(
        f"Trade executed: {action.upper()} {symbol} at {details['price']}, "
        f"qty {details['quantity']}, stop {details['stop_loss']} 💰"
    )
    return details


def _is_protected(symbol):
    """Tracked AND covered by a live stop. current_positions alone proves nothing: the periodic
    sync lists every exchange position there, including one whose stop was never placed."""
    stop = ts_manager.stops.get(symbol)
    return bool(current_positions.get(symbol) and stop and stop.active and stop.trailing_stop_order_id)


def _try_entry(symbol, action, trade_id, quiet):
    try:
        if _enter_position(symbol, action, trade_id, max_leverage=TREND_PARAMS.max_leverage, quiet=quiet):
            return "done"
    except Exception as e:
        logger.error(f"❌ [Trend] {action} entry for {symbol} failed: {e}")
        if _is_protected(symbol):
            return "done"  # filled, protected and tracked: only the bookkeeping failed
        if not quiet:
            _alert_signal_skipped(symbol, action, f"{type(e).__name__}, retrying for up to 15 min")
        return "uncertain" if order_manager.last_uncertain else "retry"
    if order_manager.last_uncertain:
        return "uncertain"
    return "retry" if order_manager.last_retryable else "refused"


def _recover_entry(symbol, action, trade_id):
    if _is_protected(symbol):
        return "done"
    status, details = order_manager.recover_entry(symbol, action, trade_id, LEVERAGE)
    if status == "done":
        logger.warning(f"[Trend] {symbol} entry trade_{trade_id} had been filled: stop attached")
        _book_entry(symbol, action, details)
    return status


entry_retrier = EntryRetrier(_try_entry, _recover_entry, send_telegram_alert, TREND_MAX_ENTRY_DELAY_MS)
_pending_trail = {}  # symbol -> (trade_id, stop) of a stop move that failed, retried every poll


def _trail_stop(symbol, stop, new_stop):
    if ts_manager.move_stop(symbol, new_stop):
        _pending_trail.pop(symbol, None)
        execute_query("UPDATE trades SET stop_loss = %s WHERE trade_id = %s", (new_stop, stop.trade_id))
        logger.info(f"[Trend] {symbol} stop trailed to {new_stop}")
    else:
        _pending_trail[symbol] = (stop.trade_id, new_stop)
        logger.warning(f"[Trend] {symbol} stop could not be moved to {new_stop}, trying again shortly")


def _retry_trail(symbol):
    if symbol not in _pending_trail:
        return
    trade_id, new_stop = _pending_trail[symbol]
    stop = ts_manager.stops.get(symbol)
    if not current_positions.get(symbol) or not stop or not stop.active or stop.trade_id != trade_id:
        del _pending_trail[symbol]
        return
    _trail_stop(symbol, stop, new_stop)


def _trend_step(symbol, now_ms):
    """One evaluation of the trend strategy for `symbol`, once per newly closed bar:
    trail the stop of an open position, or look for an entry when flat."""
    entry_retrier.tick(symbol, now_ms)
    _retry_trail(symbol)
    if not trend_runner.due(symbol, now_ms):
        return
    previous = trend_runner.last_row.get(symbol)
    row = trend_runner.refresh(symbol, now_ms)
    if previous is not None and int(previous["close_time"]) == int(row["close_time"]):
        return  # exchange has not published the new bar yet
    close, atr = float(row["close"]), float(row["atr"])
    logger.info(f"[Trend] {symbol} {TREND_PARAMS.timeframe} bar closed at {close:.2f} | EMA{TREND_PARAMS.ema_len}={row['ema']:.2f} "
                f"ATR={atr:.2f} high{TREND_PARAMS.donchian}={row['don_hi']:.2f} low{TREND_PARAMS.donchian}={row['don_lo']:.2f}")

    if current_positions.get(symbol):
        stop = ts_manager.stops.get(symbol)
        if not stop or not stop.active:
            logger.warning(f"[Trend] {symbol} position has no active stop to trail")
            return
        new_stop = format_price(client, symbol, trailed_stop(stop.position_type, stop.stop_loss_price, close, atr, TREND_PARAMS))
        if new_stop != stop.stop_loss_price:
            _trail_stop(symbol, stop, new_stop)
        return
    if symbol in entry_retrier.pending:
        return  # a previous order's outcome is still unknown: settle it before any new entry

    action = entry_signal(row)
    if not action:
        return
    if now_ms - int(row["close_time"]) > TREND_MAX_ENTRY_DELAY_MS:
        logger.info(f"[Trend] {symbol} {action} signal on a bar that closed too long ago - not chasing it")
        return
    logger.info(f"[Trend] {symbol} breakout signal: {action.upper()}")
    entry_retrier.start(symbol, action, int(row["close_time"]), now_ms)


def _daily_summary_text():
    """One-message status: balance, open positions, realized PnL, guard, next trigger levels."""
    lines = [f"📊 Daily summary ({'testnet' if IS_TESTNET else 'LIVE'}) - {datetime.now():%Y-%m-%d %H:%M}"]
    try:
        acct = client.account(recvWindow=10000)
        usdt = next(a for a in acct["assets"] if a["asset"] == "USDT")
        lines.append(f"Balance {float(usdt['walletBalance']):.2f} USDT · available {float(usdt['availableBalance']):.2f}")
        open_pos = [p for p in acct.get("positions", []) if float(p.get("positionAmt", 0)) != 0]
    except Exception as e:
        lines.append(f"Balance: unavailable ({type(e).__name__})")
        open_pos = None
    if open_pos is not None:
        if not open_pos:
            lines.append("Open positions: none")
        for p in open_pos:
            amt = float(p["positionAmt"])
            stop = ts_manager.stops.get(p["symbol"]) if ts_manager else None
            # This endpoint has no entryPrice: unrealized = (mark - entry) * amount, notional = mark * amount.
            mark = abs(float(p["notional"]) / amt)
            entry = mark - float(p["unrealizedProfit"]) / amt
            stop_txt = f" · stop {stop.stop_loss_price:g}" if stop and stop.active else " · ⚠️ no tracked stop"
            lines.append(f"{'LONG' if amt > 0 else 'SHORT'} {p['symbol']} {abs(amt):g} @ {entry:.2f}"
                         f" · unrealized {float(p['unrealizedProfit']):+.2f}{stop_txt}")
    _refresh_guard()
    lines.append(f"Realized since bot start {risk_state['cumulative_pnl']:+.2f} USDT")
    lines.append(drawdown_guard.summary())
    if TREND_MODE:
        for symbol in SYMBOLS:
            row = trend_runner.last_row.get(symbol)
            if row is None or current_positions.get(symbol):
                continue
            close, ema = float(row["close"]), float(row["ema"])
            if close > ema:
                lines.append(f"{symbol}: uptrend · LONG if a {TREND_PARAMS.timeframe} close > {float(row['don_hi']):g} "
                             f"({(float(row['don_hi']) / close - 1) * 100:+.1f}%)")
            else:
                lines.append(f"{symbol}: downtrend · SHORT if a {TREND_PARAMS.timeframe} close < {float(row['don_lo']):g} "
                             f"({(float(row['don_lo']) / close - 1) * 100:+.1f}%)")
    return "\n".join(lines)


async def drawdown_guard_loop():
    """Re-evaluate the guard every few minutes: open losses, deposits, a manual resume."""
    while True:
        await asyncio.sleep(GUARD_CHECK_SECONDS)
        _refresh_guard()


async def daily_summary_loop():
    """Send the daily summary at DAILY_SUMMARY_HOUR (local time) every day."""
    while True:
        now = datetime.now()
        target = now.replace(hour=DAILY_SUMMARY_HOUR, minute=0, second=0, microsecond=0)
        if target <= now:
            target += pd.Timedelta(days=1)
        await asyncio.sleep((target - now).total_seconds())
        try:
            send_telegram_alert(_daily_summary_text())
        except Exception as e:
            logger.error(f"❌ [DailySummary] Failed: {e}")
        await asyncio.sleep(60)


async def trend_strategy_loop():
    while True:
        now_ms = int(time.time() * 1000)
        for symbol in SYMBOLS:
            try:
                _trend_step(symbol, now_ms)
            except Exception as e:
                logger.error(f"❌ [Trend] Evaluation failed for {symbol}: {e}")
        await asyncio.sleep(TREND_POLL_SECONDS)


STOP_FAIL_BUFFER = 0.005  # price this far beyond the stop with the position still open = stop failed


def _check_stop_failed(symbol, last_price):
    """Safety net: if the price is clearly beyond the tracked stop and the position is still open
    on the exchange, the exchange stop did not fill (rejected, cancelled, missed) - close at market."""
    if not current_positions.get(symbol) or ts_manager is None:
        return
    stop = ts_manager.stops.get(symbol)
    if not stop or not stop.active or not stop.stop_loss_price:
        return
    level = float(stop.stop_loss_price)
    if _is_long(stop.position_type):
        breached = last_price < level * (1 - STOP_FAIL_BUFFER)
    else:
        breached = last_price > level * (1 + STOP_FAIL_BUFFER)
    if not breached or not _exchange_has_position(symbol):
        return
    logger.critical(f"[StopGuard] {symbol} price {last_price} is beyond the stop {level} but the position is still open - closing at market")
    closed = order_manager.close_open_position(symbol)
    if closed:
        _close_tracked_position(symbol, float(closed["price"]), source="StopGuard")
        send_telegram_alert(f"🚨 Stop at {level} on {symbol} did not fill - position closed at market ({closed['price']})")
    else:
        send_telegram_alert(f"🚨 {symbol}: price {last_price} is beyond the stop {level}, position still open and the "
                            f"market close failed - check the position manually NOW")


async def fetch_price_data_fallback():
    while True:
        try:
            for symbol in SYMBOLS:
                try:
                    klines = client.klines(symbol=symbol, interval='1m', limit=5)
                    if not klines:
                        logger.warning(f"[Price Fetch] No 1m klines fetched for {symbol}")
                        continue
                    candle_df = pd.DataFrame(
                        klines,
                        columns=["open_time", "open", "high", "low", "close", "volume",
                                 "close_time", "quote_asset_vol", "num_trades", "taker_buy_base_vol",
                                 "taker_buy_quote_vol", "ignore"]
                    )
                    candle_df = candle_df[["open_time", "open", "high", "low", "close", "volume"]].astype(float)
                    candle_df["open_time"] = pd.to_datetime(candle_df["open_time"], unit="ms")
                    candle_df.set_index("open_time", inplace=True)
                    if insert_price_data(candle_df, symbol):
                        logger.debug(f"[Price Fetch] Inserted 1m price data for {symbol} at {int(candle_df.index[-1].timestamp() * 1000)}")
                    else:
                        logger.error(f"[Price Fetch] Failed to insert 1m price data for {symbol}")

                    last_close = float(candle_df["close"].iloc[-1])
                    if crash_protector.check_market_crash(symbol, last_close):
                        # Open positions are NOT closed here: their stop rests on Binance and fills
                        # at the stop price, while a market close in the middle of a crash sells at
                        # the worst moment (and would cut a short that is winning). Only new entries
                        # are paused; _check_stop_failed below catches a stop that did not fill.
                        logger.critical(f"[CrashProtector] Fast drop detected for {symbol} at {last_close} - pausing new entries")
                        send_telegram_alert(f"⚠️ Fast drop on {symbol} (5%+ in 5 min) at {last_close} - new entries paused 30 min; "
                                            f"open positions keep their stop on Binance")
                    _check_stop_failed(symbol, last_close)
                except Exception as e:
                    logger.error(f"[Price Fetch] Error fetching 1m klines for {symbol}: {e}")
            await asyncio.sleep(PRICE_FETCH_INTERVAL)
        except Exception as e:
            logger.error(f"[Price Fetch] Error in fallback price fetcher: {e}")
            await asyncio.sleep(PRICE_FETCH_INTERVAL)

async def main():
    dataframes = {symbol: pd.DataFrame() for symbol in SYMBOLS}
    order_details = {symbol: None for symbol in SYMBOLS}
    last_order_details = {symbol: None for symbol in SYMBOLS}
    last_model_updates = {symbol: time.time() for symbol in SYMBOLS}
    last_action_sent = {symbol: (None, 0) for symbol in SYMBOLS}
    models = {symbol: None for symbol in SYMBOLS}
    scalers = {symbol: None for symbol in SYMBOLS}
    last_sync_time = time.time()
    sync_interval = 120  # 2 minutes
    last_metrics_update = {symbol: 0 for symbol in SYMBOLS}
    last_signal_eval = 0.0

    try:
        logger.info("[Main] Creating database tables 🛠️")
        schema_path = os.path.join(project_root, 'src', 'database', 'schema.sql')
        if not os.path.exists(schema_path):
            logger.error(f"❌ [Config Error] Database schema file not found: {schema_path}")
            raise FileNotFoundError(f"Database schema file not found: {schema_path}")
        create_tables()
        logger.info("[Main] Database tables created successfully ✅")
    except psycopg2.pool.PoolError as e:
        logger.error(f"❌ [Main] Error creating database tables due to connection pool exhaustion: {e}")
        send_telegram_alert(f"Error creating database tables: connection pool exhausted")
        raise
    except Exception as e:
        logger.error(f"❌ [Main] Error creating database tables: {e}")
        raise

    try:
        client.time()
        logger.info("[Binance Client] API connectivity confirmed 🌐")
    except Exception as e:
        logger.error(f"❌ [API Connectivity] Failed: {e}")
        raise Exception("API connectivity test failed")

    for symbol in SYMBOLS:
        logger.info(f"[Main] Fetching historical data for {symbol} with timeframe {TIMEFRAME} 📈")
        klines = []
        limit = 1500
        start_time = None
        while len(klines) < 500:
            try:
                new_klines = client.klines(symbol=symbol, interval=TIMEFRAME, limit=limit, startTime=start_time)
                if not new_klines or len(new_klines) == 0:
                    break
                klines.extend(new_klines)
                start_time = int(new_klines[-1][0]) + 1
                logger.info(f"[Data Fetch] Fetched {len(new_klines)} klines for {symbol}, total: {len(klines)} 📊")
            except Exception as e:
                logger.error(f"❌ [Data Fetch] Failed for {symbol} with limit={limit}: {e}")
                limit = max(500, limit - 100)
                if limit < 500:
                    raise ValueError(f"Unable to fetch sufficient historical data for {symbol}")
        if len(klines) < 101:
            logger.error(f"❌ [Data] Insufficient historical data fetched for {symbol}: {len(klines)} rows")
            raise ValueError(f"Insufficient historical data for {symbol}")
        data_hist = pd.DataFrame(klines, columns=["open_time", "open", "high", "low", "close", "volume",
                                                  "close_time", "quote_asset_vol", "num_trades", "taker_buy_base_vol",
                                                  "taker_buy_quote_vol", "ignore"])
        data_hist = data_hist[["open_time", "open", "high", "low", "close", "volume"]].astype(float)
        data_hist["timestamp"] = pd.to_datetime(data_hist["open_time"], unit="ms")
        data_hist.set_index("timestamp", inplace=True)
        dataframes[symbol] = data_hist.tail(500)
        dataframes[symbol] = calculate_indicators(dataframes[symbol], symbol)
        required_cols = ['close', 'volume', 'RSI', 'MACD', 'ADX']
        if dataframes[symbol] is not None and not dataframes[symbol].empty and all(col in dataframes[symbol].columns for col in required_cols):
            logger.info(f"[Main] Indicators calculated successfully for {symbol}")
        else:
            logger.error(f"[Main] Failed to calculate indicators for {symbol}, DataFrame: {dataframes[symbol].columns.tolist() if dataframes[symbol] is not None else 'None'}")

        if TREND_MODE:
            continue  # no model needed
        logger.info(f"[Main] Training or loading LSTM model for {symbol} 🤖")
        models[symbol], scalers[symbol] = train_or_load_model(dataframes[symbol], symbol)
        if models[symbol] is None or scalers[symbol] is None:
            logger.warning(f"⚠️ [Model] Using mock model for {symbol} due to failure")
            class MockModel:
                def predict(self, x, verbose=0):
                    return np.array([[0.5]])
            models[symbol] = MockModel()
            scalers[symbol] = None

    topics = [f"{symbol}_candle" for symbol in SYMBOLS]
    try:
        max_retries = 5
        retry_delay = 5
        for attempt in range(0 if LIGHT else max_retries):
            try:
                consumer.subscribe(topics)
                logger.info(f"[Kafka] Subscribed to topics: {topics} 📡")
                break
            except Exception as e:
                logger.error(f"❌ [Kafka] Failed to subscribe to topics (attempt {attempt + 1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(retry_delay)
                    retry_delay *= 2
                else:
                    logger.error("[Kafka] Max retries reached for topic subscription")
                    raise
    except Exception as e:
        logger.error(f"❌ [Kafka] Failed to subscribe to topics: {e}")
        raise

    if not LIGHT:
        logger.info("[Main] Waiting for Kafka topics to be created...")
        time.sleep(10)

    last_log_time = time.time()
    iteration_count = 0
    try:
        # Start fallback price data fetcher
        asyncio.create_task(fetch_price_data_fallback())
        logger.info("[MainBot] Backfilling historical price data for evaluation windows...")
        for symbol in SYMBOLS:
            historical_candles = client.klines(symbol, '1m', limit=100)  # ~1.6h d'historique
            for candle in historical_candles:
                candle_df = format_candle(candle, symbol)
                if not candle_df.empty:
                    insert_price_data(candle_df, symbol)
        logger.info("[MainBot] Historical backfill completed.")
        while True:
            current_time = time.time()
            if current_time - last_sync_time >= sync_interval:
                logger.info("[MainBot] Running periodic trade sync... 🚀")
                try:
                    sync_binance_trades_with_postgres(client, SYMBOLS, ts_manager, current_positions)
                    order_manager.clean_orphaned_trailing_stops(ts_manager)  # Nettoyer les trailing stops orphelins
                    for sym in SYMBOLS:
                        if not current_positions.get(sym):
                            _sweep_bot_stops_if_flat(sym)
                    logger.debug(f"[MainBot] Current positions after sync: {current_positions}")
                except psycopg2.pool.PoolError as e:
                    logger.error(f"❌ [MainBot] Failed to sync trades due to connection pool exhaustion: {e}")
                    send_telegram_alert(f"Failed to sync trades: connection pool exhausted")
                    # Réessayer après un délai
                    await asyncio.sleep(60)
                    continue
                last_sync_time = current_time

            if iteration_count % 10 == 0 and not LIGHT:
                logger.info("[Main Loop] Starting iteration 🔄")
            iteration_count += 1
            msg = None if LIGHT else consumer.poll(1.0)

            if msg is None:
                if current_time - last_log_time >= (60 if LIGHT else 5):
                    logger.info("[Main Loop] Running, awaiting data ⏳")
                    last_log_time = current_time
                for symbol in SYMBOLS:
                    if TREND_MODE:
                        break
                    if current_time - last_model_updates[symbol] >= MODEL_UPDATE_INTERVAL and len(dataframes[symbol]) >= 101:
                        logger.info(f"[Main] Updating LSTM model for {symbol} with new data 🤖")
                        models[symbol], scalers[symbol] = train_or_load_model(dataframes[symbol], symbol)
                        if models[symbol] is None or scalers[symbol] is None:
                            logger.error(f"❌ [Model] No valid model available for {symbol}, using mock prediction")
                            class MockModel:
                                def predict(self, x, verbose=0):
                                    return np.array([[0.5]])
                            models[symbol] = MockModel()
                            scalers[symbol] = None
                        last_model_updates[symbol] = current_time
                        send_telegram_alert(f"Bingo ! Model updated successfully for {symbol}.")
                        if scalers[symbol]:
                            lstm_input = DataPreprocessor.prepare_lstm_input(dataframes[symbol])
                            pred = models[symbol].predict(lstm_input, verbose=0)[0][0]
                            logger.info(f"[Look] Prediction after update: {pred:.4f} 📈")
                            send_telegram_alert(f"[Look] Prediction after update: {pred:.4f}")

                await asyncio.sleep(1 if LIGHT else 0.1)
                continue

            if msg.error():
                logger.error(f"❌ [Kafka] Consumer error: {msg.error()}")
                continue

            try:
                candle_data = json.loads(msg.value().decode("utf-8")) if msg.value() else None
                if not candle_data or not isinstance(candle_data, dict):
                    logger.error(f"[Kafka] Invalid candle data for topic {msg.topic()}: {candle_data}")
                    continue
                topic = msg.topic()
                symbol = next((s for s in SYMBOLS if f"{s}_candle" in topic), None)
                if not symbol or symbol not in dataframes:
                    logger.error(f"❌ [Kafka] Invalid symbol for topic {topic}")
                    continue

                required_keys = ['T', 'o', 'h', 'l', 'c', 'v']
                alt_required_keys = ['timestamp', 'open', 'high', 'low', 'close', 'volume']
                if not all(key in candle_data for key in required_keys) and not all(key in candle_data for key in alt_required_keys):
                    logger.error(f"❌ [Kafka] Missing required keys in candle data for {symbol}: {candle_data}")
                    continue

                candle_df = format_candle(candle_data, symbol)
                if candle_df.empty or "close" not in candle_df.columns:
                    logger.error(f"❌ [Kafka] Invalid or empty candle data for {symbol}: {candle_data}")
                    continue
                if not isinstance(candle_df.index, pd.DatetimeIndex):
                    logger.error(f"❌ [Kafka] candle_df index is not a DatetimeIndex for {symbol}: {type(candle_df.index)}")
                    continue
                insert_price_data(candle_df, symbol)
                dataframes[symbol] = pd.concat([dataframes[symbol], candle_df], ignore_index=False)

                if len(dataframes[symbol]) >= 50:
                    dataframes[symbol] = calculate_indicators(dataframes[symbol], symbol)
                    last_metrics_update[symbol] = current_time

                if not TREND_MODE and len(dataframes[symbol]) >= 101:
                    logger.debug(f"[main_bot] Calling check_signal for {symbol} with dataframe length {len(dataframes[symbol])}")
                    logger.debug(f"[main_bot] Current positions before signal: {current_positions[symbol]}")
                    action, new_position, confidence, confidence_factors = check_signal(
                        df=dataframes[symbol],
                        model=models[symbol],
                        current_position=current_positions.get(symbol),
                        last_order_details=last_order_details.get(symbol),
                        symbol=symbol,
                        last_action_sent=last_action_sent.get(symbol) if isinstance(last_action_sent.get(symbol), tuple) else None,
                        config=config
                    )

                    if action in ("buy", "sell", "close_buy", "close_sell") and action == last_action_sent.get(symbol, (None,))[0]:
                        logger.info(f"[Signal] Ignored repeated action for {symbol}: {action} 🔄")
                        continue
                    timestamp = int(candle_df.index[-1].timestamp() * 1000)
                    last_action_sent[symbol] = (action, timestamp)

                    if action in ["buy", "sell"]:
                        try:
                            order_details[symbol] = _enter_position(symbol, action, trade_id=timestamp)
                            if order_details[symbol]:
                                last_order_details[symbol] = order_details[symbol]
                        except (TypeError, ValueError, IndexError, psycopg2.pool.PoolError) as e:
                            logger.error(f"❌ [Order] Error placing {action} order for {symbol}: {e}")
                            send_telegram_alert(f"Error placing {action} order for {symbol}: {str(e)}")
                    elif action in ["close_buy", "close_sell"]:
                        close_side = "sell" if action == "close_buy" else "buy"
                        try:
                            price = float(candle_df["close"].iloc[-1])
                            # A close uses the actual open position size (reduce-only), not a
                            # freshly risk-sized order - place_enhanced_order is for entries only.
                            order_details[symbol] = order_manager.close_open_position(symbol)
                            if order_details[symbol]:
                                pnl = _close_tracked_position(symbol, float(order_details[symbol]["price"]), source="Main")
                                order_details[symbol]["pnl"] = pnl if pnl is not None else 0.0
                                logger.info(f"[Main] Position closed for {symbol}, trade_id={order_details[symbol].get('order_id')}, PNL={order_details[symbol].get('pnl', 0.0)}")
                                table = Table(title=f"Trade Closed for {symbol}")
                                table.add_column("Field", style="cyan")
                                table.add_column("Value", style="magenta")
                                table.add_row("Order ID", order_details[symbol].get("order_id", "N/A"))
                                table.add_row("Side", close_side)
                                table.add_row("Quantity", f"{order_details[symbol].get('quantity', 0):.2f}")
                                table.add_row("Price", f"{order_details[symbol].get('price', 0):.4f}")
                                table.add_row("PNL", f"{order_details[symbol].get('pnl', 0):.2f}")
                                table.add_row("Confidence Score", f"{confidence:.2f}")
                                table.add_row("Confidence Factors", ", ".join(confidence_factors) if confidence_factors else "None")
                                console.log(table)
                            else:
                                logger.error(f"❌ [Order] Failed to place {close_side} order for {symbol}")
                        except (TypeError, ValueError, IndexError, psycopg2.pool.PoolError) as e:
                            logger.error(f"❌ [Order] Error closing {action} order for {symbol}: {e}")
                            send_telegram_alert(f"Error closing {action} order for {symbol}: {str(e)}")
            except Exception as e:
                logger.error(f"❌ [Kafka] Exception while processing candle for {symbol}: {e}")
                continue

            # === Evaluation des signaux déjà générés (au plus une fois par minute) ===
            # Sleeping 60s after EVERY Kafka message only let the bot consume one candle per
            # minute across all symbols: with N symbols it fell further behind every minute and
            # traded on ever-staler prices. Throttle the evaluation instead, never the consumer.
            if current_time - last_signal_eval >= 60:
                try:
                    evaluate_signals(connection_pool)
                except Exception as e:
                    logger.error(f"[Main] Signal evaluation error: {e}")
                last_signal_eval = current_time

            await asyncio.sleep(0)  # let the other tasks (trailing stops, price fetch) run

    except Exception as e:
        logger.error(f"[Main] Loop error: {e}")
        send_telegram_alert(f"Main loop error: {str(e)}")
        await asyncio.sleep(5)

async def light_cleanup_loop():
    """Keep the SQLite file small: prices and indicators older than 7 days are dropped once a day."""
    while True:
        clean_old_data()
        await asyncio.sleep(24 * 3600)


def tracker_loop():
    last_cleanup_date = None
    while True:
        try:
            now = datetime.now()
            if now.hour == 0 and (last_cleanup_date is None or last_cleanup_date != now.date()):
                clean_old_data()
                last_cleanup_date = now.date()
            time.sleep(60)
        except Exception as e:
            logger.error(f"[Tracker] Error in tracker loop: {e}", exc_info=True)

# ---------------------------
# MAIN RUNNER & SHUTDOWN HANDLER
# ---------------------------

from typing import List

_GLOBAL_ASYNC_TASKS: List[asyncio.Task] = []

def start_background_threads():
    """Start non-async threads (websocket, performance tracker)."""
    if not LIGHT:  # scores the legacy LSTM predictions
        performance_thread = threading.Thread(target=performance_tracker_loop, args=(client, SYMBOLS), daemon=True)
        performance_thread.start()
    websocket_thread = threading.Thread(target=start_websocket, daemon=True)
    websocket_thread.start()
    logger.info("[Main] Background threads started (websocket & performance tracker).")

async def _create_and_register_task(coro):
    """Create task and register it in global list for later cancellation."""
    task = asyncio.create_task(coro)
    _GLOBAL_ASYNC_TASKS.append(task)
    return task

async def _shutdown(loop, reason="shutdown"):
    """Cancel and await all tasks, close consumer and loop resources."""
    logger.info(f"[Shutdown] Initiated ({reason}). Cancelling tasks...")
    # Cancel our registered tasks
    for t in list(_GLOBAL_ASYNC_TASKS):
        if not t.done():
            t.cancel()
    # Also cancel any other tasks except current
    current = asyncio.current_task()
    others = [t for t in asyncio.all_tasks(loop) if t is not current]
    for t in others:
        if not t.done():
            t.cancel()

    # Wait for tasks to finish
    await asyncio.gather(*others, return_exceptions=True)
    # Close Kafka consumer
    try:
        if consumer:
            logger.info("[Shutdown] Closing Kafka consumer...")
            consumer.close()
    except Exception as e:
        logger.warning(f"[Shutdown] Error closing consumer: {e}")

    # Close DB pools or connection_pool if needed
    try:
        if hasattr(connection_pool, "closeall"):
            connection_pool.closeall()
            logger.info("[Shutdown] DB connection pool closed.")
    except Exception:
        logger.debug("[Shutdown] No connection_pool.closeall() available or error on close.", exc_info=True)

    # Shutdown async generators
    await loop.shutdown_asyncgens()
    logger.info("[Shutdown] All async generators shut down.")

def _handle_signal(sig, frame):
    """Synchronous signal handler that schedules the async shutdown."""
    logger.info(f"[Signal] Received signal {sig}. Scheduling shutdown...")
    loop = asyncio.get_event_loop()
    asyncio.run_coroutine_threadsafe(_shutdown(loop, reason=f"signal_{sig}"), loop)

def run_bot():
    """Entrypoint to run the bot with graceful shutdown handling."""
    # Start thread-based services first
    start_background_threads()

    # Create an asyncio event loop and register tasks
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    # Register signal handlers for graceful shutdown (works on Unix; Windows limited)
    try:
        for s in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(s, lambda sig=s: _handle_signal(sig, None))
    except NotImplementedError:
        # Some platforms (Windows) may not implement add_signal_handler for the loop
        signal.signal(signal.SIGINT, lambda s, f: _handle_signal(s, f))
        signal.signal(signal.SIGTERM, lambda s, f: _handle_signal(s, f))

    try:
        # Create and keep references to long-running tasks
        loop.run_until_complete(_create_and_register_task(trailing_stop_updater()))
        loop.run_until_complete(_create_and_register_task(fetch_price_data_fallback()))
        if TREND_MODE:
            loop.run_until_complete(_create_and_register_task(trend_strategy_loop()))
        loop.run_until_complete(_create_and_register_task(daily_summary_loop()))
        loop.run_until_complete(_create_and_register_task(drawdown_guard_loop()))
        if LIGHT:
            loop.run_until_complete(_create_and_register_task(light_cleanup_loop()))
        # Run main; main itself is an endless loop until cancelled
        loop.run_until_complete(main())
    except KeyboardInterrupt:
        logger.info("[Main] KeyboardInterrupt caught. Running shutdown...")
        loop.run_until_complete(_shutdown(loop, reason="keyboard_interrupt"))
    except Exception as e:
        logger.exception(f"[Main] Unexpected exception: {e}")
        loop.run_until_complete(_shutdown(loop, reason="exception"))
    finally:
        # Ensure shutdown
        try:
            if not loop.is_closed():
                loop.run_until_complete(_shutdown(loop, reason="finalizing"))
        except Exception:
            logger.exception("[Main] Error during final shutdown.")
        finally:
            loop.close()
            logger.info("[Main] Event loop closed. Bot stopped ✅")

if __name__ == "__main__":
    run_bot()