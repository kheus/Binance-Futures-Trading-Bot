# src/trade_execution/ultra_aggressive_trailing.py
import logging
import time
import random
import weakref
from binance.um_futures import UMFutures
# UMFutures (binance-futures-connector) raises binance.error.ClientError/ServerError, not
# python-binance's BinanceAPIException - catching only the latter caught nothing at all.
from binance.error import Error as BinanceAPIException
from src.database.db_handler import update_trade_on_close, connection_pool
from src.monitoring.metrics import get_current_atr, get_current_adx
from src.monitoring.alerting import send_telegram_alert

logger = logging.getLogger(__name__)

# Trading rules already read, per client: {symbol: (time, rules)}. They hardly ever change, and the
# protective stop must not wait for another download of the whole list right after an entry.
RULES_TTL = 3600
_rules = weakref.WeakKeyDictionary()

def get_exchange_precision(client, symbol):
    known = _rules.setdefault(client, {})
    read_at, rules = known.get(symbol, (0, None))
    if rules and time.time() - read_at < RULES_TTL:
        return dict(rules)
    try:
        info = client.exchange_info()
        symbol_info = next((s for s in info['symbols'] if s['symbol'] == symbol), None)
        if not symbol_info:
            raise ValueError(f"Symbol {symbol} not found")

        filters = {f['filterType']: f for f in symbol_info['filters']}
        fresh = {
            'price_tick': float(filters['PRICE_FILTER']['tickSize']),
            'qty_step': float(filters['LOT_SIZE']['stepSize']),
            'min_qty': float(filters['LOT_SIZE']['minQty']),
            'price_precision': symbol_info.get('pricePrecision', 4),
            'qty_precision': symbol_info.get('quantityPrecision', 0),
            'min_notional': float((filters.get('MIN_NOTIONAL') or {}).get('notional', 0) or 0)
        }
        known[symbol] = (time.time(), fresh)
        return dict(fresh)
    except Exception as e:
        logger.error(f"Error getting precision for {symbol}: {e}")
        if rules:  # an hour-old rule is far better than the defaults below
            return dict(rules)
        # Provide sensible defaults
        return {
            'price_tick': 0.0001,
            'qty_step': 1.0,
            'min_qty': 1.0,
            'price_precision': 4,
            'qty_precision': 0
        }

def format_price(client, symbol, price):
    try:
        rules = get_exchange_precision(client, symbol)
        return round(float(price), rules['price_precision'])
    except Exception as e:
        logger.warning(f"[{symbol}] ⚠️ Could not fetch price precision: {e}. Using default precision.")
        if symbol in ['BTCUSDT', 'ETHUSDT']:
            return round(float(price), 2)
        return round(float(price), 4)

def format_quantity(client, symbol, quantity):
    try:
        rules = get_exchange_precision(client, symbol)
        qty = float(quantity)
        # Round according to qty_precision but keep conservative rounding down
        prec = int(rules.get('qty_precision', 0))
        factor = 10 ** prec
        qty = int(qty * factor) / float(factor)
        # symbol specific fallback
        if symbol in ['BTCUSDT', 'ETHUSDT'] and prec == 0:
            qty = round(qty, 3)
        return qty
    except Exception as e:
        logger.warning(f"[{symbol}] ⚠️ Could not fetch quantity precision: {e}. Using default precision.")
        if symbol in ['BTCUSDT', 'ETHUSDT']:
            return round(float(quantity), 3)
        return round(float(quantity), 2)

# Since 2025-12-09 Binance USD-M Futures rejects conditional orders (STOP_MARKET,
# TAKE_PROFIT_MARKET, ...) on /fapi/v1/order with -4120 STOP_ORDER_SWITCH_ALGO: they must go
# through the Algo Order API. The connector has no wrapper for it, so call it signed directly.
# The returned id is an algoId (not an orderId) and must be cancelled via the algo endpoint.
BOT_STOP_PREFIX = "TS"


def place_conditional_order(client, symbol, side, order_type, quantity, trigger_price, client_algo_id):
    """Place a reduce-only conditional order through the Algo API. Returns the algoId."""
    resp = client.sign_request("POST", "/fapi/v1/algoOrder", {
        "algoType": "CONDITIONAL",
        "symbol": symbol,
        "side": side,
        "type": order_type,
        "quantity": quantity,
        "triggerPrice": trigger_price,
        "reduceOnly": "true",
        "priceProtect": "true",
        "clientAlgoId": client_algo_id,
    })
    algo_id = resp.get("algoId") if isinstance(resp, dict) else None
    if not algo_id:
        raise ValueError(f"Algo order returned no algoId: {resp}")
    return algo_id


def cancel_conditional_order(client, symbol, algo_id):
    return client.sign_request("DELETE", "/fapi/v1/algoOrder", {"algoId": algo_id})


def get_open_conditional_orders(client, symbol):
    resp = client.sign_request("GET", "/fapi/v1/openAlgoOrders", {"symbol": symbol})
    return resp if isinstance(resp, list) else []


def cancel_bot_conditional_orders(client, symbol):
    """Cancel the bot's own leftover stops for `symbol` (clientAlgoId starting with TS),
    leaving any conditional order the user placed by hand untouched. Returns the count."""
    cancelled = 0
    for o in get_open_conditional_orders(client, symbol):
        if str(o.get("clientAlgoId", "")).startswith(BOT_STOP_PREFIX):
            try:
                cancel_conditional_order(client, symbol, o["algoId"])
                cancelled += 1
            except Exception as e:
                logger.warning(f"[{symbol}] Could not cancel leftover stop {o.get('algoId')}: {e}")
    return cancelled


def get_spread(client, symbol):
    try:
        # Use depth endpoint for Binance Futures
        book = client.depth(symbol=symbol, limit=5)
        if not book or 'bids' not in book or 'asks' not in book or not book['bids'] or not book['asks']:
            raise ValueError("Invalid order book response")
        bid = float(book['bids'][0][0])
        ask = float(book['asks'][0][0])
        spread = ask - bid
        mid_price = (bid + ask) / 2
        spread_pct = (spread / mid_price) * 100 if mid_price > 0 else 0
        logger.debug(f"[{symbol}] Spread: {spread:.8f} ({spread_pct:.4f}%)")
        return spread
    except Exception as e:
        logger.warning(f"[{symbol}] ⚠️ Could not fetch spread: {str(e)}. Using default 0.0001")
        return 0.0001

class UltraAgressiveTrailingStop:
    def __init__(self, client, symbol, fixed_sl_pct=0.05, take_profit_pct=0.08, trail_multiplier=1.5,
                 initial_stop_price=None, auto_trail=True):
        self.client = client
        self.symbol = symbol
        self.fixed_sl_pct = fixed_sl_pct       # Stop loss fixe initial (ex: 0.05 = 5%)
        self.take_profit_pct = take_profit_pct # Take Profit fixe (ex: 0.08 = 8%); None = no TP
        self.trail_multiplier = trail_multiplier
        # A strategy can supply its own stop level (e.g. ATR-based) and drive the trailing
        # itself through move_stop(); auto_trail=False then disables the built-in trailing.
        self.initial_stop_price = initial_stop_price
        self.auto_trail = auto_trail
        self.min_profit_activate = 0.0
        self.profit_lock_margin = 0.0

        self.trailing_stop_order_id = None
        self.entry_price = 0.0
        self.stop_loss_price = 0.0
        self.position_type = None
        self.quantity = 0.0
        self.trade_id = None
        self.active = False
        self.max_retries = 3
        self.leverage = 1

    def _generate_client_order_id(self):
        millis = int(time.time() * 1000)
        return f"TS{millis}{random.randint(1000,9999)}"

    def _check_position(self):
        try:
            positions = self.client.get_position_risk(symbol=self.symbol)
            # get_position_risk returns a list; find item
            for pos in positions:
                if pos.get('symbol') == self.symbol and float(pos.get('positionAmt', 0)) != 0:
                    return True, float(pos.get('positionAmt', 0))
            return False, 0.0
        except Exception as e:
            logger.error(f"[{self.symbol}] ❌ Failed to check position: {e}")
            return None, 0.0  # unknown: callers must not treat it as flat

    def _market_close(self):
        """Reduce-only market close of the live position size. Returns True if the position
        is flat afterwards (or already was)."""
        try:
            positions = self.client.get_position_risk(symbol=self.symbol)
            position = next((p for p in positions if p.get('symbol') == self.symbol and float(p.get('positionAmt', 0)) != 0), None)
            if not position:
                return True
            amt = float(position['positionAmt'])
            self.client.new_order(
                symbol=self.symbol,
                side='SELL' if amt > 0 else 'BUY',
                type='MARKET',
                quantity=format_quantity(self.client, self.symbol, abs(amt)),
                reduceOnly=True,
                newClientOrderId=f"close{int(time.time() * 1000)}"
            )
            return True
        except Exception as e:
            logger.error(f"[{self.symbol}] ❌ Market close failed: {e}")
            return False

    def _initial_stop(self, entry_price, side):
        if self.initial_stop_price:
            return format_price(self.client, self.symbol, self.initial_stop_price)
        # For long: stop below entry; for short: stop above entry -> protects against adverse move
        if side == "long":
            return format_price(self.client, self.symbol, entry_price * (1 - self.fixed_sl_pct))
        else:
            return format_price(self.client, self.symbol, entry_price * (1 + self.fixed_sl_pct))

    def _check_take_profit(self, current_price):
        if not self.take_profit_pct:
            return False
        if self.position_type == "long":
            return current_price >= self.entry_price * (1 + self.take_profit_pct)
        else:
            return current_price <= self.entry_price * (1 - self.take_profit_pct)

    def initialize(self, entry_price, position_type, quantity, atr=None, adx=None, trade_id=None, leverage=None):
        """
        Place initial stop-loss (STOP_MARKET reduceOnly) immediately after trade execution.
        Returns orderId or None.
        """
        self.entry_price = float(entry_price)
        self.position_type = position_type.lower()
        self.quantity = format_quantity(self.client, self.symbol, quantity)
        self.trade_id = str(trade_id).replace('trade_', '') if trade_id else None
        self.active = True
        if leverage:
            self.leverage = leverage

        # Stop loss fixe dès l’entrée
        self.stop_loss_price = self._initial_stop(self.entry_price, self.position_type)

        for attempt in range(self.max_retries):
            try:
                self.trailing_stop_order_id = place_conditional_order(
                    self.client, self.symbol,
                    side='SELL' if self.position_type == 'long' else 'BUY',
                    order_type='STOP_MARKET',
                    quantity=self.quantity,
                    trigger_price=self.stop_loss_price,
                    client_algo_id=self._generate_client_order_id()
                )
                logger.info(f"[{self.symbol}] ✅ Initial stop placed at {self.stop_loss_price}, trade_id: {self.trade_id}")
                return self.trailing_stop_order_id
            except BinanceAPIException as e:
                logger.warning(f"[{self.symbol}] ⚠️ Attempt {attempt+1}/{self.max_retries} placing initial stop: {e}")
                time.sleep(1 + attempt)
            except Exception as e:
                logger.exception(f"[{self.symbol}] Unexpected error placing initial stop: {e}")
                time.sleep(1 + attempt)

        self.active = False
        logger.error(f"[{self.symbol}] ❌ Failed to place initial stop after {self.max_retries} attempts")
        return None

    def update(self, current_price, atr=None, spread=None, adx=None, trade_id=None):
        """
        Update trailing stop if conditions met.
        Accepts optional atr, spread, adx and trade_id to ensure correct mapping.
        """
        if not self.active or not self.trailing_stop_order_id:
            return

        # normalize trade_id check
        trade_id = str(trade_id or '').replace('trade_', '')
        if trade_id and self.trade_id and trade_id != self.trade_id:
            logger.debug(f"[{self.symbol}] Skip update: incoming trade_id {trade_id} != {self.trade_id}")
            return

        has_position, _ = self._check_position()
        if has_position is None:
            return  # exchange unreadable: keep the stop as it is
        if not has_position:
            logger.info(f"[{self.symbol}] No active position detected -> closing trailing stop object")
            self.close_position()
            return

        # Take Profit check (close immediately if reached)
        if self._check_take_profit(current_price):
            logger.info(f"[{self.symbol}] 🎯 Take-profit hit at {current_price}, closing position")
            # The position itself must be flattened on the exchange. Only cancelling the stop
            # (what close_position() does) would leave a leveraged position open with no stop.
            if self._market_close():
                self.close_position()
            else:
                logger.critical(f"[{self.symbol}] Take-profit market close failed - keeping the protective stop in place")
                send_telegram_alert(f"🚨 Take-profit close failed for {self.symbol} - stop kept, check the position manually")
            return

        if not self.auto_trail:
            return  # the strategy moves the stop itself (move_stop)

        # compute profit percentage relative to entry
        profit_pct = (
            (current_price - self.entry_price) / self.entry_price if self.position_type == "long"
            else (self.entry_price - current_price) / self.entry_price
        )

        # compute or fallback spread
        if spread is None:
            try:
                spread = get_spread(self.client, self.symbol)
            except Exception:
                spread = 0.0

        # Trailing dynamic calculation using ATR and ADX
        if atr:
            # base trail relative to price
            base_trail = (atr / max(1e-9, self.entry_price))
            # tighten if trend strong (adx high), expand if spread large
            if adx and adx > 40:
                trend_adj = 0.75
            elif adx and adx > 25:
                trend_adj = 0.9
            else:
                trend_adj = 1.0

            spread_adj = 1.0
            # if spread is relatively large compared to price, widen the trailing to avoid hunting
            try:
                spread_pct = spread / max(1e-9, self.entry_price)
                if spread_pct > 0.001:  # arbitrary small threshold
                    spread_adj = min(2.0, 1.0 + spread_pct * 5)
            except Exception:
                spread_adj = 1.0

            trail_pct = max(0.001, self.trail_multiplier * base_trail * trend_adj * spread_adj)
        else:
            trail_pct = 0.05  # fallback fixed

        # Activation threshold: require some profit beyond trail (protect against immediate updates)
        required_profit_to_activate = max(0.02, trail_pct)
        if profit_pct < required_profit_to_activate:
            logger.debug(f"[{self.symbol}] Profit {profit_pct:.4f} < activation {required_profit_to_activate:.4f} -> no update")
            return

        # compute new stop based on side
        if self.position_type == "long":
            candidate_stop = current_price * (1 - trail_pct)
            new_stop = max(self.stop_loss_price, candidate_stop)
            should_update = new_stop >= self.stop_loss_price + get_exchange_precision(self.client, self.symbol)['price_tick']
        else:
            candidate_stop = current_price * (1 + trail_pct)
            new_stop = min(self.stop_loss_price, candidate_stop) if self.stop_loss_price != 0 else candidate_stop
            should_update = new_stop <= self.stop_loss_price - get_exchange_precision(self.client, self.symbol)['price_tick']

        new_stop = format_price(self.client, self.symbol, new_stop)

        if not should_update:
            logger.debug(f"[{self.symbol}] No meaningful stop change (old={self.stop_loss_price}, new={new_stop})")
            return
        self.move_stop(new_stop)

    def move_stop(self, new_stop):
        """Replace the protective stop by one at `new_stop`. Returns True if moved."""
        if not self.active or not self.trailing_stop_order_id:
            return False
        new_stop = format_price(self.client, self.symbol, new_stop)
        # Replace the stop without ever leaving the position unprotected: place the new stop
        # FIRST, and only cancel the old one once the new one is confirmed. Both are
        # reduce-only, so briefly having two cannot open or flip a position. If placing the
        # new stop fails, the old stop simply stays active.
        old_order_id = self.trailing_stop_order_id
        try:
            new_order_id = place_conditional_order(
                self.client, self.symbol,
                side='SELL' if self.position_type == 'long' else 'BUY',
                order_type='STOP_MARKET',
                quantity=self.quantity,
                trigger_price=new_stop,
                client_algo_id=self._generate_client_order_id()
            )
        except BinanceAPIException as e:
            logger.error(f"[{self.symbol}] ❌ Binance API failed placing new trailing stop (old stop {old_order_id} kept): {e}")
            return False
        except Exception as e:
            logger.exception(f"[{self.symbol}] ❌ Unexpected error placing new trailing stop (old stop {old_order_id} kept): {e}")
            return False

        self.trailing_stop_order_id = new_order_id
        self.stop_loss_price = new_stop
        if old_order_id:
            try:
                cancel_conditional_order(self.client, self.symbol, old_order_id)
            except BinanceAPIException as e:
                # Already filled/cancelled - harmless, the new stop is in place.
                logger.debug(f"[{self.symbol}] Warning cancelling old stop {old_order_id}: {e}")
        logger.info(f"[{self.symbol}] ✅ Trailing stop updated to {new_stop}, trade_id: {self.trade_id}")
        send_telegram_alert(f"Trailing stop updated for {self.symbol} to {new_stop}, trade_id: {self.trade_id}")
        return True

    def close_position(self, close_price=None):
        """Cancel the protective stop and deactivate this tracker.

        The trade is only written to the DB here when the caller knows the real exit price
        (`close_price`). Otherwise main_bot books the close itself (single source of PnL
        accounting) - writing here used to record an exit price of 0, because the stop price
        had already been reset before it was used.
        """
        try:
            if self.trailing_stop_order_id:
                try:
                    cancel_conditional_order(self.client, self.symbol, self.trailing_stop_order_id)
                except BinanceAPIException as e:
                    logger.debug(f"[{self.symbol}] cancel_order warning on close: {e}")
        except Exception as e:
            logger.exception(f"[{self.symbol}] ❌ Failed to cancel trailing stop: {e}")
        self.active = False
        self.trailing_stop_order_id = None
        self.stop_loss_price = 0.0
        logger.info(f"[{self.symbol}] ✅ Trailing stop removed for trade_id: {self.trade_id}")
        if self.trade_id and close_price:
            try:
                update_trade_on_close(
                    symbol=self.symbol,
                    trade_id=self.trade_id,
                    close_price=float(close_price),
                    reason="trailing_stop_closed",
                    entry_price=self.entry_price,
                    quantity=self.quantity,
                    leverage=self.leverage,
                    side=self.position_type
                )

            except Exception as e:
                logger.exception(f"[{self.symbol}] Error updating DB on close: {e}")

class TrailingStopManager:
    def __init__(self, client, stop_policy=None, take_profit_pct=0.08, auto_trail=True):
        self.client = client
        # simple map symbol -> UltraAgressiveTrailingStop (one active trade per symbol)
        self.stops = {}
        # stop_policy(symbol, position_type, entry_price) -> stop price, or None for the
        # default fixed-% stop. Every path that protects a position (entry, restart restore,
        # adoption of an external fill) goes through initialize_trailing_stop, so they all
        # get the same stop.
        self.stop_policy = stop_policy
        self.take_profit_pct = take_profit_pct
        self.auto_trail = auto_trail

    def stop_price_for(self, symbol, position_type, entry_price):
        if not self.stop_policy:
            return None
        try:
            return self.stop_policy(symbol, position_type, float(entry_price))
        except Exception as e:
            logger.error(f"[{symbol}] Stop policy failed: {e}")
            return None

    def has_trailing_stop(self, symbol, trade_id=None):
        if symbol not in self.stops:
            return False
        stop = self.stops[symbol]
        if not stop.active:
            return False
        if trade_id is None:
            return True
        return stop.trade_id == str(trade_id).replace('trade_', '')

    def initialize_trailing_stop(self, symbol, entry_price, position_type, quantity, atr=None, adx=None, trade_id=None, leverage=None,
                                 stop_price=None):
        """stop_price, when given, overrides the policy (used on restart to keep a tighter stop
        that was already resting on the exchange)."""
        existing = self.stops.get(symbol)
        if existing and existing.active and existing.trailing_stop_order_id:
            # Re-initializing an active tracker used to overwrite its order id, leaking the
            # previous stop on the exchange (several paths - websocket, sync - can adopt the
            # same position). Cancel the old stop before placing the new one.
            try:
                cancel_conditional_order(self.client, symbol, existing.trailing_stop_order_id)
            except Exception as e:
                logger.debug(f"[{symbol}] Could not cancel previous stop {existing.trailing_stop_order_id}: {e}")
        if stop_price is None:
            stop_price = self.stop_price_for(symbol, position_type, entry_price)
        if self.stop_policy and not stop_price:
            # Never fall back silently to a different stop than the strategy sized for.
            logger.error(f"[{symbol}] Stop policy gave no stop price - not placing a stop")
            return None
        self.stops[symbol] = UltraAgressiveTrailingStop(
            self.client, symbol, take_profit_pct=self.take_profit_pct,
            initial_stop_price=stop_price, auto_trail=self.auto_trail)
        return self.stops[symbol].initialize(entry_price, position_type, quantity, atr=atr, adx=adx, trade_id=trade_id, leverage=leverage)

    def update_trailing_stop(self, symbol, current_price, atr=None, spread=None, adx=None, trade_id=None):
        if symbol in self.stops and self.stops[symbol].active:
            try:
                # Use keyword args to avoid positional mismatches
                self.stops[symbol].update(current_price, atr=atr, spread=spread, adx=adx, trade_id=trade_id)
            except Exception as e:
                logger.exception(f"[{symbol}] ❌ Error in trailing stop update: {e}")
                send_telegram_alert(f"Error in trailing stop updater: {e}")

    def move_stop(self, symbol, new_stop):
        stop = self.stops.get(symbol)
        if not stop or not stop.active:
            return False
        return stop.move_stop(new_stop)

    def close_position(self, symbol, trade_id=None):
        if symbol not in self.stops:
            return
        if trade_id is not None and self.stops[symbol].trade_id != str(trade_id).replace('trade_', ''):
            return
        try:
            self.stops[symbol].close_position()
        except Exception as e:
            logger.exception(f"[{symbol}] Error closing trailing stop via manager: {e}")
        finally:
            del self.stops[symbol]
            logger.info(f"[{symbol}] ✅ Manager closed position")
