import time
import logging

from binance.um_futures import UMFutures
# UMFutures (binance-futures-connector) raises binance.error.ClientError/ServerError, not
# python-binance's BinanceAPIException - catching only the latter caught nothing at all.
from binance.error import Error as BinanceAPIException

from src.monitoring.alerting import send_telegram_alert
from src.monitoring.metrics import get_current_atr, get_current_adx
from src.trade_execution.ultra_aggressive_trailing import (
    TrailingStopManager, format_price, format_quantity, get_exchange_precision,
    place_conditional_order, cancel_bot_conditional_orders, cancel_conditional_order,
    get_open_conditional_orders, BOT_STOP_PREFIX
)
from src.trade_execution.market_crash_protector import MarketCrashProtector
from src.trade_execution.position_sizing import calculate_risk_based_quantity
from src.database.db_handler import get_db_connection, release_db_connection

logger = logging.getLogger(__name__)

# UltraAgressiveTrailingStop's initial stop is a fixed 5% of entry price (see
# ultra_aggressive_trailing.UltraAgressiveTrailingStop.fixed_sl_pct). Position sizing here
# must use the same distance, or the "risk per trade" the sizing targets won't match the
# stop that's actually placed.
STOP_PCT = 0.05
DEFAULT_RISK_PER_TRADE = 0.01  # fraction of capital risked per trade at the stop

# Shared across the app: a single crash-protection instance so cooldown state (per symbol)
# is consistent regardless of which module checks it.
crash_protector = MarketCrashProtector()

# The trailing-stop manager is created once, from the single Binance client the caller
# (main_bot.py) owns, via init_trailing_stop_manager(). No module-level Binance client is
# created here - a second client silently bound to the wrong network is a bug, not a
# feature, and nothing in this file needs one once entry/close orders go through the
# client that's passed in.
ts_manager = None


def init_trailing_stop_manager(client, stop_policy=None, take_profit_pct=0.08, auto_trail=True):
    global ts_manager
    ts_manager = TrailingStopManager(client, stop_policy=stop_policy,
                                     take_profit_pct=take_profit_pct, auto_trail=auto_trail)
    conn = None
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        query = """
        SELECT trade_id, symbol, side, quantity, price, stop_loss
        FROM trades
        WHERE is_trailing = TRUE AND status IN ('new', 'OPEN')
        """
        cursor.execute(query)
        trades = cursor.fetchall()
        restored = set()
        for trade in trades:
            trade_id, symbol, side, quantity, entry_price, stop_loss = trade
            if symbol in restored:
                logger.warning(f"[TrailingStopManager] Several open DB trades for {symbol}, only one is restored (trade_id={trade_id} skipped)")
                continue
            # Only protect what is really open on the exchange: stale "OPEN" rows (closed
            # while the bot was down, or from another network) used to get a fresh stop placed
            # for a position that doesn't exist. sync_binance_trades_with_postgres closes them.
            positions = client.get_position_risk(symbol=symbol)
            live = next((p for p in positions if p['symbol'] == symbol and float(p['positionAmt']) != 0), None)
            if not live:
                logger.info(f"[TrailingStopManager] No live position for {symbol} (trade_id={trade_id}), not restoring a stop")
                continue
            amt = float(live['positionAmt'])
            position_type = 'long' if amt > 0 else 'short'
            # The previous run's stop is still resting on the exchange. Keep it until the new one
            # is placed (cancelling first left the position unprotected for several seconds),
            # and never loosen it: the policy recomputes the stop from the entry, which can be
            # looser than a stop that was trailed over many bars.
            entry = float(live.get('entryPrice') or entry_price)
            leftovers = [o for o in get_open_conditional_orders(client, symbol)
                         if str(o.get("clientAlgoId", "")).startswith(BOT_STOP_PREFIX)]
            stop_price = ts_manager.stop_price_for(symbol, position_type, entry)
            resting = [float(o["triggerPrice"]) for o in leftovers if o.get("triggerPrice")]
            if resting:
                tightest = max(resting) if position_type == 'long' else min(resting)
                if stop_price is None or (tightest > stop_price if position_type == 'long' else tightest < stop_price):
                    stop_price = tightest
            restored.add(symbol)
            ts_id = ts_manager.initialize_trailing_stop(
                symbol=symbol,
                entry_price=entry,
                position_type=position_type,
                quantity=abs(amt),
                atr=get_current_atr(client, symbol),
                adx=get_current_adx(client, symbol),
                trade_id=str(trade_id),
                stop_price=stop_price
            )
            if ts_id:
                for o in leftovers:
                    if str(o.get("algoId")) != str(ts_id):
                        try:
                            cancel_conditional_order(client, symbol, o["algoId"])
                        except Exception as e:
                            logger.warning(f"[TrailingStopManager] Could not cancel previous stop {o.get('algoId')} for {symbol}: {e}")
                logger.info(f"[TrailingStopManager] Restored stop for {symbol} at {ts_manager.stops[symbol].stop_loss_price} "
                            f"(trade_id={trade_id}, replaced {len(leftovers)} resting stop(s))")
            else:
                # Same rule as for a fresh entry: never leave a live position without a stop
                # (e.g. the strategy's stop level was already crossed while the bot was down).
                logger.error(f"[TrailingStopManager] Failed to restore trailing stop for {symbol}, trade_id={trade_id} - flattening")
                close_position_market(client, symbol)
    except Exception as e:
        logger.error(f"[TrailingStopManager] Error restoring trailing stops: {e}")
    finally:
        if conn:
            release_db_connection(conn)
    return ts_manager


def close_position_market(client, symbol):
    """Flatten an open position immediately with a reduce-only market order.

    Used as the last line of defense when a protective stop cannot be attached to a
    freshly-opened position: rather than leaving a leveraged position with no stop-loss at
    all, we close it right away and let the signal try again on the next candle.
    """
    try:
        positions = client.get_position_risk(symbol=symbol)
        position = next((p for p in positions if p['symbol'] == symbol and float(p['positionAmt']) != 0), None)
        if not position:
            return True
        amt = float(position['positionAmt'])
        qty = format_quantity(client, symbol, abs(amt))
        side = 'SELL' if amt > 0 else 'BUY'
        client.new_order(
            symbol=symbol,
            side=side,
            type='MARKET',
            quantity=qty,
            reduceOnly=True,
            newClientOrderId=f"emrgclose{int(time.time())}"
        )
        logger.warning(f"[OrderManager] Emergency-flattened {symbol} ({qty} @ market) - no protective stop could be attached")
        send_telegram_alert(f"⚠️ Emergency close: {symbol} position flattened because a protective stop could not be placed")
        return True
    except Exception as e:  # network errors too: the caller must know the position is still open
        logger.critical(f"[OrderManager] CRITICAL: failed to emergency-flatten {symbol}: {e}. Manual intervention required!")
        send_telegram_alert(f"🚨 CRITICAL: could not flatten unprotected {symbol} position - check manually NOW: {e}")
        return False


def close_open_position(client, symbol):
    """Reduce-only market close of whatever quantity is actually open for `symbol`.

    Unlike EnhancedOrderManager.place_enhanced_order (which sizes and opens a *new*
    risk-based position), this closes exactly the live position size reported by Binance,
    so a close signal can't under-close (leaving a residual) or over-close (flipping side).
    Returns an order-details dict compatible with the entry-order shape, or None if there
    was nothing to close or the close failed.
    """
    try:
        positions = client.get_position_risk(symbol=symbol)
        position = next((p for p in positions if p['symbol'] == symbol and float(p['positionAmt']) != 0), None)
        if not position:
            logger.warning(f"[OrderManager] No open position to close for {symbol}")
            return None

        amt = float(position['positionAmt'])
        qty = format_quantity(client, symbol, abs(amt))
        side = 'SELL' if amt > 0 else 'BUY'
        order = client.new_order(
            symbol=symbol,
            side=side,
            type='MARKET',
            quantity=qty,
            reduceOnly=True,
            newClientOrderId=f"close{int(time.time())}"
        )
        avg_price = _get_fill_price(client, symbol, order, fallback_price=float(client.ticker_price(symbol=symbol)['price']))

        return {
            'order_id': str(order['orderId']),
            'symbol': symbol,
            'side': 'sell' if side == 'SELL' else 'buy',
            'quantity': qty,
            'price': avg_price,
            'timestamp': int(order.get('updateTime', order.get('transactTime', 0))),
            'status': order['status'].lower(),
            'pnl': 0.0,
            'stop_loss': None,
            'take_profit': None,
            'is_trailing': False
        }
    except BinanceAPIException as e:
        logger.error(f"[OrderManager] Failed to close position for {symbol}: {e}")
        return None


def _get_fill_price(client, symbol, order, fallback_price, max_checks=3, sleep_seconds=0.5):
    """Best-effort resolution of the actual average fill price for a just-placed MARKET order,
    so the protective stop is measured from where we actually got filled, not the pre-trade
    quote."""
    avg_price = float(order.get('avgPrice') or 0)
    if avg_price > 0:
        return avg_price
    order_id = order.get('orderId')
    for _ in range(max_checks):
        try:
            status = client.query_order(symbol=symbol, orderId=order_id)
            avg_price = float(status.get('avgPrice') or 0)
            if avg_price > 0:
                return avg_price
        except Exception as e:  # a network error here must not stop the caller from placing the stop
            logger.warning(f"[OrderManager] Could not confirm fill price for {symbol} order {order_id}: {e}")
        time.sleep(sleep_seconds)
    return fallback_price


def place_scaled_take_profits(client, symbol, entry_price, position_type, quantity, trade_id, levels):
    """
    Place plusieurs ordres de take profit échelonnés avec sécurité reduceOnly.
    levels: list of dicts, each with keys 'pct' (float, e.g. 0.01 for +1%), 'fraction' (float, e.g. 0.5 for 50%)
    """
    try:
        for level in levels:
            tp_price = format_price(
                client, symbol,
                entry_price * (1 + level["pct"]) if position_type == "long" else entry_price * (1 - level["pct"])
            )
            partial_qty = float(quantity) * level["fraction"]
            partial_qty = format_quantity(client, symbol, partial_qty)

            # Sécurité : éviter d’envoyer plus que la position actuelle
            positions = client.get_position_risk(symbol=symbol)
            pos_qty = 0.0
            for pos in positions:
                if pos["symbol"] == symbol:
                    pos_qty = abs(float(pos["positionAmt"]))
                    break

            if partial_qty > pos_qty:
                partial_qty = pos_qty

            if partial_qty <= 0:
                continue

            # Conditional orders must go through the Algo API (see ultra_aggressive_trailing).
            place_conditional_order(
                client, symbol,
                side="SELL" if position_type == "long" else "BUY",
                order_type="TAKE_PROFIT_MARKET",
                quantity=partial_qty,
                trigger_price=tp_price,
                client_algo_id=f"tp_{trade_id}_{int(time.time())}"[:36]
            )

            logger.info(f"[{symbol}] ✅ Scaled TP placed at {tp_price} for {partial_qty}, trade_id: {trade_id}")

    except Exception as e:
        logger.error(f"[{symbol}] ❌ Failed to place scaled take-profits: {e}")


# Binance answers that mean "try again" / "the order may or may not have been executed".
RETRYABLE_CODES = {-1000, -1001, -1003, -1006, -1007, -1008, -1015, -1016, -1021}
UNKNOWN_STATUS_CODES = {-1000, -1001, -1006, -1007}
ORDER_NOT_FOUND = -2013


class EnhancedOrderManager:
    def __init__(self, client: UMFutures, symbols):
        self.client = client
        self.symbols = symbols
        self.current_positions = {symbol: None for symbol in symbols}
        self.reset_attempt()

    def reset_attempt(self):
        self.last_skip_reason = None
        self.last_retryable = False   # the last entry failed for a temporary reason
        self.last_uncertain = False   # ... and its order may be live on the exchange

    def get_current_price(self, symbol):
        try:
            ticker = self.client.ticker_price(symbol=symbol)
            price = float(ticker['price'])
            logger.debug(f"[OrderManager] Fetched price for {symbol}: {price}")
            return price
        except BinanceAPIException as e:
            logger.error(f"[EnhancedOrderManager] Failed to get price for {symbol}: {e}")
            return None

    def check_margin(self, symbol, quantity, price, leverage):
        try:
            account_info = self.client.account()
            balance = float(next(a['availableBalance'] for a in account_info['assets'] if a['asset'] == 'USDT'))
            required_margin = (quantity * price) / leverage
            if balance < required_margin:
                logger.error(f"[Margin Check] Insufficient margin for {symbol}: available={balance}, required={required_margin}")
                return False
            return True
        except BinanceAPIException as e:
            logger.error(f"[Margin Check] Error for {symbol}: {e}")
            return False

    def place_enhanced_order(self, action, symbol, capital, leverage, trade_id,
                              risk_per_trade=DEFAULT_RISK_PER_TRADE, max_leverage=None):
        global ts_manager
        self.reset_attempt()
        order = None
        try:
            if crash_protector.is_in_cooldown(symbol):
                logger.warning(f"[EnhancedOrderManager] {symbol} is in post-crash cooldown, skipping new entry")
                self.last_skip_reason = "post-crash cooldown (30 min)"
                return None

            atr = get_current_atr(self.client, symbol)
            adx = get_current_adx(self.client, symbol)

            price = self.get_current_price(symbol)
            if not price:
                logger.error(f"[EnhancedOrderManager] Failed to get current price for {symbol}")
                self.last_skip_reason = "could not get the current price"
                self.last_retryable = True
                return None

            rules = get_exchange_precision(self.client, symbol)
            logger.info(f"[EnhancedOrderManager] Precision rules for {symbol}: {rules}")
            if 'min_notional' not in rules:  # get_exchange_precision's defaults: Binance was unreadable
                self.last_skip_reason = "could not read Binance's order size rules"
                self.last_retryable = True
                return None

            if ts_manager is None:
                ts_manager = init_trailing_stop_manager(self.client)
            position_type = 'long' if action == 'buy' else 'short'
            # Sizing must target the stop that will actually be placed: the strategy's stop
            # if one is configured, else UltraAgressiveTrailingStop's fixed STOP_PCT.
            if ts_manager.stop_policy:
                stop_price = ts_manager.stop_price_for(symbol, position_type, price)
                if not stop_price:
                    logger.error(f"[EnhancedOrderManager] No stop price for {symbol}, skipping entry")
                    self.last_skip_reason = "could not compute the stop price"
                    self.last_retryable = True
                    return None
                stop_distance = abs(price - stop_price)
            else:
                stop_distance = price * STOP_PCT
            quantity = calculate_risk_based_quantity(
                capital=capital,
                price=price,
                stop_distance=stop_distance,
                risk_per_trade=risk_per_trade,
                leverage=min(leverage, max_leverage) if max_leverage else leverage,
                qty_precision=rules['qty_precision'],
                min_qty=rules['min_qty']
            )
            risk_usdt = capital * risk_per_trade
            if quantity <= 0:
                logger.error(f"[EnhancedOrderManager] Risk-based sizing produced no valid quantity for {symbol} (capital={capital}, price={price})")
                self.last_skip_reason = (
                    f"position too small - risking {risk_usdt:.2f} USDT with a stop {stop_distance:g} away gives "
                    f"{risk_usdt / stop_distance:.6f} {symbol.replace('USDT', '')}, below Binance's minimum of {rules['min_qty']:g}")
                return None
            min_notional = rules.get('min_notional') or 0
            if quantity * price < min_notional:
                logger.error(f"[EnhancedOrderManager] Order {quantity} {symbol} = {quantity * price:.2f} USDT is below the "
                             f"exchange minimum notional {min_notional} - skipping entry")
                self.last_skip_reason = (
                    f"order {quantity * price:.2f} USDT is below Binance's minimum of {min_notional:g} USDT "
                    f"(capital {capital:g} USDT at {risk_per_trade:.0%} risk is too small for {symbol})")
                return None

            price = format_price(self.client, symbol, price)

            if not self.check_margin(symbol, quantity, price, leverage):
                logger.error(f"[EnhancedOrderManager] Cancellation - margin problem for {symbol}")
                self.last_skip_reason = f"not enough available margin for {quantity} {symbol} (or account unreadable)"
                self.last_retryable = True
                return None

            side = 'BUY' if action == 'buy' else 'SELL'
            trade_id = str(trade_id).replace('trade_', '')
            # From here until Binance answers, the order may exist without us knowing.
            self.last_retryable = self.last_uncertain = True
            order = self.client.new_order(
                symbol=symbol,
                side=side,
                type='MARKET',
                quantity=quantity,
                newClientOrderId=f"trade_{trade_id}",
                recvWindow=10000
            )
            return self._protect_entry(symbol, action, order, quantity, price, trade_id, leverage, atr, adx)
        except BinanceAPIException as e:
            logger.error(f"[EnhancedOrderManager] Failed to place {action} order for {symbol}: {e}")
            self.last_skip_reason = f"Binance rejected the order ({getattr(e, 'error_message', None) or e})"
            code = getattr(e, 'error_code', None)  # None = server error (5xx): outcome unknown
            self.last_retryable = code is None or code in RETRYABLE_CODES
            self.last_uncertain = self.last_uncertain and (
                order is not None or code is None or code in UNKNOWN_STATUS_CODES)
            return None

    def recover_entry(self, symbol, action, trade_id, leverage):
        """After an entry whose outcome is unknown: find its order by client id and, if it left an
        open position, attach the stop. Returns (status, details), status being "done", "absent"
        (never reached Binance), "closed" (filled, but flat since) or "uncertain" (ask again)."""
        self.reset_attempt()
        trade_id = str(trade_id).replace('trade_', '')
        try:
            order = self.client.query_order(symbol=symbol, origClientOrderId=f"trade_{trade_id}", recvWindow=10000)
        except BinanceAPIException as e:
            if getattr(e, 'error_code', None) == ORDER_NOT_FOUND:
                return "absent", None
            return "uncertain", None
        except Exception as e:
            logger.warning(f"[OrderManager] Could not look up entry trade_{trade_id} for {symbol}: {e}")
            return "uncertain", None
        quantity = float(order.get('executedQty') or 0)
        status = str(order.get('status', '')).upper()
        if quantity <= 0:
            return ("absent" if status in ("CANCELED", "REJECTED", "EXPIRED") else "uncertain"), None
        try:
            positions = self.client.get_position_risk(symbol=symbol)
            if not any(p['symbol'] == symbol and float(p['positionAmt']) != 0 for p in positions):
                return "closed", None
            price = float(order.get('avgPrice') or 0) or self.get_current_price(symbol)
            if not price:
                return "uncertain", None
            details = self._protect_entry(symbol, action, order, quantity, price, trade_id, leverage, None, None)
        except Exception as e:
            logger.error(f"[OrderManager] Could not protect the recovered {symbol} entry yet: {e}")
            return "uncertain", None
        if details:
            return "done", details
        return ("uncertain" if self.last_uncertain else "closed"), None

    def _protect_entry(self, symbol, action, order, quantity, price, trade_id, leverage, atr, adx):
        """Attach the stop to a filled entry, or flatten it. Returns the order details or None."""
        position_type = 'long' if action == 'buy' else 'short'
        avg_price = _get_fill_price(self.client, symbol, order, fallback_price=price)

        order_data = {
            'order_id': str(order['orderId']),
            'symbol': symbol,
            'side': action,
            'quantity': quantity,
            'price': avg_price,
            'timestamp': int(order.get('updateTime', order.get('transactTime', 0))),
            'status': order['status'].lower(),
            'trade_id': trade_id,
            'pnl': 0.0,
            'stop_loss': None,
            'take_profit': None,
            'is_trailing': False
        }

        # Atomic protective stop: a filled entry with no attached stop is never left
        # open - if the stop can't be placed, the position is flattened immediately.
        stop_id = ts_manager.initialize_trailing_stop(
            symbol=symbol,
            entry_price=avg_price,
            position_type=position_type,
            quantity=quantity,
            atr=atr,
            adx=adx,
            trade_id=trade_id,
            leverage=leverage
        )
        if not stop_id:
            logger.error(f"[EnhancedOrderManager] Failed to attach protective stop for {symbol} - flattening position immediately")
            flat = close_position_market(self.client, symbol)
            # Still open and unprotected: keep looking after it instead of forgetting it.
            self.last_retryable = self.last_uncertain = not flat
            self.last_skip_reason = "the protective stop could not be placed - " + (
                "position was closed immediately" if flat else "and the position could NOT be closed, retrying")
            return None

        order_data['is_trailing'] = True
        order_data['stop_loss'] = ts_manager.stops[symbol].stop_loss_price if symbol in ts_manager.stops else None
        logger.info(f"[EnhancedOrderManager] Order + protective stop placed for {symbol}: {order_data['order_id']}")
        self.last_retryable = self.last_uncertain = False
        return order_data

    def close_open_position(self, symbol):
        return close_open_position(self.client, symbol)

    def check_open_position(self, symbol, side, current_positions):
        """Returns (has_position, qty). has_position is None when the exchange could not be read
        (network error, empty reply): callers must then leave the position and its stop alone
        instead of treating the symbol as flat."""
        position_qty = 0.0
        has_position = False
        try:
            position_info = self.client.get_position_risk(symbol=symbol)
            if position_info is None:
                logger.warning(f"[Position Check] No position data returned for {symbol}")
                return None, 0.0
            for pos in position_info:
                if pos['symbol'] == symbol:
                    qty = float(pos['positionAmt'])
                    if qty != 0:
                        api_position_side = 'long' if qty > 0 else 'short'
                        has_position = True
                        position_qty = abs(qty)
                        previous = current_positions.get(symbol) or {}
                        trade_id = previous.get('trade_id')
                        # After a restart the position is only known through the restored
                        # stop: without its trade_id the close could never be booked in the DB.
                        if not trade_id and ts_manager is not None and ts_manager.has_trailing_stop(symbol):
                            trade_id = ts_manager.stops[symbol].trade_id
                        current_positions[symbol] = {
                            'side': api_position_side,
                            'quantity': position_qty,
                            'price': float(pos['entryPrice']),
                            'trade_id': trade_id
                        }
                        logger.debug(f"[Position Check] Updated current_positions for {symbol}: {current_positions[symbol]}")
                        break
            if not has_position and current_positions.get(symbol):
                logger.info(f"[Position Check] No active position for {symbol}, clearing current_positions")
                current_positions[symbol] = None
            return has_position, position_qty
        except BinanceAPIException as e:
            logger.error(f"[Position Check Error] For {symbol}: {e}")
            return None, 0.0
        except Exception as e:
            logger.error(f"[Position Check Error] For {symbol}: {str(e)}")
            return None, 0.0

    def clean_orphaned_trailing_stops(self, ts_manager):
        for symbol in self.symbols:
            has_position, _ = self.check_open_position(symbol, None, self.current_positions)
            if has_position is None:
                continue  # exchange unreadable: never drop a stop on a guess
            if not has_position and ts_manager.has_trailing_stop(symbol):
                logger.warning(f"[OrderManager] No position found for {symbol}, removing trailing stop")
                ts_manager.close_position(symbol)
                self.current_positions[symbol] = None
