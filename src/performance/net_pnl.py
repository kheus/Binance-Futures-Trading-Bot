"""Net result of a closed trade: gross PnL - trading fees - funding.

Uses the account's real fills and funding payments. When they can't be read, or don't match the
position (missing trade time, manual fills in between...), falls back to an estimate with the
backtest's fee (0.05% per side, no funding). Never raises: booking a close must not depend on it.
"""
import logging
import time

logger = logging.getLogger(__name__)

TAKER_FEE = 0.0005
WINDOW_MS = 7 * 86_400_000 - 1  # Binance serves at most 7 days of fills per request


def trade_start_ms(trade_id):
    """The bot's trade_id is the close time (ms) of the signal bar; None for any other id."""
    text = str(trade_id or "").replace("trade_", "")
    return int(text) if text.isdigit() and len(text) == 13 else None


def _windows(start, end):
    while start <= end:
        stop = min(start + WINDOW_MS, end)
        yield start, stop
        start = stop + 1


def _read(call, start, end, **kwargs):
    rows = []
    for a, b in _windows(start, end):
        page = call(startTime=a, endTime=b, limit=1000, recvWindow=10000, **kwargs)
        if len(page) >= 1000:
            raise ValueError("more than 1000 rows in 7 days")
        rows += page
    return rows


def net_result(client, symbol, side, entry_price, exit_price, quantity, start_ms, attempts=3, delay=1.0):
    """dict(net, gross, fees, funding, exit_price, exact). `funding` is what was received (+) or paid (-)."""
    is_long = str(side).lower() in ("buy", "long")
    entry_price, exit_price, quantity = float(entry_price), float(exit_price), float(quantity)
    gross = (exit_price - entry_price) * quantity * (1 if is_long else -1)
    fees = TAKER_FEE * quantity * (entry_price + exit_price)
    result = {"net": gross - fees, "gross": gross, "fees": fees, "funding": 0.0, "exit_price": exit_price, "exact": False}
    if not start_ms:
        return result
    tolerance = max(quantity * 1e-6, 1e-9)
    for attempt in range(attempts):
        try:
            now = int(time.time() * 1000)
            fills = _read(client.get_account_trades, start_ms, now, symbol=symbol)
            opened = [f for f in fills if (f["side"] == "BUY") == is_long]
            closed = [f for f in fills if (f["side"] == "BUY") != is_long]
            if all(abs(sum(float(f["qty"]) for f in part) - quantity) <= tolerance for part in (opened, closed)):
                if any(f.get("commissionAsset") != "USDT" for f in fills):
                    logger.warning(f"[NetPnL] {symbol}: fees not paid in USDT, result estimated")
                    return result
                funding = sum(float(r["income"]) for r in _read(client.get_income_history, start_ms, now,
                                                                symbol=symbol, incomeType="FUNDING_FEE"))
                gross = sum(float(f["realizedPnl"]) for f in fills)
                fees = sum(float(f["commission"]) for f in fills)
                avg_exit = sum(float(f["qty"]) * float(f["price"]) for f in closed) / quantity
                return {"net": gross - fees + funding, "gross": gross, "fees": fees, "funding": funding,
                        "exit_price": avg_exit, "exact": True}
        except Exception as e:
            logger.warning(f"[NetPnL] {symbol}: could not read fills/funding ({e})")
        if attempt < attempts - 1:
            time.sleep(delay)  # the last fill can take a moment to be listed
    logger.warning(f"[NetPnL] {symbol}: fills do not match the position, result estimated")
    return result
