"""Retries an entry that failed for a temporary reason (network, Binance or database unavailable).

The signal of a bar stays valid for `max_delay_ms` after its close. If the connection dropped
while the order was being sent, the order may have been filled: it is looked up by its client id
BEFORE anything is sent again, so a retry can neither double a position nor leave one without a
stop. That lookup goes on past max_delay_ms, until the answer is known.
"""
import logging

logger = logging.getLogger(__name__)


class EntryRetrier:
    def __init__(self, enter, recover, alert, max_delay_ms):
        """enter(symbol, action, trade_id, quiet) -> "done" | "refused" | "retry" | "uncertain"
        recover(symbol, action, trade_id)        -> "done" | "absent" | "closed" | "uncertain" """
        self.enter, self.recover, self.alert, self.max_delay_ms = enter, recover, alert, max_delay_ms
        self.pending = {}  # symbol -> {action, trade_id, uncertain}

    def start(self, symbol, action, trade_id, now_ms):
        self.pending[symbol] = {"action": action, "trade_id": trade_id, "uncertain": False}
        self._attempt(symbol, now_ms, first=True)

    def tick(self, symbol, now_ms):
        if symbol in self.pending:
            self._attempt(symbol, now_ms, first=False)

    def _attempt(self, symbol, now_ms, first):
        p = self.pending[symbol]
        if p["uncertain"]:
            status = self.recover(symbol, p["action"], p["trade_id"])
            if status == "uncertain":
                return
            if status in ("done", "closed"):
                del self.pending[symbol]
                return
            p["uncertain"] = False  # the order never reached Binance
        if now_ms - p["trade_id"] > self.max_delay_ms:
            del self.pending[symbol]
            self.alert(f"⚠️ {p['action'].upper()} {symbol}: entry abandoned, still failing "
                       f"{self.max_delay_ms // 60_000} min after the signal")
            return
        status = self.enter(symbol, p["action"], p["trade_id"], quiet=not first)
        if status in ("retry", "uncertain"):
            p["uncertain"] = status == "uncertain"
            logger.warning(f"[EntryRetry] {symbol} {p['action']} failed ({status}), trying again shortly")
        else:
            del self.pending[symbol]
