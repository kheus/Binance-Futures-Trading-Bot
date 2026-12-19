import time


class MarketCrashProtector:
    """Detects a fast drop (>= threshold over the last `lookback` prices) and then blocks new
    entries on that symbol for `cooldown_seconds`.

    order_manager.place_enhanced_order calls is_in_cooldown() before every entry; that method
    did not exist, so every entry attempt raised AttributeError and the bot could never open a
    position.
    """

    def __init__(self, threshold=0.05, lookback=5, cooldown_seconds=1800):
        self.threshold = threshold
        self.lookback = lookback
        self.cooldown_seconds = cooldown_seconds
        self.price_buffer = {}
        self.crash_times = {}

    def check_market_crash(self, symbol, new_price):
        if symbol not in self.price_buffer:
            self.price_buffer[symbol] = []
        self.price_buffer[symbol].append(new_price)
        if len(self.price_buffer[symbol]) > self.lookback:
            self.price_buffer[symbol].pop(0)
        if len(self.price_buffer[symbol]) == self.lookback:
            initial = self.price_buffer[symbol][0]
            change = (new_price - initial) / initial
            if change <= -self.threshold:
                self.crash_times[symbol] = time.time()
                return True
        return False

    def is_in_cooldown(self, symbol):
        crashed_at = self.crash_times.get(symbol)
        return crashed_at is not None and time.time() - crashed_at < self.cooldown_seconds
