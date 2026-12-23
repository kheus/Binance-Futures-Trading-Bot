import time
import pytest
from src.performance.net_pnl import net_result, trade_start_ms
START = int(time.time() * 1000) - 20 * 86_400_000  # 20 days ago: needs three 7-day requests


class Client:
    def __init__(self, asset="USDT", exit_qty=0.014, down=False):
        self.down, self.calls = down, 0
        self.fills = [dict(side="BUY", qty="0.014", price="50000", realizedPnl="0", commission="0.35", commissionAsset=asset, time=START + 1000),
                      dict(side="SELL", qty=str(exit_qty), price="51000", realizedPnl="14", commission="0.357", commissionAsset=asset, time=START + 15 * 86_400_000)]
    def _get(self, rows, a, b):
        if self.down: raise ConnectionError("down")
        assert b - a < 7 * 86_400_000
        return [r for r in rows if a <= r["time"] <= b]
    def get_account_trades(self, startTime, endTime, **_): self.calls += 1; return self._get(self.fills, startTime, endTime)
    def get_income_history(self, startTime, endTime, incomeType, **_):
        return self._get([dict(income="-0.10", time=START + d * 86_400_000) for d in (1, 9)], startTime, endTime)


def run(client, start=START): return net_result(client, "BTCUSDT", "long", 50000, 50900, 0.014, start, delay=0)


def test_exact_result_uses_fills_fees_and_funding():
    r = run(Client())
    assert r["exact"] and r["net"] == pytest.approx(14 - 0.707 - 0.20) and r["exit_price"] == pytest.approx(51000)


@pytest.mark.parametrize("client", [Client(down=True), Client(exit_qty=0.005), Client(asset="BNB")])
def test_falls_back_to_an_estimate(client):
    r = run(client)
    assert not r["exact"] and r["net"] == pytest.approx(0.014 * 900 - 0.0005 * 0.014 * 100900)


def test_unknown_start_is_estimated_without_any_request():
    c = Client(); assert not run(c, None)["exact"] and c.calls == 0
    assert trade_start_ms("trade_1766448000000") == 1766448000000 and trade_start_ms("web_abc") is None


def test_short_side():
    r = net_result(None, "X", "sell", 100, 90, 1, None)
    assert r["gross"] == 10 and r["net"] == pytest.approx(10 - 0.095)
