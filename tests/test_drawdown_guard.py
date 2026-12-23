import time
import pytest
from src.risk.drawdown_guard import DrawdownGuard, resume


class Account:
    def __init__(self, wallet): self.wallet, self.unrealized, self.transfers, self.down = wallet, 0.0, [], False
    def account(self, **_):
        if self.down: raise ConnectionError("down")
        return {"assets": [{"asset": "USDT", "walletBalance": self.wallet, "unrealizedProfit": self.unrealized,
                            "marginBalance": self.wallet + self.unrealized}]}
    def get_income_history(self, startTime=0, **_): return [t for t in self.transfers if t["time"] >= startTime]


class Db:
    row = None
    def __call__(self, sql, params=None, fetch=False):
        if sql.startswith("SELECT halted"): return [(self.row[10], self.row[6], self.row[7])]
        if sql.startswith("SELECT"): return [self.row] if self.row else []
        if "INTO risk_guard" in sql: self.row = tuple(params[:11])
        if sql.startswith("UPDATE"):
            r = list(self.row); r[6], r[8], r[9], r[10] = r[7], 0, "normal", False; self.row = tuple(r)


@pytest.fixture
def env():
    acct, db = Account(5000), Db()
    return acct, db, lambda capital=1000, risk=0.02: DrawdownGuard(acct, capital, risk, db)


def test_sizes_on_configured_capital_not_on_the_whole_balance(env):
    assert env[2]().entry_terms() == (0.02, 1000)


def test_risk_is_reduced_at_20_and_restored_below(env):
    acct, _, guard = env
    guard().refresh()
    acct.wallet = 4801; assert guard().entry_terms()[0] == 0.02
    acct.wallet = 4800; assert guard().entry_terms() == (0.01, 800)
    acct.wallet = 4900; assert guard().entry_terms()[0] == 0.02


def test_halt_at_35_survives_restart_and_recovery_until_resumed(env):
    acct, db, guard = env
    guard().refresh()
    acct.wallet = 4650; assert guard().entry_terms()[0] is None
    acct.wallet = 5000; g = guard(); assert g.entry_terms()[0] is None and not g.unavailable
    resume(db, "test"); assert guard().entry_terms()[0] == 0.02


def test_open_loss_counts_but_open_profit_does_not_raise_the_peak(env):
    acct, _, guard = env
    acct.unrealized = 0; guard().refresh()
    acct.unrealized = 400; guard().refresh()
    acct.unrealized = 0; assert guard().refresh()["drawdown"] == 0
    acct.unrealized = -200; assert guard().entry_terms()[0] == 0.01


def test_withdrawal_is_not_a_loss(env):
    acct, _, guard = env
    guard().refresh()
    acct.wallet -= 2000; acct.transfers.append({"asset": "USDT", "income": "-2000", "time": int(time.time() * 1000) + 50})
    assert guard().refresh()["drawdown"] == 0


def test_unreadable_account_blocks_entries_as_a_temporary_failure(env):
    acct, _, guard = env
    acct.down = True; g = guard()
    assert g.entry_terms()[0] is None and g.unavailable
