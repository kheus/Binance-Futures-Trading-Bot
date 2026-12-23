"""Persistent drawdown guard (two tiers), the live version of the rule simulated in
scripts/backtest_realistic.py.

    drawdown = (peak - equity) / peak
    drawdown >= reduce_at (20%)  -> risk per trade drops to reduced_risk (1%)
    drawdown <  reduce_at        -> back to the normal risk (2%), exactly as in the backtest
    drawdown >= halt_at (35%)    -> no new entries until an explicit resume command
                                    (python -m src.risk.resume --reason "..."); open positions
                                    keep their stop on Binance, nothing is sold at market.

Equity is the bot's own equity, not the whole account balance:

    realized = anchor_bot_equity + (wallet - anchor_wallet - transfers since anchor)
    equity   = realized + unrealized PnL of open positions

  - Deposits and withdrawals (Binance TRANSFER income) are removed, so they never look like
    a profit or a loss.
  - The peak follows REALIZED equity only (as in the backtest, which marks the peak on closed
    trades): giving back open profit by design of the trailing stop does not count as a
    drawdown, but an open LOSS does.
  - The anchor is the configured capital (or the account equity if smaller). Changing
    `binance.capital` in config.yaml re-anchors the guard (a new peak at the new capital).

Everything lives in PostgreSQL (tables risk_guard / risk_events), so a restart resets nothing.
"""
import logging
import time

logger = logging.getLogger(__name__)

TIER_NORMAL, TIER_REDUCED, TIER_HALTED = "normal", "reduced", "halted"

_DDL = """
CREATE TABLE IF NOT EXISTS risk_guard (
    id INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    capital NUMERIC NOT NULL, anchor_bot_equity NUMERIC NOT NULL, anchor_wallet NUMERIC NOT NULL,
    anchor_time BIGINT NOT NULL, net_transfers NUMERIC NOT NULL DEFAULT 0, last_transfer_time BIGINT NOT NULL,
    peak_equity NUMERIC NOT NULL, bot_equity NUMERIC, drawdown NUMERIC, tier TEXT NOT NULL DEFAULT 'normal',
    halted BOOLEAN NOT NULL DEFAULT FALSE, halted_at TIMESTAMPTZ, updated_at TIMESTAMPTZ DEFAULT NOW());
CREATE TABLE IF NOT EXISTS risk_events (
    id SERIAL PRIMARY KEY, time TIMESTAMPTZ NOT NULL DEFAULT NOW(), event TEXT NOT NULL, detail TEXT);
"""
_COLS = ("capital", "anchor_bot_equity", "anchor_wallet", "anchor_time", "net_transfers", "last_transfer_time",
         "peak_equity", "bot_equity", "drawdown", "tier", "halted")


class GuardUnavailable(Exception):
    """The account or the database could not be read: callers must not open a position."""


class DrawdownGuard:
    def __init__(self, client, capital, base_risk, query, alert=None,
                 reduce_at=0.20, reduced_risk=0.01, halt_at=0.35):
        if not (0 < reduce_at < halt_at < 1):
            raise ValueError(f"need 0 < drawdown_reduce_pct ({reduce_at}) < max_drawdown_pct ({halt_at}) < 1")
        self.client, self.capital, self.base_risk = client, float(capital), float(base_risk)
        self.reduce_at, self.reduced_risk, self.halt_at = float(reduce_at), float(reduced_risk), float(halt_at)
        self.query, self.alert = query, alert or (lambda msg: None)
        self.state = None
        self.unavailable = False  # last entry_terms() refusal was a read failure (temporary), not a halt

    # ------------------------------------------------------------------ storage
    def _load(self):
        rows = self.query(f"SELECT {', '.join(_COLS)} FROM risk_guard WHERE id = 1", fetch=True)
        if not rows:
            return None
        st = dict(zip(_COLS, rows[0]))
        for k in _COLS:
            if k not in ("tier", "halted") and st[k] is not None:
                st[k] = float(st[k])
        return st

    def _save(self, st):
        self.query(
            """INSERT INTO risk_guard (id, capital, anchor_bot_equity, anchor_wallet, anchor_time, net_transfers,
                   last_transfer_time, peak_equity, bot_equity, drawdown, tier, halted, halted_at, updated_at)
               VALUES (1, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CASE WHEN %s THEN NOW() END, NOW())
               ON CONFLICT (id) DO UPDATE SET capital = EXCLUDED.capital, anchor_bot_equity = EXCLUDED.anchor_bot_equity,
                   anchor_wallet = EXCLUDED.anchor_wallet, anchor_time = EXCLUDED.anchor_time,
                   net_transfers = EXCLUDED.net_transfers, last_transfer_time = EXCLUDED.last_transfer_time,
                   peak_equity = EXCLUDED.peak_equity, bot_equity = EXCLUDED.bot_equity, drawdown = EXCLUDED.drawdown,
                   tier = EXCLUDED.tier, halted = EXCLUDED.halted,
                   halted_at = CASE WHEN EXCLUDED.halted AND NOT risk_guard.halted THEN NOW()
                                    WHEN EXCLUDED.halted THEN risk_guard.halted_at END,
                   updated_at = NOW()""",
            (st["capital"], st["anchor_bot_equity"], st["anchor_wallet"], int(st["anchor_time"]), st["net_transfers"],
             int(st["last_transfer_time"]), st["peak_equity"], st["bot_equity"], st["drawdown"], st["tier"],
             st["halted"], st["halted"]))

    def _event(self, event, detail):
        logger.warning(f"[DrawdownGuard] {event}: {detail}")
        try:
            self.query("INSERT INTO risk_events (event, detail) VALUES (%s, %s)", (event, detail))
        except Exception as e:
            logger.error(f"[DrawdownGuard] Could not record event {event}: {e}")

    # ------------------------------------------------------------------ exchange
    def _account(self):
        acct = self.client.account(recvWindow=10000)
        usdt = next(a for a in acct["assets"] if a["asset"] == "USDT")
        return float(usdt["walletBalance"]), float(usdt["unrealizedProfit"]), float(usdt["marginBalance"])

    def _transfers_since(self, start_ms):
        """Sum of USDT deposits (+) / withdrawals (-) to the futures wallet after start_ms."""
        total, last = 0.0, start_ms
        while True:
            rows = self.client.get_income_history(incomeType="TRANSFER", startTime=int(last) + 1, limit=1000,
                                                  recvWindow=10000)
            rows = [r for r in rows if r.get("asset", "USDT") == "USDT"]
            if not rows:
                return total, last
            total += sum(float(r["income"]) for r in rows)
            last = max(int(r["time"]) for r in rows)
            if len(rows) < 1000:
                return total, last

    # ------------------------------------------------------------------ logic
    def _anchor(self, wallet, unrealized, reason):
        equity = wallet + unrealized
        bot = min(self.capital, equity)
        now = int(time.time() * 1000)
        st = {"capital": self.capital, "anchor_bot_equity": bot, "anchor_wallet": wallet, "anchor_time": now,
              "net_transfers": 0.0, "last_transfer_time": now, "peak_equity": bot, "bot_equity": bot,
              "drawdown": 0.0, "tier": TIER_NORMAL, "halted": False}
        self._event("anchor", f"{reason}: bot equity {bot:.2f} (capital {self.capital:g}, account equity {equity:.2f})")
        return st

    def refresh(self):
        """Read the account, update equity / peak / tier, persist and alert on changes.
        Returns the state dict. Raises GuardUnavailable if the account or DB can't be read."""
        try:
            self.query(_DDL)
            st = self._load()
            wallet, unrealized, _ = self._account()
            if st is None:
                st = self._anchor(wallet, unrealized, "first start")
            elif abs(st["capital"] - self.capital) > 1e-9:
                old = st
                st = self._anchor(wallet, unrealized, f"capital changed {old['capital']:g} -> {self.capital:g}")
                st["halted"], st["tier"] = old["halted"], TIER_HALTED if old["halted"] else TIER_NORMAL
            moved, last = self._transfers_since(st["last_transfer_time"])
            if moved:
                self._event("transfer", f"{moved:+.2f} USDT deposited/withdrawn - excluded from the bot's equity")
            st["net_transfers"] += moved
            st["last_transfer_time"] = last
        except Exception as e:
            raise GuardUnavailable(str(e)) from e

        realized = st["anchor_bot_equity"] + (wallet - st["anchor_wallet"] - st["net_transfers"])
        equity = realized + unrealized
        st["peak_equity"] = max(st["peak_equity"], realized)
        st["bot_equity"] = equity
        st["drawdown"] = max(0.0, (st["peak_equity"] - equity) / st["peak_equity"]) if st["peak_equity"] > 0 else 1.0

        before = st["tier"]
        if st["halted"] or st["drawdown"] >= self.halt_at:
            if not st["halted"]:
                st["halted"] = True
                self._event("halt", f"drawdown {st['drawdown']:.1%} >= {self.halt_at:.0%} "
                                    f"(equity {equity:.2f}, peak {st['peak_equity']:.2f})")
                self.alert(f"🛑 Drawdown guard: {st['drawdown']:.1%} below the peak ({equity:.2f} vs {st['peak_equity']:.2f} USDT). "
                           f"No new entries until a manual resume. Open positions keep their stop on Binance.\n"
                           f"Resume: python -m src.risk.resume --reason \"...\"")
            st["tier"] = TIER_HALTED
        elif st["drawdown"] >= self.reduce_at:
            st["tier"] = TIER_REDUCED
        else:
            st["tier"] = TIER_NORMAL
        if before != st["tier"] and st["tier"] != TIER_HALTED:
            self._event("tier", f"{before} -> {st['tier']} (drawdown {st['drawdown']:.1%})")
            if st["tier"] == TIER_REDUCED:
                self.alert(f"⚠️ Drawdown {st['drawdown']:.1%} below the peak: risk per trade reduced to "
                           f"{self.reduced_risk:.1%} until the drawdown is back under {self.reduce_at:.0%}")
            else:
                self.alert(f"✅ Drawdown back to {st['drawdown']:.1%}: risk per trade restored to {self.base_risk:.1%}")
        try:
            self._save(st)
        except Exception as e:
            raise GuardUnavailable(f"could not save the guard state: {e}") from e
        self.state = st
        return st

    def entry_terms(self):
        """(risk_per_trade, sizing_capital) for a new entry, or (None, reason) when no entry is allowed."""
        self.unavailable = False
        try:
            st = self.refresh()
            _, _, account_equity = self._account()
        except Exception as e:  # GuardUnavailable, or the second account read failing
            self.unavailable = True
            return None, f"the drawdown guard could not read the account or the database ({e})"
        if st["halted"]:
            return None, (f"the drawdown guard has halted new entries ({st['drawdown']:.1%} below the peak); "
                          f"resume with: python -m src.risk.resume --reason \"...\"")
        risk = self.reduced_risk if st["tier"] == TIER_REDUCED else self.base_risk
        return risk, min(self.capital, st["bot_equity"], account_equity)

    def summary(self):
        st = self.state
        if not st:
            return "drawdown guard: not evaluated yet"
        risk = {TIER_NORMAL: self.base_risk, TIER_REDUCED: self.reduced_risk}.get(st["tier"])
        tier = "HALTED" if st["halted"] else f"{st['tier']} ({risk:.1%} risk)"
        return (f"Drawdown {st['drawdown']:.1%} from peak {st['peak_equity']:.2f} · guard {tier} · "
                f"1% risk at -{self.reduce_at:.0%}, halt at -{self.halt_at:.0%}")


def resume(query, reason):
    """Clear a halt (the explicit restart). The peak is reset to the current realized equity,
    otherwise the guard would halt again at its next check."""
    rows = query("SELECT halted, peak_equity, bot_equity FROM risk_guard WHERE id = 1", fetch=True)
    if not rows:
        return "no guard state yet - nothing to resume"
    halted, peak, equity = rows[0]
    if not halted:
        return f"the guard is not halted (equity {float(equity or 0):.2f}, peak {float(peak):.2f}) - nothing to do"
    query("""UPDATE risk_guard SET halted = FALSE, halted_at = NULL, tier = 'normal',
                 peak_equity = GREATEST(bot_equity, 0.01), drawdown = 0, updated_at = NOW() WHERE id = 1""")
    query("INSERT INTO risk_events (event, detail) VALUES (%s, %s)",
          ("resume", f"{reason} (peak {float(peak):.2f} reset to equity {float(equity or 0):.2f})"))
    return f"resumed: peak reset from {float(peak):.2f} to {float(equity or 0):.2f}; reason recorded"
