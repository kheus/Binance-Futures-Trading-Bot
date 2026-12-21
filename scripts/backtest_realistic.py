"""Realistic backtest of the trend_breakout strategy, and the drawdown-guard simulation.

    .venv/Scripts/python.exe scripts/backtest_realistic.py            (downloads data on first run)
    .venv/Scripts/python.exe scripts/backtest_realistic.py --refresh  (re-download)

Uses the bot's own strategy code (src/trade_execution/trend_breakout.py) on Binance USD-M 4h
candles for BTCUSDT and ETHUSDT since Sept 2019, plus real funding rates. Costs: 0.05% taker
fee per side, entry slippage, stop slippage, funding paid/received every 8h, stop fills at the
bar open when price gaps through the stop. Public market data only - no API key needed.
Data is cached in logs/backtest_data/ (git-ignored).

Results on 2026-12-21 (risk 2%, capital 1000, stop slippage 0.1%):
  2022-02 -> 2026-12 : 427 trades, PF 1.52, +2195, max DD 21%
  2019-11 -> 2022-02 : 181 trades, PF 1.88, +1426 (out of sample: never used to pick parameters)
  2019-11 -> 2026-12 : 608 trades, PF 1.62, t-stat 2.97, every calendar year positive
The guard bootstrap (5 years, blocks of 20 trades) chose: -20% -> 1% risk, halt at -35%.
"""
import argparse, os, sys, time, math
import numpy as np, pandas as pd, requests
from dataclasses import replace
ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
from src.trade_execution.trend_breakout import TrendParams, add_indicators, entry_signal, initial_stop, trailed_stop, position_size
SYMS = ("BTCUSDT", "ETHUSDT")
DATA = os.path.join(ROOT, "logs", "backtest_data")


def download(folder, since="2019-09-01"):
    os.makedirs(folder, exist_ok=True)
    end = int(time.time() * 1000)
    for sym in SYMS:
        start, rows = int(pd.Timestamp(since, tz="UTC").timestamp() * 1000), []
        while start < end:
            k = requests.get("https://fapi.binance.com/fapi/v1/klines",
                             params={"symbol": sym, "interval": "4h", "startTime": start, "limit": 1500}, timeout=20).json()
            if not k: break
            rows += [[x[0], float(x[1]), float(x[2]), float(x[3]), float(x[4]), float(x[5])] for x in k]
            start = k[-1][0] + 4 * 3600_000; time.sleep(0.15)
        d = pd.DataFrame(rows, columns=["open_time", "open", "high", "low", "close", "volume"]).drop_duplicates("open_time")
        d = d[d.open_time + 4 * 3600_000 <= end]  # closed bars only
        d.to_csv(f"{folder}/{sym}_4h.csv", index=False)
        start, fr = int(pd.Timestamp(since, tz="UTC").timestamp() * 1000), []
        while start < end:
            f = requests.get("https://fapi.binance.com/fapi/v1/fundingRate",
                             params={"symbol": sym, "startTime": start, "limit": 1000}, timeout=20).json()
            if not f: break
            fr += [[x["fundingTime"], float(x["fundingRate"])] for x in f]
            start = f[-1]["fundingTime"] + 1; time.sleep(0.3)
        pd.DataFrame(fr, columns=["time", "rate"]).drop_duplicates("time").to_csv(f"{folder}/{sym}_funding.csv", index=False)
        print(f"downloaded {sym}: {len(d)} bars, {len(fr)} funding rates")


def load(folder):
    raw, fund = {}, {}
    for s in SYMS:
        d = pd.read_csv(f"{folder}/{s}_4h.csv"); d.index = pd.to_datetime(d.open_time, unit="ms"); raw[s] = d
        try:
            f = pd.read_csv(f"{folder}/{s}_funding.csv")
            # funding stamps are a few ms after the hour: round to the bar open
            fund[s] = pd.Series(f.rate.values, index=pd.to_datetime(f.time, unit="ms").dt.floor("h")).groupby(level=0).sum()
        except FileNotFoundError:
            fund[s] = pd.Series(dtype=float)
    return raw, fund

def run(raw, fund, P=TrendParams(), risk=0.02, start="2022-02-03", end="2026-12-19", fee=0.0005, slip_in=0.0002,
        slip_stop=0.0002, gap_fill=False, funding=False, sizing="fixed", cap0=1000.0, trades_out=None):
    data = {s: add_indicators(d.copy(), P) for s, d in raw.items()}
    idx = sorted(set().union(*[d.index for d in data.values()]))
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    eq = peak = cap0; mdd = mdd_pct = 0.0; pos = {}; tr = []; fees = fund_paid = 0.0
    for ts in idx:
        if ts > end: break
        for s in list(pos):
            if ts not in data[s].index: continue
            r = data[s].loc[ts]; p = pos[s]; lg = p["side"] == "buy"; sg = 1 if lg else -1
            if funding and ts > p["entry_ts"] and ts in fund[s].index:
                c = fund[s][ts] * p["qty"] * r.open * sg; eq -= c; p["funding"] += c; fund_paid += c
            hit = (lg and r.low <= p["stop"]) or (not lg and r.high >= p["stop"])
            if hit:
                px = p["stop"]
                if gap_fill and ((lg and r.open < px) or (not lg and r.open > px)): px = r.open
                x = px * (1 - slip_stop * sg); f = fee * p["qty"] * (p["entry"] + x); fees += f
                pnl = (x - p["entry"]) * p["qty"] * sg - f
                eq += pnl
                tr.append({"exit_ts": ts, "sym": s, "side": p["side"], "pnl": pnl - p["funding"], "funding": p["funding"],
                           "R": (pnl - p["funding"]) / p["risk_usdt"], "bars": p["bars"]})
                del pos[s]
            else:
                p["stop"] = trailed_stop(p["side"], p["stop"], r.close, r.atr, P); p["bars"] += 1
            peak = max(peak, eq); mdd = max(mdd, peak - eq); mdd_pct = max(mdd_pct, (peak - eq) / peak)
        if ts < start: continue
        for s in SYMS:
            if s in pos or len(pos) >= 2 or ts not in data[s].index: continue
            r = data[s].loc[ts]; a = entry_signal(r)
            if not a: continue
            sg = 1 if a == "buy" else -1; e = r.close * (1 + slip_in * sg); st = initial_stop(a, e, r.atr, P)
            cap = cap0 if sizing == "fixed" else (min(cap0, eq) if sizing == "live" else eq)
            if cap <= 0: continue
            q = position_size(cap, risk, e, st, P)
            pos[s] = {"side": a, "entry": e, "stop": st, "qty": q, "entry_ts": ts + pd.Timedelta(hours=4), "funding": 0.0,
                      "risk_usdt": cap * risk, "bars": 0}
    t = pd.DataFrame(tr)
    if trades_out is not None: trades_out.extend(tr)
    if t.empty: return {"trades": 0}
    yrs = (min(end, idx[-1]) - start).days / 365.25
    wins, losses = t.pnl[t.pnl > 0], t.pnl[t.pnl <= 0]
    streak = best = 0
    for v in t.pnl: streak = streak + 1 if v <= 0 else 0; best = max(best, streak)
    yearly = t.groupby(t.exit_ts.dt.year).pnl.sum().round().astype(int).to_dict()
    return {"net": round(eq - cap0), "cagr_%": round(((eq / cap0) ** (1 / yrs) - 1) * 100, 1) if eq > 0 else -100,
            "PF": round(wins.sum() / -losses.sum(), 2), "trades": len(t), "win_%": round(len(wins) / len(t) * 100, 1),
            "avg_R": round(t.R.mean(), 3), "mdd": round(mdd), "mdd_%": round(mdd_pct * 100, 1), "fees": round(fees),
            "funding": round(fund_paid), "max_loss_streak": best, "years": yearly}


def bootstrap_guard(R, base=0.02, reduce_at=0.20, low=0.01, halt_at=0.35, n=10000, length=430, block=20, seed=11, cap0=1000.0):
    """Same rule as src/risk/drawdown_guard.py, on resampled blocks of real trades (R multiples)."""
    rng = np.random.default_rng(seed); fin, mdd, stops = [], [], 0
    for _ in range(n):
        r = []
        while len(r) < length:
            i = rng.integers(0, len(R) - block); r.extend(R[i:i + block])
        e = pk = cap0; m = 0
        for v in r[:length]:
            risk = low if (pk - e) / pk >= reduce_at else base
            e += v * risk * min(cap0, e); pk = max(pk, e); m = max(m, (pk - e) / pk)
            if (pk - e) / pk >= halt_at: stops += 1; break
        fin.append(e - cap0); mdd.append(m)
    return {"median_net": round(float(np.median(fin))), "p10_net": round(float(np.percentile(fin, 10))),
            "p_halt_%": round(stops / n * 100, 1), "dd_p95_%": round(float(np.percentile(mdd, 95)) * 100, 1)}


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Realistic backtest + drawdown guard simulation")
    ap.add_argument("--refresh", action="store_true", help="re-download candles and funding")
    ap.add_argument("--risk", type=float, default=0.02)
    a = ap.parse_args()
    if a.refresh or not os.path.exists(f"{DATA}/BTCUSDT_4h.csv"):
        download(DATA)
    raw, fund = load(DATA)
    K = ["net", "PF", "trades", "win_%", "avg_R", "mdd", "mdd_%", "fees", "funding", "max_loss_streak"]
    real = dict(funding=True, gap_fill=True, slip_stop=0.001)
    pess = dict(funding=True, gap_fill=True, slip_stop=0.002, slip_in=0.0005)
    for label, kw in [("2022-02 -> now, old costs", dict(start="2022-02-03")), ("2022-02 -> now, realistic", dict(start="2022-02-03", **real)),
                      ("2022-02 -> now, pessimistic", dict(start="2022-02-03", **pess)),
                      ("2019-11 -> 2022-02 (out of sample), realistic", dict(start="2019-11-01", end="2022-02-03", **real)),
                      ("2019-11 -> now, realistic", dict(start="2019-11-01", **real))]:
        kw.setdefault("end", "2099-01-01")
        r = run(raw, fund, risk=a.risk, **kw)
        print(f"{label:48s}", {k: r[k] for k in K}, r["years"])
    tr = []; run(raw, fund, risk=a.risk, start="2019-11-01", end="2099-01-01", trades_out=tr, **real)
    R = np.array([t["R"] for t in tr])
    print(f"R per trade: mean {R.mean():.3f}, sd {R.std():.2f}, t-stat {R.mean() / R.std() * math.sqrt(len(R)):.2f}")
    for label, args in [("no tier, halt -35%", (a.risk, 1.0, a.risk, 0.35)), ("-15% -> 0.5%, halt -30%", (a.risk, 0.15, 0.005, 0.30)),
                        ("-20% -> 1%, halt -35% (live rule)", (a.risk, 0.20, 0.01, 0.35))]:
        print(f"guard {label:34s}", bootstrap_guard(R, *args))
