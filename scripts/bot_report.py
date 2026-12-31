"""Read-only status report of the bot running on this PC, written for the monitoring agent.

    .venv/Scripts/python.exe scripts/bot_report.py            (last 24 hours)
    .venv/Scripts/python.exe scripts/bot_report.py --hours 6

It never places, moves or cancels an order, never writes to the database and never starts or stops
anything. It prints facts, then the findings: CRITICAL (act now), WARNING (worth knowing), or none.
On a live (non-testnet) config the exchange part is skipped unless --live is given.
URLs are stripped of their parameters, so signatures and listen keys are never printed.
"""
import argparse
import datetime as dt
import glob
import os
import re
import socket
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
TESTNET = "https://testnet.binancefuture.com"
ENTRY_WINDOW = dt.timedelta(minutes=15)   # main_bot.TREND_MAX_ENTRY_DELAY_MS: later signals are ignored
BAR = dt.timedelta(hours=4)
SILENT = dt.timedelta(minutes=5)
PROCESSES = {"bot": "main_bot.py", "price producer": "kafka_consumer.py", "dashboard": "src.dashboard.app"}
LINE = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+ - (\w+) - (.*)")
EVAL = re.compile(r"\[Trend\] (\w+) \S+ bar closed at ([\d.]+) \| EMA\d+=([\d.]+) ATR=([\d.]+) high\d+=([\d.]+) low\d+=([\d.]+)")


# ---------------------------------------------------------------- pure checks (no I/O)
def clean(msg):
    """Drop URL parameters (signature, listenKey) and shorten."""
    msg = re.sub(r"\?[^\s'\")]*", "", msg)
    msg = re.sub(r"(?i)(signature|listenkey|token|api_?key|secret)=[^\s&'\"]+", r"\1=***", msg)
    msg = re.sub(r"/bot\d+:[\w-]+", "/bot***", msg)
    return msg[:160]


def parse(lines, since):
    out = []
    for raw in lines:
        m = LINE.match(raw)
        if m:
            t = dt.datetime.strptime(m[1], "%Y-%m-%d %H:%M:%S")
            if t >= since:
                out.append((t, m[2], m[3].strip()))
    return sorted(out, key=lambda r: r[0])


def find_gaps(rows, limit=SILENT):
    """Silences longer than `limit`. A PC that wakes for a few seconds is still one pause."""
    out = []
    for a, b in zip(rows, rows[1:]):
        if b[0] - a[0] > limit:
            if out and a[0] - out[-1][1] < dt.timedelta(minutes=1):
                out[-1] = (out[-1][0], b[0])
            else:
                out.append((a[0], b[0]))
    return out


def lost_signals(bars, held):
    """Late signals the bot could have taken: none if that symbol already had a position then.
    held: [(symbol, opened, closed or None if still open)]"""
    return [b for b in bars if b["missed"] and b["signal"] and
            not any(s == b["symbol"] and o <= b["close"] and (c is None or c > b["close"]) for s, o, c in held)]


def bar_closes(start, end, utc_offset):
    """Local times of the 4h closes in (start, end]. Binance bars close at 00/04/.../20 UTC."""
    t = (start - utc_offset).replace(minute=0, second=0, microsecond=0)
    t -= dt.timedelta(hours=t.hour % 4)
    out = []
    while t + utc_offset <= end:
        if t + utc_offset > start:
            out.append(t + utc_offset)
        t += BAR
    return out


def evaluations(rows):
    out = []
    for t, _, msg in rows:
        m = EVAL.search(msg)
        if m:
            close, ema, atr, hi, lo = map(float, m.groups()[1:])
            sig = "LONG" if close > ema and close > hi else "SHORT" if close < ema and close < lo else None
            out.append(dict(time=t, symbol=m[1], close=close, ema=ema, atr=atr, hi=hi, lo=lo, signal=sig))
    return out


def check_bars(evals, closes, symbols, now):
    """How each 4h close was handled. A signal seen more than 15 min late is ignored by the bot."""
    res = []
    for c in closes:
        for s in symbols:
            ev = next((e for e in evals if e["symbol"] == s and c <= e["time"] < c + BAR), None)
            if ev:
                late = ev["time"] - c
                res.append(dict(close=c, symbol=s, late=late, signal=ev["signal"], missed=late > ENTRY_WINDOW))
            elif now - c > ENTRY_WINDOW:
                res.append(dict(close=c, symbol=s, late=None, signal=None, missed=True))
    return res


def group_errors(rows):
    g = {}
    for t, level, msg in rows:
        if level in ("ERROR", "CRITICAL"):
            k = re.sub(r"[\d.]+", "#", clean(msg))[:70]
            e = g.setdefault(k, dict(n=0, first=t, last=t, msg=clean(msg)))
            e["n"] += 1
            e["last"] = max(e["last"], t)
    return sorted(g.values(), key=lambda e: -e["n"])


def check_positions(positions, stops, db_open):
    """positions {sym: signed qty}, stops [(sym, side)], db_open {sym: qty}. Returns (critical, warning)."""
    crit, warn = [], []
    for s, q in positions.items():
        need = "SELL" if q > 0 else "BUY"
        if not any(x == s and side == need for x, side in stops):
            crit.append(f"{s}: position {q} has NO protective stop on Binance")
        if db_open is not None and s not in db_open:
            warn.append(f"{s}: position {q} on Binance is not recorded as open in the database")
        elif db_open is not None and abs(abs(q) - db_open[s]) > 1e-9:
            warn.append(f"{s}: quantity differs (Binance {abs(q)}, database {db_open[s]})")
    for s in db_open or {}:
        if s not in positions:
            warn.append(f"{s}: open in the database but not on Binance")
    for s in sorted({x for x, _ in stops} - set(positions)):
        warn.append(f"{s}: stop order left without a position")
    return crit, warn


# ---------------------------------------------------------------- readers
def port_open(port):
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", port)) == 0


def windows_state():
    cmd = ("Get-CimInstance Win32_Process -Filter \"Name='python.exe'\" | ForEach-Object { if ($_.CommandLine) { $_.CommandLine } else { 'HIDDEN' } }; "
           "'BATTERY ' + ((Get-CimInstance Win32_Battery | ForEach-Object { \"$($_.BatteryStatus) $($_.EstimatedChargeRemaining)\" }) -join '')")
    r = subprocess.run(["powershell", "-NoProfile", "-Command", cmd], capture_output=True, text=True, timeout=45)
    if r.returncode:
        raise RuntimeError(r.stderr.strip()[:150])
    lines = r.stdout.splitlines()
    bat = next((x.split()[1:] for x in lines if x.startswith("BATTERY")), [])
    # A program started as administrator hides its command line: unknown (None), not stopped.
    hidden = "HIDDEN" in lines
    return {n: any(p in x for x in lines) or (None if hidden else False) for n, p in PROCESSES.items()}, bat


def read_db(name):
    import psycopg2
    import yaml
    from dotenv import load_dotenv
    load_dotenv(os.path.join(ROOT, ".env"))
    path = os.path.join(ROOT, "config", "db_config.yaml")
    with open(path if os.path.exists(path) else path + ".template", encoding="utf-8-sig") as f:
        c = yaml.safe_load(f)["database"]["postgresql"]
    k = psycopg2.connect(host=os.getenv("DB_HOST") or c["host"], port=os.getenv("DB_PORT") or c.get("port", 5432),
                         dbname=name, user=os.getenv("DB_USER") or c["user"],
                         password=os.getenv("DB_PASSWORD") or c["password"], connect_timeout=10)
    k.set_session(readonly=True)
    q = k.cursor()

    def rows(sql):
        q.execute(sql)
        return q.fetchall()
    try:
        return dict(
            guard=rows("SELECT tier, halted, drawdown, peak_equity, bot_equity, updated_at FROM risk_guard WHERE id = 1"),
            prices=rows("SELECT symbol, max(timestamp) FROM price_data GROUP BY 1"),
            open=rows("SELECT symbol, sum(quantity) FROM trades WHERE upper(status) NOT IN ('CLOSED','CANCELED','REJECTED') GROUP BY 1"),
            closed=rows("SELECT closed_at, symbol, side, price, exit_price, pnl, strategy FROM trades "
                        "WHERE upper(status) = 'CLOSED' AND closed_at IS NOT NULL ORDER BY closed_at DESC LIMIT 5"),
            held=rows("SELECT symbol, timestamp, closed_at FROM trades WHERE closed_at IS NOT NULL OR upper(status) NOT IN ('CLOSED','CANCELED','REJECTED')"),
            totals=rows("SELECT coalesce(strategy, 'unknown'), count(*), sum(pnl) FROM trades WHERE upper(status) = 'CLOSED' GROUP BY 1"))
    finally:
        k.close()


def read_exchange(cfg):
    from binance.um_futures import UMFutures
    c = UMFutures(key=cfg["api_key"], secret=cfg["api_secret"], base_url=cfg["base_url"], timeout=15)
    pos = [p for p in c.get_position_risk(recvWindow=10000) if float(p["positionAmt"])]
    stops = [(o["symbol"], o["side"], o.get("stopPrice")) for o in c.get_orders(recvWindow=10000) if "STOP" in o["type"]]
    algo = c.sign_request("GET", "/fapi/v1/openAlgoOrders", {"recvWindow": 10000})
    algo = algo if isinstance(algo, list) else algo.get("orders", [])
    stops += [(o["symbol"], o["side"], o.get("triggerPrice")) for o in algo if "STOP" in (o.get("orderType") or "")]
    return pos, stops


# ---------------------------------------------------------------- report
def main():
    ap = argparse.ArgumentParser(description="Read-only bot report")
    ap.add_argument("--hours", type=float, default=24)
    ap.add_argument("--db", default="trading_bot_testnet")
    ap.add_argument("--live", action="store_true", help="also read the exchange when the config is not testnet")
    a = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8")
    import yaml
    with open(os.path.join(ROOT, "config", "config.yaml"), encoding="utf-8") as f:
        cfg = yaml.safe_load(f)["binance"]
    now = dt.datetime.now()
    offset = now.astimezone().utcoffset()
    testnet = cfg["base_url"].rstrip("/") == TESTNET
    symbols = cfg["symbols"]
    crit, warn = [], []
    print(f"BOT REPORT {now:%Y-%m-%d %H:%M} local time | {'testnet' if testnet else 'LIVE'} | last {a.hours:g} h")
    print(f"settings: capital {cfg['capital']}, risk {cfg['risk_per_trade']:.1%}, leverage {cfg['leverage']}x, symbols {', '.join(symbols)}")

    print("\n[Programs]")
    try:
        procs, bat = windows_state()
        for n, up in procs.items():
            print(f"  {n}: {'running' if up else 'unknown (started as administrator?)' if up is None else 'STOPPED'}")
            if up is None:
                warn.append(f"{n}: cannot tell if it runs, a Python program was started as administrator")
            elif not up:
                (warn if n == "dashboard" else crit).append(f"{n} is not running")
        if len(bat) == 2:
            plugged = bat[0] != "1"
            print(f"  power: {'plugged in' if plugged else 'ON BATTERY'}, {bat[1]}%")
            if not plugged:
                warn.append(f"PC on battery ({bat[1]}%): it sleeps when the lid is closed, and the bot pauses")
    except Exception as e:
        warn.append(f"could not read the running programs: {clean(str(e))}")
    if not port_open(9092):
        crit.append("Kafka is not running (port 9092)")

    print("\n[Activity]")
    lines, bars = [], []
    for p in glob.glob(os.path.join(ROOT, "logs", "main_bot.log*")):
        with open(p, encoding="utf-8", errors="replace") as f:
            lines += f.readlines()
    since = now - dt.timedelta(hours=a.hours)
    rows = parse(lines, since)
    if not rows:
        crit.append(f"the bot has logged nothing in the last {a.hours:g} h")
    else:
        quiet = now - rows[-1][0]
        print(f"  last log line {quiet.total_seconds():.0f} s ago")
        if quiet > SILENT:
            crit.append(f"the bot has logged nothing for {quiet.total_seconds() / 60:.0f} min")
        gaps = find_gaps(rows)
        for x, y in gaps:
            print(f"  pause {x:%d %H:%M} -> {y:%d %H:%M} ({(y - x).total_seconds() / 3600:.1f} h; PC asleep or bot stopped)")
        if gaps:
            total = sum(((y - x) for x, y in gaps), dt.timedelta())
            warn.append(f"the bot was paused {len(gaps)} time(s), {total.total_seconds() / 3600:.1f} h in total")
        evals = evaluations(rows)
        closes = bar_closes(rows[0][0], now, offset)
        bars = check_bars(evals, closes, symbols, now)
        missed = [b for b in bars if b["missed"]]
        print(f"  4h closes: {len(closes)}, analysed within 15 min: {len(bars) - len(missed)}/{len(bars)} (symbol x close)")
        for b in missed:
            how = "not analysed" if b["late"] is None else f"analysed {b['late'].total_seconds() / 60:.0f} min late"
            print(f"    {b['close']:%d %H:%M} {b['symbol']}: {how}{', signal ' + b['signal'] if b['signal'] else ''}")
        if missed:
            warn.append(f"{len(missed)} analysis(es) too late to open a trade")
        for s in symbols:
            e = next((e for e in reversed(evals) if e["symbol"] == s), None)
            if e:
                print(f"  {s} ({e['time']:%d %H:%M}): close {e['close']:g} | long above {max(e['ema'], e['hi']):g} | short below {min(e['ema'], e['lo']):g}")
        errs = group_errors(rows)
        print(f"  errors: {sum(e['n'] for e in errs)}")
        for e in errs[:8]:
            print(f"    x{e['n']} last {e['last']:%d %H:%M}: {e['msg']}")
        recent = sum(1 for t, lv, _ in rows if lv in ("ERROR", "CRITICAL") and now - t < dt.timedelta(minutes=15))
        if recent:
            warn.append(f"{recent} error(s) in the last 15 min")

    print("\n[Database]")
    db_open = None
    try:
        d = read_db(a.db)
        db_open = {s: float(q) for s, q in d["open"]}
        if d["guard"]:
            tier, halted, dd, peak, eq, upd = d["guard"][0]
            print(f"  drawdown guard: {'HALTED' if halted else tier}, drawdown {float(dd):.1%}, equity {float(eq):.2f}, peak {float(peak):.2f}")
            if halted:
                crit.append("the drawdown guard has halted new trades")
            elif tier != "normal":
                warn.append(f"drawdown {float(dd):.1%}: risk per trade is reduced")
            age = now - upd.replace(tzinfo=None)   # the bot stores local time
            if age > dt.timedelta(minutes=15):
                warn.append(f"drawdown guard not updated for {age.total_seconds() / 60:.0f} min")
        else:
            warn.append("no drawdown guard state in the database")
        seen = {s: dt.datetime.fromtimestamp(int(t) / 1000) for s, t in d["prices"]}
        for s in symbols:
            age = now - seen[s] if s in seen else None
            print(f"  {s} last price: {'none' if age is None else f'{age.total_seconds():.0f} s ago'}")
            if age is None or age > SILENT:
                crit.append(f"{s}: no fresh price")
        held = [(s, o.replace(tzinfo=None), c and c.replace(tzinfo=None)) for s, o, c in d["held"]]
        for b in lost_signals(bars, held):
            warn.append(f"trade missed because the bot was paused: {b['symbol']} {b['signal']} at {b['close']:%d %H:%M}")
        for t, s, side, px, ex, pnl, strat in d["closed"]:
            if t.replace(tzinfo=None) >= since:
                print(f"  closed {t:%d %H:%M} {s} {side} {float(px):g} -> {float(ex):g}, pnl {float(pnl):+.2f} (opened by {strat})")
        for strat, n, pnl in d["totals"]:
            print(f"  all closed trades opened by {strat}: {n}, pnl {float(pnl or 0):+.2f}")
    except Exception as e:
        crit.append(f"database not readable: {clean(str(e))}")

    print("\n[Binance]")
    if not testnet and not a.live:
        print("  live account: skipped (use --live)")
    else:
        try:
            pos, stops = read_exchange(cfg)
            for p in pos:
                print(f"  {p['symbol']} {p['positionAmt']} entry {float(p['entryPrice']):g} mark {float(p['markPrice']):g} pnl {float(p['unRealizedProfit']):+.2f}")
            for s, side, trig in stops:
                print(f"  stop {s} {side} at {trig}")
            if not pos:
                print("  no open position")
            c, w = check_positions({p["symbol"]: float(p["positionAmt"]) for p in pos}, [x[:2] for x in stops], db_open)
            crit += c
            warn += w
        except Exception as e:
            crit.append(f"Binance not readable, so positions and stops are UNKNOWN: {clean(str(e))}")

    print(f"\nSTATUS: {'CRITICAL' if crit else 'WARNING' if warn else 'OK'}")
    for x in crit:
        print(f"  CRITICAL: {x}")
    for x in warn:
        print(f"  WARNING: {x}")


if __name__ == "__main__":
    main()
