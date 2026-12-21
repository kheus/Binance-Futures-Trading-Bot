"""Pre-flight check before starting the bot on a new machine (server or PC). Read-only:
it places no order and sends nothing, unless --telegram-test is given.

    .venv/bin/python scripts/check_server.py                  (Linux)
    .venv\\Scripts\\python scripts\\check_server.py             (Windows)
    ... --telegram-test   also sends a test message to your Telegram chat

Checks: Binance reachable from this IP (HTTP 451 = Binance refuses this location), API keys
accepted, clock in sync, PostgreSQL, Kafka, TA-Lib, Telegram token.
"""
import argparse
import os
import socket
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
os.chdir(ROOT)

import requests  # noqa: E402
import yaml  # noqa: E402

results = []


def report(ok, name, detail):
    results.append(ok)
    print(f"{'OK  ' if ok else 'FAIL'} {name:22s} {detail}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--telegram-test", action="store_true", help="send a test message to Telegram")
    args = ap.parse_args()
    try:
        cfg = yaml.safe_load(open("config/config.yaml", encoding="utf-8-sig"))
    except OSError:
        print("FAIL config/config.yaml is missing - copy it from your PC first")
        return 1
    b = cfg["binance"]
    base = b["base_url"].rstrip("/")
    network = "TESTNET" if "testnet" in base else "LIVE (real money)"
    print(f"Network: {network}  ({base})   database: {os.getenv('BOT_DB_NAME', '(from db_config.yaml)')}\n")

    # 1. Binance reachable from this IP, for both networks (451 = location refused)
    for label, url in (("Binance live API", "https://fapi.binance.com"), ("Binance testnet API", "https://testnet.binancefuture.com")):
        try:
            r = requests.get(f"{url}/fapi/v1/time", timeout=10)
            if r.status_code == 451:
                report(False, label, "HTTP 451: Binance refuses connections from this server's location. "
                                     "Use another region; do not try to get around the block.")
            elif r.status_code == 403:
                report(False, label, "HTTP 403: this IP is blocked by Binance (WAF/CloudFront)")
            else:
                r.raise_for_status()
                offset = int(r.json()["serverTime"]) - int(time.time() * 1000)
                report(abs(offset) < 1000, label, f"reachable, clock offset {offset:+d} ms"
                       + ("" if abs(offset) < 1000 else " - fix the clock: sudo timedatectl set-ntp true"))
        except Exception as e:
            report(False, label, f"unreachable: {type(e).__name__}")

    # 2. API keys on the configured network (read-only call)
    try:
        from binance.um_futures import UMFutures
        acct = UMFutures(key=b["api_key"], secret=b["api_secret"], base_url=base).account(recvWindow=10000)
        usdt = next(a for a in acct["assets"] if a["asset"] == "USDT")
        report(True, "API keys", f"accepted on {network}, USDT balance {float(usdt['walletBalance']):.2f}")
    except Exception as e:
        msg = str(e)
        hint = " (IP not allowed: add this server's IP to the key on Binance)" if "-2015" in msg else ""
        report(False, "API keys", f"{msg[:160]}{hint}")

    # 3. PostgreSQL
    try:
        from src.database.db_handler import execute_query, DBNAME
        execute_query("SELECT 1", fetch=True)
        report(True, "PostgreSQL", f"connected to {DBNAME}")
    except Exception as e:
        report(False, "PostgreSQL", str(e)[:160])

    # 4. Kafka
    try:
        with socket.create_connection(("127.0.0.1", 9092), timeout=3):
            report(True, "Kafka", "listening on localhost:9092")
    except OSError:
        report(False, "Kafka", "nothing on localhost:9092 (sudo systemctl status kafka)")

    # 5. TA-Lib
    try:
        import numpy as np
        import talib
        talib.EMA(np.arange(50, dtype=float), 10)
        report(True, "TA-Lib", f"version {talib.__version__}")
    except Exception as e:
        report(False, "TA-Lib", str(e)[:160])

    # 6. Telegram
    tg = cfg.get("telegram") or {}
    if not tg.get("token") or not tg.get("chat_id"):
        report(False, "Telegram", "no token/chat_id in config.yaml - alerts are disabled")
    else:
        try:
            me = requests.get(f"https://api.telegram.org/bot{tg['token']}/getMe", timeout=10).json()
            ok = bool(me.get("ok"))
            detail = f"bot @{me['result']['username']}" if ok else f"token refused ({me.get('description')})"
            if ok and args.telegram_test:
                from src.monitoring.alerting import send_telegram_alert
                ok = send_telegram_alert(f"✅ Test from the server {socket.gethostname()}: alerts work")
                detail += ", test message sent" if ok else ", test message FAILED"
            report(ok, "Telegram", detail)
        except Exception as e:
            report(False, "Telegram", f"unreachable: {type(e).__name__}")

    print(f"\n{sum(results)}/{len(results)} checks passed")
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
