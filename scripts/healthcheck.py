"""Health check run every 5 minutes by tradingbot-healthcheck.timer on the server.

Sends ONE Telegram alert when something goes wrong, and one when it is fixed:
  - a service is not running (kafka, producer, bot, dashboard);
  - the bot has written nothing to logs/main_bot.log for 10 minutes (stuck or crashed).
It cannot alert if the whole server is down - for that, an external uptime monitor is needed.
"""
import json
import os
import subprocess
import sys
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT)
from src.monitoring.alerting import send_telegram_alert  # noqa: E402

SERVICES = os.getenv("HEALTHCHECK_SERVICES", "kafka tradingbot-producer tradingbot-bot tradingbot-dashboard").split()
LOG = os.path.join(ROOT, "logs", "main_bot.log")
STATE = os.path.join(ROOT, "logs", "healthcheck_state.json")
SILENT_AFTER = 600  # seconds without a log line


def problems():
    found = []
    for svc in SERVICES:
        r = subprocess.run(["systemctl", "is-active", svc], capture_output=True, text=True)
        if r.stdout.strip() != "active":
            found.append(f"service {svc} is {r.stdout.strip() or 'unknown'}")
    try:
        age = time.time() - os.path.getmtime(LOG)
        if age > SILENT_AFTER:
            found.append(f"the bot has logged nothing for {age / 60:.0f} min")
    except OSError:
        found.append("logs/main_bot.log is missing")
    return found


def main():
    try:
        with open(STATE, encoding="utf-8") as f:
            previous = json.load(f).get("problems", [])
    except (OSError, ValueError):
        previous = []
    current = problems()
    new = [p for p in current if p not in previous]
    fixed = [p for p in previous if p not in current]
    if new:
        send_telegram_alert("🚨 Server health check:\n- " + "\n- ".join(new) +
                            "\nOpen positions keep their stop on Binance. Check: systemctl status 'tradingbot-*'")
    if fixed and not current:
        send_telegram_alert("✅ Server health check: everything is running again")
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    with open(STATE, "w", encoding="utf-8") as f:
        json.dump({"problems": current, "checked": time.strftime("%Y-%m-%d %H:%M:%S")}, f)
    print("OK" if not current else "PROBLEMS: " + "; ".join(current))


if __name__ == "__main__":
    main()
