#!/usr/bin/env bash
# One-time setup of the light bot on a small Ubuntu 24.04 server (1 GB RAM is enough, for example
# Oracle's always-free VM.Standard.E2.1.Micro). Run from the project folder as the normal user:
#
#     bash deploy/light/install.sh [trading_bot_testnet|trading_bot]
#
# Safe to run again. It does NOT start the bot: copy config/config.yaml first, then
#     sudo systemctl enable --now tradingbot-light tradingbot-healthcheck.timer tradingbot-dashboard
# Never run two bots on the same Binance account at the same time.
set -euo pipefail
APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
APP_USER="$(id -un)"
DB_NAME="${1:-trading_bot_testnet}"
[ "$(id -u)" -ne 0 ] || { echo "Run as your normal user, not root."; exit 1; }
cd "$APP_DIR"

if ! swapon --show | grep -q /swapfile; then
    sudo fallocate -l 1G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile >/dev/null && sudo swapon /swapfile
    grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3-venv >/dev/null
[ -d .venv ] || python3 -m venv .venv
.venv/bin/pip install -q --no-cache-dir --only-binary=:all: -r requirements-light.txt

mkdir -p logs data
sudo mkdir -p /etc/tradingbot
if [ ! -f /etc/tradingbot/bot.env ]; then
    sudo tee /etc/tradingbot/bot.env >/dev/null <<ENV
BOT_LIGHT=1
# trading_bot_testnet on the testnet, trading_bot for real money (must match base_url in config.yaml).
BOT_DB_NAME=${DB_NAME}
PYTHONPATH=${APP_DIR}
PYTHONUNBUFFERED=1
PYTHONIOENCODING=utf-8
HEALTHCHECK_SERVICES=tradingbot-light
ENV
fi
for unit in deploy/light/*.service deploy/light/*.timer; do
    sed -e "s#@APP_DIR@#${APP_DIR}#g" -e "s#@APP_USER@#${APP_USER}#g" "$unit" | sudo tee "/etc/systemd/system/$(basename "$unit")" >/dev/null
done
sudo systemctl daemon-reload
echo "Installed. The bot is not started."
