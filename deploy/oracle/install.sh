#!/usr/bin/env bash
# One-time setup of the trading bot on an Ubuntu 24.04 server (Oracle Cloud Ampere A1 / ARM64,
# or x86_64). Run from the project folder, as the normal user (it uses sudo when needed):
#
#     bash deploy/oracle/install.sh
#
# Safe to run again: existing database passwords, Kafka data and config files are kept.
# It installs: system packages, the TA-Lib C library, Java + Kafka (KRaft, 512 MB heap),
# PostgreSQL with a dedicated role and the two databases, the Python venv, and the systemd
# services. It does NOT start the bot: copy config/config.yaml first (see deploy/oracle/README.md).
set -euo pipefail

APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
APP_USER="$(id -un)"
KAFKA_VERSION="${KAFKA_VERSION:-4.4.0}"
TALIB_VERSION="${TALIB_VERSION:-0.6.4}"
ENV_DIR=/etc/tradingbot
ENV_FILE=$ENV_DIR/bot.env
ARCH="$(dpkg --print-architecture)"   # arm64 on Ampere, amd64 on x86

say() { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }

[ "$(id -u)" -ne 0 ] || { echo "Run as your normal user (not root); the script calls sudo itself."; exit 1; }
[ -f "$APP_DIR/src/processing_core/main_bot.py" ] || { echo "Run this from the project folder."; exit 1; }

say "System packages"
sudo apt-get update -y
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y \
    python3 python3-venv python3-dev build-essential git curl wget ca-certificates \
    postgresql openjdk-21-jre-headless jq

say "Swap file (2 GB safety margin)"
if ! swapon --show | grep -q /swapfile; then
    sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile
    grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi

say "TA-Lib C library $TALIB_VERSION"
if ! ldconfig -p | grep -q libta-lib; then
    tmp="$(mktemp -d)"
    deb="ta-lib_${TALIB_VERSION}_${ARCH}.deb"
    if wget -q -O "$tmp/$deb" "https://github.com/ta-lib/ta-lib/releases/download/v${TALIB_VERSION}/${deb}"; then
        sudo apt-get install -y "$tmp/$deb"
    else
        echo "No prebuilt package for $ARCH - building from source"
        wget -q -O "$tmp/src.tgz" "https://github.com/ta-lib/ta-lib/releases/download/v${TALIB_VERSION}/ta-lib-${TALIB_VERSION}-src.tar.gz"
        tar -xzf "$tmp/src.tgz" -C "$tmp"
        (cd "$tmp/ta-lib-${TALIB_VERSION}" && ./configure --prefix=/usr && make -j"$(nproc)" && sudo make install)
    fi
    sudo ldconfig
    rm -rf "$tmp"
fi

say "Kafka $KAFKA_VERSION (KRaft, single node, localhost only)"
if [ ! -x /opt/kafka/bin/kafka-server-start.sh ]; then
    id kafka >/dev/null 2>&1 || sudo useradd --system --home /opt/kafka --shell /usr/sbin/nologin kafka
    tmp="$(mktemp -d)"
    wget -q -O "$tmp/kafka.tgz" "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}.tgz"
    sudo mkdir -p /opt/kafka
    sudo tar -xzf "$tmp/kafka.tgz" -C /opt/kafka --strip-components=1
    rm -rf "$tmp"
    props=/opt/kafka/config/server.properties
    # Listen on localhost only and keep the data out of /tmp.
    sudo sed -i 's#^log.dirs=.*#log.dirs=/var/lib/kafka#' "$props"
    sudo sed -i 's#^listeners=.*#listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093#' "$props"
    sudo sed -i 's#^advertised.listeners=.*#advertised.listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093#' "$props"
    sudo mkdir -p /var/lib/kafka
    sudo chown -R kafka:kafka /opt/kafka /var/lib/kafka
    cluster_id="$(sudo -u kafka /opt/kafka/bin/kafka-storage.sh random-uuid)"
    sudo -u kafka /opt/kafka/bin/kafka-storage.sh format --standalone -t "$cluster_id" -c "$props"
fi

say "PostgreSQL role and databases"
sudo mkdir -p "$ENV_DIR"
if [ ! -f "$ENV_FILE" ]; then
    db_pass="$(openssl rand -hex 24)"
    sudo -u postgres psql -v ON_ERROR_STOP=1 -q <<SQL
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'tradingbot') THEN
    CREATE ROLE tradingbot LOGIN PASSWORD '${db_pass}';
  ELSE
    ALTER ROLE tradingbot PASSWORD '${db_pass}';
  END IF;
END \$\$;
SQL
    sudo tee "$ENV_FILE" >/dev/null <<ENV
# Read by the tradingbot-* services. Keep private (mode 640, group $APP_USER).
DB_HOST=localhost
DB_PORT=5432
DB_USER=tradingbot
DB_PASSWORD=${db_pass}
# trading_bot_testnet for the testnet, trading_bot for real money (also change base_url in config.yaml).
BOT_DB_NAME=trading_bot_testnet
PYTHONPATH=${APP_DIR}
PYTHONUNBUFFERED=1
ENV
    sudo chown root:"$APP_USER" "$ENV_FILE"
    sudo chmod 640 "$ENV_FILE"
fi
# Interactive shells get the same settings, so check_server.py and src.risk.resume work by hand.
grep -q 'tradingbot/bot.env' ~/.bashrc || cat >> ~/.bashrc <<'RC'
# trading bot: database settings and PYTHONPATH for manual commands
[ -r /etc/tradingbot/bot.env ] && { set -a; . /etc/tradingbot/bot.env; set +a; }
RC
for db in trading_bot_testnet trading_bot; do
    sudo -u postgres psql -tAc "SELECT 1 FROM pg_database WHERE datname = '$db'" | grep -q 1 \
        || sudo -u postgres createdb -O tradingbot "$db"
done

say "Python environment"
cd "$APP_DIR"
[ -d .venv ] || python3 -m venv .venv
.venv/bin/pip install --upgrade pip wheel -q
.venv/bin/pip install -r requirements-server.txt

say "Config files"
mkdir -p logs
[ -f config/kafka_config_local.yaml ] || cat > config/kafka_config_local.yaml <<'YAML'
kafka:
  bootstrap_servers: "localhost:9092"
  topic: "binance_btcusdt_kline_1m"
YAML

say "systemd services"
for unit in deploy/oracle/systemd/*.service deploy/oracle/systemd/*.timer; do
    name="$(basename "$unit")"
    sed -e "s#@APP_DIR@#${APP_DIR}#g" -e "s#@APP_USER@#${APP_USER}#g" "$unit" | sudo tee "/etc/systemd/system/$name" >/dev/null
done
sudo systemctl daemon-reload
sudo systemctl enable --now kafka.service
sudo systemctl enable tradingbot-producer.service tradingbot-bot.service tradingbot-dashboard.service tradingbot-healthcheck.timer

say "Done"
echo "Open a new SSH session (or run: source ~/.bashrc) so manual commands see the database settings."
if [ -f config/config.yaml ]; then
    echo "config/config.yaml found. Next: .venv/bin/python scripts/check_server.py, then"
    echo "  sudo systemctl start tradingbot-producer tradingbot-bot tradingbot-dashboard tradingbot-healthcheck.timer"
else
    echo "Next: copy config/config.yaml from your PC (see deploy/oracle/README.md, step 5), then run"
    echo "  .venv/bin/python scripts/check_server.py"
fi
