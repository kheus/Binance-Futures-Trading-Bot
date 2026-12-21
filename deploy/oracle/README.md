# Running the bot on Oracle Cloud (Always Free)

This guide moves the bot from your PC to a free Oracle Cloud server, so it keeps running when
your PC is off. Allow about an hour the first time. Start with the **testnet**.

What runs on the server, each as a Linux service that restarts on its own after a crash or a reboot:

| Service | Role |
|---|---|
| `kafka` | Message queue between the producer and the bot (512 MB) |
| `tradingbot-producer` | Streams Binance 1-minute candles into Kafka |
| `tradingbot-bot` | Strategy, orders, stops, drawdown guard, Telegram alerts |
| `tradingbot-dashboard` | Read-only dashboard on `127.0.0.1:8050`, never exposed to the internet |
| `tradingbot-healthcheck.timer` | Every 5 min: Telegram alert if a service is down or the bot is silent |

PostgreSQL holds the trades and the guard state, as on the PC. The server needs about 2 GB of RAM;
TensorFlow is not installed (only the old LSTM strategy used it).

---

## 1. Before you start: two things to know

- **Binance location rules.** Binance refuses some countries (HTTP 451), the United States among
  them. Choose an Oracle region in a country where you are allowed to use Binance Futures. Step 6
  tests this before anything trades. If it fails, pick another region; do not try to get around it.
- **Oracle's free limits.** The Always Free allowance is 2 OCPUs and 12 GB of RAM on Ampere (ARM)
  in total, since Oracle halved it in 2026. Stay within it, or the instance can be disabled. An idle
  free instance (CPU under 20% for 7 days) can be reclaimed; this bot uses little CPU, so either
  upgrade the account to **Pay As You Go** (still free within the limits, and protects the instance)
  or accept that risk. Check the current limits on Oracle's
  [Always Free Resources](https://docs.oracle.com/iaas/Content/FreeTier/resourceref.htm) page.

## 2. Create the account and the server

1. Sign up at [cloud.oracle.com](https://cloud.oracle.com) (a card is required for the identity
   check). Your **home region** is fixed at signup and is where free Ampere servers are created,
   so choose it with the Binance rule above in mind.
2. In the console: **Compute → Instances → Create instance**.
   - **Image:** Canonical Ubuntu 24.04.
   - **Shape:** Ampere → `VM.Standard.A1.Flex`, **1 OCPU, 6 GB RAM** (enough; leaves room).
   - **Networking:** keep the default VCN with a public IPv4 address.
   - **SSH keys:** "Generate a key pair for me" and **download the private key** (you cannot get
     it again). Save it as `C:\Users\<you>\.ssh\oracle_bot.key`.
3. Create it and note its **public IP**. "Out of capacity" is common for free ARM servers:
   try another availability domain or try again later.

No port needs to be opened: you reach the server and the dashboard through SSH only.

## 3. Connect from your PC

In PowerShell (the first command makes the key private, which SSH requires):

```powershell
icacls $env:USERPROFILE\.ssh\oracle_bot.key /inheritance:r /grant:r "$($env:USERNAME):R"
ssh -i $env:USERPROFILE\.ssh\oracle_bot.key ubuntu@<PUBLIC_IP>
```

## 4. Install (on the server)

```bash
git clone https://github.com/kheus/Binance-Futures-Trading-Bot.git
cd Binance-Futures-Trading-Bot
bash deploy/oracle/install.sh
```

It takes 10–20 minutes. It installs system packages, a 2 GB swap file, the TA-Lib C library,
Java and Kafka, PostgreSQL (its own `tradingbot` role with a random password, and the
`trading_bot_testnet` and `trading_bot` databases), the Python environment and the services.
The database password is kept in `/etc/tradingbot/bot.env`, readable only by you and root.
Running it again is safe.

## 5. Copy your configuration (from your PC)

`config/config.yaml` holds your API keys and Telegram token, so it is not in git. Copy it with
`scp` from your PC, in PowerShell, from the project folder:

```powershell
scp -i $env:USERPROFILE\.ssh\oracle_bot.key config\config.yaml ubuntu@<PUBLIC_IP>:Binance-Futures-Trading-Bot/config/
```

Then on the server, make it private:

```bash
chmod 600 ~/Binance-Futures-Trading-Bot/config/config.yaml
```

The database settings come from `/etc/tradingbot/bot.env` on the server, not from
`config/db_config.yaml`.

## 6. Check, then start

Open a **new** SSH session first (or run `source ~/.bashrc`): the installer added the database
settings to your shell, and the commands below need them.

```bash
cd ~/Binance-Futures-Trading-Bot
.venv/bin/python scripts/check_server.py --telegram-test
```

It is read-only (it places no order). It checks that Binance accepts this server's location, that
the API keys work, the clock, PostgreSQL, Kafka, TA-Lib and Telegram, and sends you a test message.
Fix every `FAIL` before going further. Then:

```bash
sudo systemctl start tradingbot-producer tradingbot-bot tradingbot-dashboard tradingbot-healthcheck.timer
```

**Stop the bot on your PC first.** Two bots on the same account would each manage the positions.

## 7. Daily use

| Task | Command (on the server) |
|---|---|
| State of everything | `systemctl status kafka tradingbot-producer tradingbot-bot tradingbot-dashboard` |
| Follow the bot live | `tail -f ~/Binance-Futures-Trading-Bot/logs/main_bot.log` (Ctrl+C to quit) |
| Errors at startup | `journalctl -u tradingbot-bot -n 100` |
| Restart the bot | `sudo systemctl restart tradingbot-bot` |
| Stop everything | `sudo systemctl stop tradingbot-bot tradingbot-dashboard tradingbot-producer` |
| Drawdown guard state | `.venv/bin/python -m src.risk.resume --db trading_bot_testnet --status` |
| Resume after a guard halt | `.venv/bin/python -m src.risk.resume --db trading_bot_testnet --reason "..."` |

Stopping the bot never closes positions: their stops stay on Binance.

**Dashboard.** Open a tunnel from your PC, leave that window open, then browse to
<http://127.0.0.1:8050>:

```powershell
ssh -i $env:USERPROFILE\.ssh\oracle_bot.key -N -L 8050:127.0.0.1:8050 ubuntu@<PUBLIC_IP>
```

**Updating the code** after a change is merged on GitHub:

```bash
cd ~/Binance-Futures-Trading-Bot && git pull && .venv/bin/pip install -r requirements-server.txt -q
sudo systemctl restart tradingbot-bot tradingbot-dashboard tradingbot-producer
```

## 8. Moving to real money (later)

Only after the testnet period (section 12 of the manual), and you start it yourself:

1. On Binance, edit the live API key's **IP restriction**: add the server's public IP. Without it
   every call fails with error `-2015`. Keep withdrawals disabled.
2. On the server, edit `config/config.yaml`: live keys, `base_url: https://fapi.binance.com`,
   your real `capital`, `leverage: 3`.
3. Edit `/etc/tradingbot/bot.env` (`sudo nano /etc/tradingbot/bot.env`): `BOT_DB_NAME=trading_bot`.
4. `.venv/bin/python scripts/check_server.py`, then `sudo systemctl restart tradingbot-bot tradingbot-dashboard`.

## What this does not cover

- **The whole server going down.** The health check runs on the server itself, so it cannot warn
  you if the server is off. A free external monitor (for example a "heartbeat" check) would be needed.
- **Backups.** `sudo -u postgres pg_dump trading_bot > ~/backup.sql` from time to time, copied to your PC with `scp`.
- **Security updates.** `sudo apt update && sudo apt upgrade` once a month, then restart the services.
