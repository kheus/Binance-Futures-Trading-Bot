# Light mode on a small server

The trend strategy alone, without Kafka or PostgreSQL. The bot uses about 160 MB of RAM,
so an always-free 1 GB server is enough (tested on Oracle `VM.Standard.E2.1.Micro`, Ubuntu 24.04).
Trades, stops and the drawdown guard are kept in `data/<BOT_DB_NAME>.sqlite3`.

**Never run two bots on the same Binance account.** Stop the bot on the PC before starting this one.

```bash
# in the project folder on the server
bash deploy/light/install.sh trading_bot_testnet     # or trading_bot for real money
chmod 600 config/config.yaml                         # after copying it from the PC
sudo systemctl enable --now tradingbot-light tradingbot-healthcheck.timer tradingbot-dashboard
```

| Need | Command |
|------|---------|
| State | `systemctl status tradingbot-light` |
| Log | `tail -f logs/main_bot.log` |
| Stop | `sudo systemctl disable --now tradingbot-light tradingbot-healthcheck.timer` |
| Drawdown guard | `set -a; . /etc/tradingbot/bot.env; .venv/bin/python -m src.risk.resume --db trading_bot_testnet --status` |

## Dashboard

Read-only, and it listens on 127.0.0.1 only: it is never open to the internet, it is reached through
an SSH tunnel. From the PC, `scripts/open_server_dashboard.ps1` opens the tunnel and the browser on
http://127.0.0.1:8051 (the server's address is read from `~/.oci/trading-bot.ip`, the key from
`~/.ssh/oracle_bot.key`). Closing its window closes the tunnel; the bot is not affected. By hand:

```bash
ssh -N -L 8051:127.0.0.1:8050 -i ~/.ssh/oracle_bot.key ubuntu@<server address>
```

### From a phone or any computer (Tailscale)

A private network, free for personal use: only devices signed in to the owner's Tailscale account
reach the page, and it stays closed to the internet. Use `serve`, never `funnel` (public).

```bash
sudo tailscale up --accept-dns=false --hostname=trading-bot   # open the link it prints to approve
sudo tailscale serve --bg --http=80 8050                      # http://trading-bot.<tailnet>.ts.net
```

In the Tailscale admin console, choose "Disable key expiry" for the server, otherwise it must be
approved again after 180 days.

## Safety

The bot refuses to start when `BOT_DB_NAME` and `base_url` disagree (testnet name with the live
network, or the reverse). Telegram gets an alert if the service stops or stays silent for 10 minutes.

Oracle may reclaim an always-free server it considers idle for 7 days (CPU and network under 20%),
which this bot is. Positions keep their stop on Binance, but check that the server still exists if
the daily Telegram summary stops coming.
