# Binance Futures Trading Bot

A trend-following bot for **Binance USDⓈ-M perpetual futures** on **BTCUSDT** and **ETHUSDT**.
It trades 4-hour breakouts in the direction of the long-term trend, risks a fixed 2% of capital
per trade, and keeps a protective stop on the exchange at all times. A local, read-only web
dashboard shows everything it does.

> [!WARNING]
> Leveraged futures trading can lose money quickly. This project is not investment advice.
> The bot currently runs on the **Binance testnet with paper money**. The results below come
> from a historical simulation and do not guarantee future results.

📘 **Full user manual (16 pages, PDF):** [English](docs/Trading_Bot_Manual_EN.pdf) · [Français](docs/Manuel_Trading_Bot_FR.pdf)

![Dashboard](docs/images/dashboard.jpg)

---

## Contents

- [How it trades](#how-it-trades)
- [Safeguards](#safeguards)
- [Historical results](#historical-results)
- [Architecture](#architecture)
- [Requirements](#requirements)
- [Installation](#installation)
- [Configuration](#configuration)
- [Running the bot](#running-the-bot)
- [Running on a cloud server](#running-on-a-cloud-server)
- [The dashboard](#the-dashboard)
- [Going live](#going-live)
- [Troubleshooting](#troubleshooting)
- [Project structure](#project-structure)

---

## How it trades

The rules are evaluated separately for each symbol, once per **closed 4h candle**. They are fixed:
the bot never improvises.

| # | Rule | Detail |
|---|------|--------|
| 1 | **Trend filter** | Close above the EMA 200 → longs only. Close below → shorts only. |
| 2 | **Entry** | Close above the highest high (long) or below the lowest low (short) of the previous 20 candles (Donchian breakout). Market order right after the close. |
| 3 | **Initial stop** | 2.5 × ATR(14) from the entry price, placed on Binance as a `STOP_MARKET` order. |
| 4 | **Trailing stop** | At every new candle the stop moves to 3 × ATR from the close, only if that is tighter. It never moves back. |
| 5 | **Exit** | Only when the stop is hit. There is no fixed take-profit, so big trends can run. |
| 6 | **Position size** | `quantity = capital × 2% ÷ (distance from entry to stop)`, with the notional capped at 3 × capital. `capital` is the smallest of the configured capital, the bot's equity and the account balance; the risk drops to 1% while the drawdown guard is in its reduced tier. |

The bot loses a little, often (false breakouts) and wins a lot, rarely (real trends). About one
trade in three is a winner, and the average win is about three times the average loss.

![Example trade](docs/images/example-trade.png)

*A real trade from the simulation: a BTC long from Feb 26 to Mar 5, 2024. Entry 52,883, initial
stop 51,456, stop raised 48 times, exit 64,583: **+81.59 USDT for 10 USDT risked** (simulated at 1% risk; at 2%
both amounts double).*

The strategy code is in [`src/trade_execution/trend_breakout.py`](src/trade_execution/trend_breakout.py).
The older LSTM signal model is still in the repository for comparison but is not used: on a
one-year walk-forward replay it was right about half the time and lost money after fees.

---

## Safeguards

| Safeguard | Behaviour |
|-----------|-----------|
| Fixed risk | 2% of capital at the initial stop. At most 2 positions (one per symbol), so at most 4% at risk. Sized on the smaller of the configured capital and the real equity, so the stake shrinks after losses. |
| 3× exchange leverage | The bot sets each symbol's leverage to 3× on Binance at startup, matching the strategy's notional cap: an oversized order would be rejected by Binance itself. |
| Stop on the exchange | Every position has a stop resting on Binance, so it stays protected if the bot, the PC or the network goes down. |
| Never unprotected | If the stop cannot be placed after an entry, the position is closed immediately. When trailing, the new stop is placed before the old one is cancelled. |
| Drawdown guard | Measured from the equity peak, open losses included, and stored in PostgreSQL (a restart changes nothing). At **−20%** risk per trade drops to 1%, and returns to 2% once back under −20%. At **−35%** no new positions are opened until an explicit `python -m src.risk.resume --db <db> --reason "..."`; open positions keep their stop. Deposits and withdrawals are excluded. |
| Crash protection | A drop of 5% or more within about 5 minutes blocks new entries on that symbol for 30 minutes. Positions are **not** closed: their stop on Binance handles the exit. |
| Failed-stop net | If the price is more than 0.5% beyond the stop while the position is still open on Binance, the bot closes it at market and alerts. |
| No stale signals | A signal on a candle that closed more than 15 minutes ago is ignored. |
| Restart recovery | On startup the bot finds open positions and their stops on Binance; if it cannot rebuild the protection, it closes the position. |
| Telegram alerts | Trade opened and closed (with PnL), signal not executed (with the reason), stop moved, guard tier changes, problems, and a daily summary at 08:00. |

---

## Historical results

A simulation over the real 4h history of BTCUSDT and ETHUSDT, from **Feb 3, 2022 to Dec 19, 2026**,
using the same calculation code as the live bot. Assumptions:
- fixed capital of 1,000 USDT, with no compounding, at 1% risk (10 USDT per trade) and at the
  current setting of 2% (20 USDT per trade);
- 0.05% fees per side and 0.02% slippage per fill;
- at most 2 positions open at a time.

These first figures leave out funding and assume stops fill almost at their price; see
[With real costs](#with-real-costs) below.

| Metric | 1% risk | **2% risk (current)** |
|--------|---------|------------------------|
| Net result | +1,251 USDT | **+2,503 USDT** |
| Yearly growth | 18% | **29%** |
| Trades | 427 | 427 |
| Win rate | 34.7% | 34.7% |
| Average win / loss | +22.26 / −7.32 USDT | +44.52 / −14.64 USDT |
| Profit factor | 1.61 | 1.61 |
| Worst drop from a peak | −10.5% | −18.2% (about −350 USDT) |

| Year | 2022 | 2023 | 2024 | 2025 | 2026 (to Dec 19) |
|------|------|------|------|------|------------------|
| Trades | 80 | 75 | 93 | 87 | 92 |
| Result at 1% (USDT) | +63.81 | +582.45 | +219.03 | +190.42 | +195.63 |
| Result at 2% (USDT) | +127.62 | +1,164.90 | +438.06 | +380.84 | +391.26 |

![Backtest equity curve](docs/images/backtest-equity.png)

*Cumulative result at 1% risk. At 2% the curve has the same shape and is twice as tall.*

Gains come in steps from a few large trends, with long flat or losing stretches in between.
Adding more symbols (LTC, LINK, AVAX and others) was tested: it increased risk faster than
return, so the bot stays on BTC and ETH.

### With real costs

[`scripts/backtest_realistic.py`](scripts/backtest_realistic.py) reruns the bot's strategy code
with real funding (paid or received every 8 hours), 0.1% slippage on every stop, gap fills at the
open, and history back to 2019. It downloads the data itself (public endpoints, no key needed).

| Period, 2% risk | Trades | Profit factor | Result (USDT) | Worst drop |
|-----------------|--------|---------------|---------------|------------|
| 2022–2026, simple costs | 427 | 1.61 | +2,508 | 18% |
| 2022–2026, real costs | 427 | **1.52** | **+2,195** | 21% |
| 2022–2026, pessimistic (0.2% at the stop, 0.05% at entry) | 430 | 1.40 | +1,797 | 23% |
| 2019–2022, out of sample (never used for tuning) | 181 | 1.88 | +1,426 | 16% |
| 2019–2026, real costs | 608 | 1.62 | +3,622 | 16% |

- Funding costs about 0.65 USDT per trade. Every calendar year from 2019 to 2026 is positive;
  2020 and 2023 make about 60% of the profit.
- Donchian 15–25 × initial stop 2–3 ATR keeps the profit factor between 1.48 and 1.65.
- The edge is about 0.3 R per trade (t-stat 2.97 over 608 trades): real, but invisible over a
  few dozen trades.

A block bootstrap of the 608 trades (20,000 five-year paths) chose the drawdown guard:

| Guard rule | Median result | 1 case in 10 | Chance of halt | Worst drop (1 in 20) |
|------------|---------------|--------------|----------------|----------------------|
| No tier, halt at −35% | +2,434 | +51 | 11.6% | 35% |
| −15% → 0.5%, halt at −30% | +2,091 | +578 | 0.3% | 24% |
| **−20% → 1%, halt at −35% (current)** | **+2,398** | **+939** | 3.2% | 33% |

---

## Architecture

![Architecture](docs/images/architecture.png)

| Part | Role |
|------|------|
| **Producer** ([`src/data_ingestion/kafka_consumer.py`](src/data_ingestion/kafka_consumer.py)) | Streams 1-minute candles from Binance into Kafka. |
| **Kafka** (KRaft, port 9092) | Message queue between the producer and the bot. |
| **Bot** ([`src/processing_core/main_bot.py`](src/processing_core/main_bot.py)) | Fetches 4h candles, applies the rules, places orders and stops, records trades. |
| **PostgreSQL** | Trade, price and signal history. Tables are created automatically on first start. |
| **Dashboard** ([`src/dashboard/`](src/dashboard/)) | Read-only Flask page on `127.0.0.1:8050`. |

---

## Requirements

- Windows 10 or 11 (the launch script is PowerShell)
- Python 3.11
- TA-Lib (the Windows wheel `TA_Lib-0.4.28-cp311-cp311-win_amd64.whl` is included)
- PostgreSQL
- Java (Eclipse Adoptium JDK) and Apache Kafka 4.x, by default in `%USERPROFILE%\kafka`
- Binance Futures API keys. For the testnet, create them on [testnet.binancefuture.com](https://testnet.binancefuture.com).

---

## Installation

```powershell
git clone https://github.com/kheus/Binance-Futures-Trading-Bot.git
cd Binance-Futures-Trading-Bot

python -m venv .venv
.venv\Scripts\pip install TA_Lib-0.4.28-cp311-cp311-win_amd64.whl
.venv\Scripts\pip install -r requirements.txt

psql -U postgres -c "CREATE DATABASE trading_bot_testnet;"
copy config\config.yaml.template config\config.yaml
```

Then fill in `config/config.yaml` (see below).

---

## Configuration

All settings are in `config/config.yaml`. This file holds your API keys, and `.env`
(copy it from `.env.template`) holds the database password in `DB_PASSWORD`. Both are git-ignored
and must never be shared.

**`binance` section**

| Key | Example | Meaning |
|-----|---------|---------|
| `api_key`, `api_secret` | — | Binance API keys |
| `base_url` | `https://testnet.binancefuture.com` | **Selects the network.** Use `https://fapi.binance.com` for live trading. |
| `symbols` | `[BTCUSDT, ETHUSDT]` | Symbols traded |
| `timeframe` | `1m` | Candles of the price stream (monitoring and crash protection). The strategy uses 4h. |
| `capital` | `1000.0` | Reference capital for position sizing (USDT) |
| `leverage` | `3` | Leverage the bot sets on Binance at startup. Keep it equal to `max_leverage`. |
| `risk_per_trade` | `0.02` | Share of capital risked per trade |
| `max_concurrent_trades` | `2` | Maximum open positions |
| `drawdown_reduce_pct` | `0.20` | Drop from the equity peak that switches to the reduced risk |
| `reduced_risk_per_trade` | `0.01` | Risk per trade in the reduced tier |
| `max_drawdown_pct` | `0.35` | Drop from the equity peak that halts new entries until a manual resume |

Changing `capital` re-anchors the drawdown guard at the new value.

**`telegram` section** (optional)

| Key | Meaning |
|-----|---------|
| `token` | Bot token from @BotFather |
| `chat_id` | Chat that receives the alerts |
| `daily_summary_hour` | Hour of the daily summary, local time (default 8) |

**`strategy` section**

| Key | Value | Meaning |
|-----|-------|---------|
| `name` | `trend_breakout` | Active strategy (`lstm` = legacy, not recommended) |
| `timeframe` | `4h` | Candles the strategy decides on |
| `ema_len` | `200` | Trend filter length |
| `donchian` | `20` | Breakout channel length |
| `atr_len` | `14` | ATR length |
| `stop_atr` | `2.5` | Initial stop distance, in ATR |
| `trail_atr` | `3.0` | Trailing stop distance, in ATR |
| `max_leverage` | `3.0` | Notional cap, as a multiple of capital |

The historical results above match these exact values. Simulate any change before using it.

---

## Running the bot

One command starts everything: Kafka, the producer, the bot and the dashboard, each in its own
window. It then opens the dashboard in your browser. Anything already running is left alone.

```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\start_bot.ps1
```

| Option | Effect |
|--------|--------|
| `-DbName trading_bot` | Use another database (default: `trading_bot_testnet`) |
| `-NoBrowser` | Do not open the dashboard |
| `-KafkaHome D:\kafka` | Kafka installation folder (or set `KAFKA_HOME`) |

**To stop**, press Ctrl+C in each window, starting with **Bot - main**. Open positions keep their
stop on Binance while the bot is stopped.

**To restart only the bot**, close **Bot - main** and run the script again. The bot recovers its
open positions on startup. The drawdown guard keeps its state across restarts.

**After a drawdown-guard halt**, analyze the trades, then resume with a recorded reason (the
running bot picks it up within 5 minutes):

```powershell
.venv\Scripts\python -m src.risk.resume --db trading_bot_testnet --status
.venv\Scripts\python -m src.risk.resume --db trading_bot_testnet --reason "reviewed: losses within expectations"
```

The bot's log is in `logs/main_bot.log`.

---

## Running on a cloud server

To keep the bot running when your PC is off, it can run on a free Oracle Cloud server
(Always Free, Ubuntu on ARM). [deploy/oracle/README.md](deploy/oracle/README.md) walks through it:
one install script sets up Kafka, PostgreSQL, TA-Lib and the Python environment, and each part
runs as a Linux service that restarts on its own. A health check sends a Telegram alert if a part
stops. Before anything trades, `scripts/check_server.py` checks, read-only, that Binance accepts
the server's location and that keys, database, Kafka and Telegram work.

## The dashboard

Open **http://127.0.0.1:8050**. It is read-only (it never places or cancels orders) and only
listens on the local machine. It shows:
- account balance, unrealized and realized PnL, open risk at the stops, and the drawdown guard: drop
  from the peak, current tier (normal, reduced or halted) and distance to the next threshold;
- system health: bot heartbeat, Kafka, candle freshness, last 4h evaluation, and time to the next candle;
- per symbol: the 4h chart with the EMA 200, the Donchian channel and entry/stop lines, plus the
  next breakout trigger and the distance to it;
- open positions with the stop actually resting on Binance, with missing or partial stops flagged;
- the equity curve, statistics and trade history, filterable by strategy;
- the bot's activity feed and recent warnings and errors.

To run it on its own:

```powershell
$env:BOT_DB_NAME = "trading_bot_testnet"; $env:PYTHONPATH = (Get-Location).Path
.venv\Scripts\python -m src.dashboard.app
```

---

## Going live

Only switch after at least 12 weeks and about 20 closed trades on the testnet without anomalies,
and only with money you can afford to lose. The testnet checks that the bot **works**; 20 trades
cannot show whether it is profitable, which is what the backtest above is for.

1. Create a live API key with **Futures trading permission only**. Never enable withdrawals, and
   restrict the key to your IP if possible.
2. In `config/config.yaml`, set the live keys and `base_url: "https://fapi.binance.com"`.
3. Set `capital` to the amount actually allocated to the bot, start small, and check `leverage: 3`.
   Binance rejects orders under 20 USDT (ETH) and 50 USDT (BTC): at 2% risk you need about
   75 USDT for ETH alone and 150 USDT for both, or every signal is refused.
4. Start with the live database: `.\scripts\start_bot.ps1 -DbName trading_bot`.
5. Check that the dashboard header shows **LIVE ACCOUNT**, and watch the first trades closely.

---

## Troubleshooting

| Symptom | What to do |
|---------|------------|
| Dashboard *Bot* chip red | The bot stopped. Check the **Bot - main** window and `logs/main_bot.log`, then rerun the start script. |
| *Kafka* chip red | Rerun the start script, which restarts Kafka. If it fails, read the **Kafka** window. |
| *Candles* chip orange or red | No prices are arriving. Check the Internet connection and the **Bot - producer** window. |
| *Strategy* chip red | No 4h evaluation for over 9 hours. Restart the bot. |
| *Drawdown guard* orange (reduced) | The drop from the peak is beyond 20%; risk is 1% until it is back under 20%. Nothing to do. |
| *Drawdown guard* red (halted) | The drop reached 35%. Analyze the trades, then `python -m src.risk.resume --db <db> --reason "..."`. A restart is not enough. |
| Telegram "Signal … not executed" | The message gives the reason: drawdown guard, post-crash pause, order below Binance's minimum, margin. |
| Position shows "no stop" or "partial stop" | Restart the bot, which re-places the stop or closes the position. Otherwise close it manually on Binance. |
| "Cannot read the Binance account" | Check `api_key`, `api_secret` and `base_url`. |
| `Kafka not found` / `Java not found` | Set `KAFKA_HOME` or `JAVA_HOME`, or pass `-KafkaHome`. |

---

## Project structure

```
Binance-Futures-Trading-Bot/
├── config/
│   └── config.yaml.template     # copy to config.yaml and fill in
├── deploy/oracle/               # cloud server: install script, systemd services, guide
├── docs/                        # user manual (EN / FR) and images
├── scripts/
│   ├── start_bot.ps1            # starts Kafka, producer, bot and dashboard
│   ├── check_server.py          # read-only pre-flight check (Binance, keys, DB, Kafka, Telegram)
│   ├── healthcheck.py           # server: Telegram alert when a service stops
│   └── backtest_realistic.py    # backtest with funding and slippage, guard simulation
├── src/
│   ├── dashboard/               # read-only web dashboard (Flask + static JS)
│   ├── data_ingestion/          # Binance websocket → Kafka producer
│   ├── database/                # schema.sql and PostgreSQL access
│   ├── monitoring/              # Telegram alerts, metrics
│   ├── processing_core/         # main_bot.py, indicators, legacy LSTM
│   ├── risk/                    # persistent drawdown guard and its resume command
│   └── trade_execution/         # trend_breakout.py, orders, stops, crash protection
├── logs/                        # main_bot.log
└── requirements.txt
```
