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
| 6 | **Position size** | `quantity = capital × 2% ÷ (distance from entry to stop)`, with the notional capped at 3 × capital. |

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
| Fixed risk | 2% of capital at the initial stop. At most 2 positions (one per symbol), so at most 4% at risk. |
| Stop on the exchange | Every position has a stop resting on Binance, so it stays protected if the bot, the PC or the network goes down. |
| Never unprotected | If the stop cannot be placed after an entry, the position is closed immediately. When trailing, the new stop is placed before the old one is cancelled. |
| Drawdown guard | After realized losses of 35% of capital since the bot started, no new positions are opened (restart required). |
| Crash protection | A drop of 5% or more within about 5 minutes closes the position on that symbol and blocks entries for 30 minutes. |
| No stale signals | A signal on a candle that closed more than 15 minutes ago is ignored. |
| Restart recovery | On startup the bot finds open positions and their stops on Binance; if it cannot rebuild the protection, it closes the position. |
| Alerts | Serious events are sent to Telegram when alerting is configured. |

---

## Historical results

A simulation over the real 4h history of BTCUSDT and ETHUSDT, from **Feb 3, 2022 to Dec 19, 2026**,
using the same calculation code as the live bot. Assumptions:
- fixed capital of 1,000 USDT, with no compounding, at 1% risk (10 USDT per trade) and at the
  current setting of 2% (20 USDT per trade);
- 0.05% fees per side and 0.02% slippage per fill;
- at most 2 positions open at a time.

Funding fees and fills worse than the stop during price gaps are **not** included.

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

All settings are in `config/config.yaml`. This file holds your API keys and database password:
it is git-ignored and must never be shared.

**`binance` section**

| Key | Example | Meaning |
|-----|---------|---------|
| `api_key`, `api_secret` | — | Binance API keys |
| `base_url` | `https://testnet.binancefuture.com` | **Selects the network.** Use `https://fapi.binance.com` for live trading. |
| `symbols` | `[BTCUSDT, ETHUSDT]` | Symbols traded |
| `timeframe` | `1m` | Candles of the price stream (monitoring and crash protection). The strategy uses 4h. |
| `capital` | `1000.0` | Reference capital for position sizing (USDT) |
| `leverage` | `10` | Leverage set on Binance. Actual exposure is still capped at 3 × capital. |
| `risk_per_trade` | `0.02` | Share of capital risked per trade |
| `max_concurrent_trades` | `2` | Maximum open positions |
| `max_drawdown_pct` | `0.35` | Drawdown guard threshold (about the worst historical drop at 2% risk) |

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
open positions on startup. A restart resets the drawdown guard counter.

The bot's log is in `logs/main_bot.log`.

---

## The dashboard

Open **http://127.0.0.1:8050**. It is read-only (it never places or cancels orders) and only
listens on the local machine. It shows:
- account balance, unrealized and realized PnL, open risk at the stops, and drawdown guard usage;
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

Only switch after several weeks on the testnet without anomalies, and only with money you can
afford to lose.

1. Create a live API key with **Futures trading permission only**. Never enable withdrawals, and
   restrict the key to your IP if possible.
2. In `config/config.yaml`, set the live keys and `base_url: "https://fapi.binance.com"`.
3. Set `capital` to the amount actually allocated to the bot, and start small.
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
| Position shows "no stop" or "partial stop" | Restart the bot, which re-places the stop or closes the position. Otherwise close it manually on Binance. |
| "Cannot read the Binance account" | Check `api_key`, `api_secret` and `base_url`. |
| `Kafka not found` / `Java not found` | Set `KAFKA_HOME` or `JAVA_HOME`, or pass `-KafkaHome`. |

---

## Project structure

```
Binance-Futures-Trading-Bot/
├── config/
│   └── config.yaml.template     # copy to config.yaml and fill in
├── docs/                        # user manual (EN / FR) and images
├── scripts/
│   └── start_bot.ps1            # starts Kafka, producer, bot and dashboard
├── src/
│   ├── dashboard/               # read-only web dashboard (Flask + static JS)
│   ├── data_ingestion/          # Binance websocket → Kafka producer
│   ├── database/                # schema.sql and PostgreSQL access
│   ├── monitoring/              # Telegram alerts, metrics
│   ├── processing_core/         # main_bot.py, indicators, legacy LSTM
│   └── trade_execution/         # trend_breakout.py, orders, stops, crash protection
├── logs/                        # main_bot.log
└── requirements.txt
```
