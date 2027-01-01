# Binance AI Monitor 2.0 — Hybrid Strategy MVP

A local web dashboard for Binance USDⓈ-M USDT perpetual contracts. It uses public market data only; no API key or order permissions are requested.

## Version 2 strategy

- **4H trend filter:** EMA20/EMA50 alignment and close relative to EMA50.
- **1H confirmation:** same trend filter; live entries require 4H and 1H to agree.
- **15M trigger:** EMA20 reclaim/loss or 20-bar breakout/breakdown, with RSI, MACD histogram and relative-volume confirmation.
- **Entry:** latest completed 15M close after the trigger; no entry price is displayed when a trigger is absent.
- **Stop:** beyond the recent 11-bar swing plus an ATR buffer, with a minimum 1.2 ATR distance.
- **Targets:** TP1 at 1R and TP2 at 2R. The UI currently displays both target levels; it does not execute partial exits.
- **10x reference:** used only as a maximum notional cap in the backtest position-size calculation. It is not a recommendation to use 10x leverage.
- **Position sizing assumption:** risk budget 0.5% of account equity per trade, quantity capped so notional does not exceed 10x equity.

## Backtest

The `/api/backtest/{symbol}` endpoint downloads up to 1,500 15-minute candles (roughly 15.6 days) and applies the hybrid 4H/1H/15M rules. It reports net PnL, return, win rate, profit factor, max drawdown and recent trades.

Explicit assumptions:
- Initial equity defaults to 10,000 USDT and can be changed with `?initial_equity=...`.
- Risk budget: 0.5% of current equity per trade.
- Fee estimate: 0.05% per side; slippage estimate: 0.02% per side. These are illustrative assumptions, not live account fee quotes.
- Maximum holding period: 24 hours.
- If stop and target are both touched in one candle, stop is assumed to have executed first (conservative ordering).
- Only one position at a time per symbol in the backtest.
- Higher-timeframe candles are aggregated on UTC boundaries and only completed bars are used.

The sample is short and may produce few or zero trades. A backtest is not proof of future profitability. Before live use, extend history, include funding costs, validate fee tiers and slippage, perform out-of-sample testing and paper trade.

## Run locally

Python 3.10+

```bash
python -m venv .venv
# macOS / Linux
source .venv/bin/activate
# Windows PowerShell
.venv\\Scripts\\Activate.ps1
pip install -r requirements.txt
uvicorn app:app --host 127.0.0.1 --port 8000
```

Open http://127.0.0.1:8000

## Data and operational notes

- Binance public USDⓈ-M Futures REST and WebSocket endpoints; no API key required.
- Scans all active USDT perpetual contracts every five minutes, requesting 15M, 1H and 4H candles per symbol. Depending on market size and Binance request limits, a full scan may take time or be rate-limited.
- Real-time prices use the all-market 24h ticker stream; strategy calculations use completed candles and refresh on each scan.
- This is a local MVP, not a production trading service. It has no authentication, persistent database, order execution, funding-rate model or account integration.
