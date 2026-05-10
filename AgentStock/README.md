# Alpha-Analyst Pro

A Quant-driven Financial Research Assistant for institutional-grade stock/ETF analysis.

> Educational research only. This project generates heuristic signals and scenario ranges from public data. It is not financial advice, and outputs may be stale, incomplete, or wrong.

## What this project does

- Builds a daily-learning stock analysis agent
- Uses public Yahoo Finance data and `yfinance` to collect price, earnings, cash flow, and analyst signals
- Stores predictions and actual outcomes in a local SQLite database
- Computes 5-year CAGR, revenue trends, debt metrics, analyst signal strength, and confidence score
- Displays current price plus projected 3/6/12 month price ranges alongside ratings
- Shows bull/bear/watch thesis notes, factor-level signal attribution, and $1,000 6-month / 1-year scenario values
- Tracks 7-day outcomes as an accountability log so you can inspect past calls before trusting new ones
- Pulls SEC EDGAR company facts as a fallback for revenue/cash-flow growth when Yahoo financial tables are sparse
- Pulls FRED macro context such as Fed funds, Treasury yields, CPI, and unemployment
- Scores multiple recent headlines from roughly the last 3 months, using yfinance first and RSS fallbacks when Yahoo data is sparse
- Produces Tailwind-style HTML dashboards and daily insight reports

## Requirements

- Python 3.10+
- Internet access for public data collection

## Install

```bash
python3 -m pip install -r requirements.txt
```

## Usage

Analyze one or more tickers:

```bash
python3 alpha_agent.py --tickers AAPL,MSFT,SPY
```

Run daily update mode:

```bash
python3 alpha_agent.py --tickers AAPL,MSFT --daily
```
Start the browser UI:

```bash
python3 agent_server.py
```

Then open `http://localhost:8080` in your browser. Enter comma-separated stock/ETF symbols and press "Run Agent".
The agent saves HTML reports as `agent_report_<TICKER>.html` and stores history in `agent_history.db`.

## Notes

- The agent uses public Yahoo Finance endpoints for data collection.
- SEC EDGAR and FRED integrations use public no-key endpoints.
- FMP, Polygon, Alpaca, and other paid data providers are good next extensions, but this app does not require their keys yet.
- It updates past prediction outcomes when rerun. Those outcomes are currently an accountability log, not a calibrated ML training loop.
- Keep running it daily via cron, launchd, or another scheduler to build a larger outcome history.
