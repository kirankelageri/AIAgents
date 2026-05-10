import argparse
import datetime
import math
import sys
from typing import Dict, List, Optional

import pandas as pd
import requests

BASE_URL = "https://www.alphavantage.co/query"


def fetch_alpha_vantage(params: Dict[str, str]) -> Dict:
    response = requests.get(BASE_URL, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()
    if "Error Message" in data:
        raise RuntimeError(data["Error Message"])
    if "Note" in data:
        raise RuntimeError(data["Note"])
    return data


def fetch_weekly_ohlc(ticker: str, api_key: str) -> pd.DataFrame:
    payload = {
        "function": "TIME_SERIES_WEEKLY_ADJUSTED",
        "symbol": ticker,
        "apikey": api_key,
    }
    data = fetch_alpha_vantage(payload)
    raw = data.get("Weekly Adjusted Time Series")
    if raw is None:
        raise RuntimeError("Weekly OHLC data not found for ticker: %s" % ticker)

    df = pd.DataFrame.from_dict(raw, orient="index")
    df.index = pd.to_datetime(df.index)
    df = df.sort_index()
    df = df.rename(
        columns={
            "1. open": "open",
            "2. high": "high",
            "3. low": "low",
            "4. close": "close",
            "5. adjusted close": "adjusted_close",
            "6. volume": "volume",
            "7. dividend amount": "dividend",
        }
    )
    df = df.astype(float)
    five_years_ago = pd.Timestamp.now() - pd.DateOffset(years=5)
    df = df[df.index >= five_years_ago]
    return df


def fetch_quarterly_earnings(ticker: str, api_key: str) -> pd.DataFrame:
    payload = {
        "function": "EARNINGS",
        "symbol": ticker,
        "apikey": api_key,
    }
    data = fetch_alpha_vantage(payload)
    raw = data.get("quarterlyEarnings")
    if raw is None:
        print(f"Warning: quarterly earnings data not available for {ticker}. Continuing with partial results.")
        return pd.DataFrame(columns=["fiscalDateEnding", "reportedRevenue", "reportedEPS"])

    df = pd.DataFrame(raw)
    if "fiscalDateEnding" in df.columns:
        df["fiscalDateEnding"] = pd.to_datetime(df["fiscalDateEnding"], errors="coerce")
    df = df.sort_values("fiscalDateEnding")
    df["reportedRevenue"] = pd.to_numeric(df["reportedRevenue"], errors="coerce")
    df["reportedEPS"] = pd.to_numeric(df["reportedEPS"], errors="coerce")
    return df


def fetch_company_overview(ticker: str, api_key: str) -> Dict:
    payload = {
        "function": "OVERVIEW",
        "symbol": ticker,
        "apikey": api_key,
    }
    return fetch_alpha_vantage(payload)


def fetch_cash_flow(ticker: str, api_key: str) -> pd.DataFrame:
    payload = {
        "function": "CASH_FLOW",
        "symbol": ticker,
        "apikey": api_key,
    }
    data = fetch_alpha_vantage(payload)
    raw = data.get("cashflowStatement") or data.get("annualReports")
    if raw is None:
        print(f"Warning: cash flow data not available for {ticker}. Continuing with partial results.")
        return pd.DataFrame(columns=["fiscalDateEnding", "operatingCashflow", "capitalExpenditures", "freeCashFlow", "cashAndCashEquivalentsAtCarryingValue", "netIncome"])

    df = pd.DataFrame(raw)
    if "fiscalDateEnding" in df.columns:
        df["fiscalDateEnding"] = pd.to_datetime(df["fiscalDateEnding"], errors="coerce")
    df = df.sort_values("fiscalDateEnding")
    numeric_cols = [
        "operatingCashflow",
        "capitalExpenditures",
        "freeCashFlow",
        "cashAndCashEquivalentsAtCarryingValue",
        "netIncome",
    ]
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def compute_cagr(start_value: float, end_value: float, years: float) -> float:
    if start_value <= 0 or end_value <= 0 or years <= 0:
        return 0.0
    return ((end_value / start_value) ** (1 / years) - 1) * 100


def compute_confidence_score(overview: Dict, cashflow: pd.DataFrame) -> int:
    score = 50
    debt_to_equity = overview.get("DebtToEquity")
    if debt_to_equity is not None:
        try:
            dte = float(debt_to_equity)
            score += max(-20, min(20, 10 - dte))
        except ValueError:
            pass

    if not cashflow.empty:
        recent = cashflow.tail(3)
        if "operatingCashflow" in recent.columns and "netIncome" in recent.columns:
            ocf = recent["operatingCashflow"].mean()
            ni = recent["netIncome"].mean()
            if pd.notna(ocf) and pd.notna(ni) and ni != 0:
                trend = ocf / ni
                score += max(-15, min(15, (trend - 0.7) * 20))

        if "freeCashFlow" in recent.columns:
            fcf = recent["freeCashFlow"].dropna()
            if len(fcf) >= 2 and fcf.iloc[-1] > fcf.iloc[-2]:
                score += 10
            elif len(fcf) >= 2:
                score -= 10

    score = max(1, min(100, int(round(score))))
    return score


def build_growth_journey_mermaid(earnings: pd.DataFrame) -> str:
    quarterly = earnings.tail(8)
    lines = ["graph LR", "  %% Growth Journey: YoY Revenue"]
    if quarterly.empty:
        return "graph LR\n  No data available"

    labels = quarterly["fiscalDateEnding"].dt.strftime("%Y-%m").tolist()
    revenue = quarterly["reportedRevenue"].fillna(0).tolist()
    points = [f"{labels[i]}({int(revenue[i])})" for i in range(len(labels))]
    for idx in range(len(points) - 1):
        lines.append(f"  {points[idx]} --> {points[idx + 1]}")
    return "\n".join(lines)


def build_recommendation(cagr: float, confidence: int, latest_close: float) -> Dict[str, str]:
    if confidence >= 80 and cagr >= 12:
        action = "Buy"
    elif confidence >= 60 and cagr >= 7:
        action = "Hold"
    else:
        action = "Sell"

    range_span = latest_close * 0.10
    entry = latest_close - range_span
    exit_price = latest_close + range_span
    target = f"{max(latest_close * 1.08, latest_close + 1):.2f}"
    return {
        "action": action,
        "entry": f"{entry:.2f}",
        "exit": f"{exit_price:.2f}",
        "target": target,
    }


def build_table_rows(metrics: Dict[str, str]) -> str:
    rows = []
    for label, value in metrics.items():
        color_class = "text-green-300" if isinstance(value, str) and value.startswith("+") else "text-red-300" if isinstance(value, str) and value.startswith("-") else "text-slate-200"
        rows.append(
            f"<tr class=\"border-b border-slate-700\">"
            f"<td class=\"px-4 py-3 text-sm text-slate-300\">{label}</td>"
            f"<td class=\"px-4 py-3 text-sm font-semibold {color_class}\">{value}</td>"
            f"</tr>"
        )
    return "\n".join(rows)


def render_html(
    ticker: str,
    cagr: float,
    confidence: int,
    recommendation: Dict[str, str],
    earnings: pd.DataFrame,
    overview: Dict,
    mermaid_chart: str,
) -> str:
    metric_map = {
        "5Y CAGR": f"{cagr:.2f}%",
        "Confidence Score": f"{confidence}/100",
        "Debt to Equity": overview.get("DebtToEquity", "N/A"),
        "Sector": overview.get("Sector", "N/A"),
        "Industry": overview.get("Industry", "N/A"),
        "Latest EPS": earnings["reportedEPS"].dropna().iloc[-1] if not earnings["reportedEPS"].dropna().empty else "N/A",
    }
    rows = build_table_rows({k: str(v) for k, v in metric_map.items()})
    return f"""<!DOCTYPE html>
<html lang=\"en\">
<head>
  <meta charset=\"UTF-8\">
  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0\">
  <title>{ticker} Alpha-Analyst Pro</title>
  <script src=\"https://cdn.tailwindcss.com\"></script>
</head>
<body class=\"bg-slate-950 text-slate-100 min-h-screen p-6\">
  <div class=\"max-w-6xl mx-auto\">
    <div class=\"p-6 bg-slate-900 text-white rounded-xl shadow-xl border border-slate-700\">
      <h1 class=\"text-2xl font-bold text-blue-400 border-b border-slate-700 pb-2 mb-4\">{ticker} Analysis</h1>
      <div class=\"grid grid-cols-1 md:grid-cols-3 gap-4 mb-6\">
        <div class=\"p-3 bg-slate-800 rounded\"> <p class=\"text-xs text-slate-400 uppercase\">5Y CAGR</p> <p class=\"text-xl font-mono\">{cagr:.2f}%</p> </div>
        <div class=\"p-3 bg-slate-800 rounded\"> <p class=\"text-xs text-slate-400 uppercase\">Recommendation</p> <p class=\"text-xl font-bold text-green-400\">{recommendation['action']}</p> </div>
        <div class=\"p-3 bg-slate-800 rounded\"> <p class=\"text-xs text-slate-400 uppercase\">1Y Target</p> <p class=\"text-xl font-mono\">{recommendation['target']}</p> </div>
      </div>
      <div class=\"grid grid-cols-1 lg:grid-cols-2 gap-4\">
        <div class=\"p-4 bg-slate-800 rounded-xl border border-slate-700\">
          <h2 class=\"text-lg font-semibold text-slate-100 mb-2\">Growth Journey</h2>
          <div class=\"bg-slate-950 p-4 rounded-lg text-xs text-slate-200 overflow-auto\">
            <pre class=\"whitespace-pre-wrap text-sm\">{mermaid_chart}</pre>
          </div>
        </div>
        <div class=\"p-4 bg-slate-800 rounded-xl border border-slate-700\">
          <h2 class=\"text-lg font-semibold text-slate-100 mb-2\">Quick Metrics</h2>
          <div class=\"overflow-hidden rounded-lg\">
            <table class=\"min-w-full divide-y divide-slate-700\">
              <tbody class=\"bg-slate-900\">
                {rows}
              </tbody>
            </table>
          </div>
        </div>
      </div>
      <div class=\"mt-6 p-4 bg-slate-800 rounded-xl border border-slate-700\">
        <h2 class=\"text-lg font-semibold text-slate-100 mb-3\">Action Card</h2>
        <p class=\"text-slate-300 mb-2\">Entry Range: <span class=\"text-slate-100 font-semibold\">{recommendation['entry']}</span></p>
        <p class=\"text-slate-300 mb-2\">Exit Range: <span class=\"text-slate-100 font-semibold\">{recommendation['exit']}</span></p>
        <p class=\"text-slate-300\">Confidence Note: Stronger companies score higher with sustainable cash flow and conservative leverage.</p>
      </div>
    </div>
  </div>
</body>
</html>"""


def create_report(ticker: str, api_key: str) -> str:
    print(f"Fetching data for {ticker}...")
    weekly = fetch_weekly_ohlc(ticker, api_key)
    earnings = fetch_quarterly_earnings(ticker, api_key)
    overview = fetch_company_overview(ticker, api_key)
    cashflow = fetch_cash_flow(ticker, api_key)

    if weekly.empty:
        raise RuntimeError("Not enough weekly price data to build a report.")

    start_price = weekly["adjusted_close"].iloc[0]
    end_price = weekly["adjusted_close"].iloc[-1]
    years = (weekly.index[-1] - weekly.index[0]).days / 365.25
    cagr = compute_cagr(start_price, end_price, years)
    confidence = compute_confidence_score(overview, cashflow)
    recommendation = build_recommendation(cagr, confidence, float(weekly["adjusted_close"].iloc[-1]))
    mermaid_chart = build_growth_journey_mermaid(earnings)
    html = render_html(ticker, cagr, confidence, recommendation, earnings, overview, mermaid_chart)

    filename = f"report_{ticker.upper()}.html"
    with open(filename, "w", encoding="utf-8") as f:
        f.write(html)

    print(f"Report saved to {filename}")
    return filename


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Alpha-Analyst Pro stock analysis")
    parser.add_argument("--ticker", required=True, help="Ticker symbol to analyze")
    parser.add_argument("--api-key", required=True, help="Alpha Vantage API key")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    try:
        create_report(args.ticker, args.api_key)
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        sys.exit(1)
