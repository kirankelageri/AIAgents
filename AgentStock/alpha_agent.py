import os
import argparse
import math
import html
import requests
import yfinance as yf
import pandas as pd
import datetime
import json
import sqlite3
import threading
import time
import urllib.parse
import xml.etree.ElementTree as ET
from typing import Any, Dict, List, Optional

# Add Alpha Vantage base URL
ALPHA_VANTAGE_BASE = "https://www.alphavantage.co/query"

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.path.join(BASE_DIR, "agent_history.db")
USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36 "
    "AgentStock/1.0 contact@example.com"
)
FRED_SERIES = {
    "FEDFUNDS": "Fed Funds Rate",
    "DGS10": "10Y Treasury",
    "DGS2": "2Y Treasury",
    "CPIAUCSL": "CPI Index",
    "UNRATE": "Unemployment",
}


class AgentDatabase:
    def __init__(self, db_path: str = DB_PATH):
        self.db_path = db_path
        self.lock = threading.Lock()
        self.connection = sqlite3.connect(self.db_path, check_same_thread=False)
        self.connection.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self.lock:
            cursor = self.connection.cursor()
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS reports (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticker TEXT NOT NULL,
                    analysis_date TEXT NOT NULL,
                    action TEXT NOT NULL,
                    target REAL,
                    entry REAL,
                    exit REAL,
                    cagr REAL,
                    revenue_growth REAL,
                    debt_to_equity REAL,
                    confidence INTEGER,
                    analyst_score REAL,
                    share_price REAL,
                    raw_json TEXT,
                    actual_return_7d REAL,
                    outcome TEXT
                )
                """
            )
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS graveyard (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticker TEXT NOT NULL,
                    analysis_date TEXT NOT NULL,
                    action TEXT NOT NULL,
                    confidence INTEGER,
                    final_outcome TEXT,
                    final_return REAL,
                    reason TEXT
                )
                """
            )
            cursor.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_reports_ticker_date
            ON reports(ticker, analysis_date)
            """
        )
        self.connection.commit()

    def insert_report(self, ticker: str, analysis_date: str, report: Dict[str, Any]) -> None:
        with self.lock:
            cursor = self.connection.cursor()
            cursor.execute(
                """
                INSERT INTO reports
                (ticker, analysis_date, action, target, entry, exit, cagr, revenue_growth,
                debt_to_equity, confidence, analyst_score, share_price, raw_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ticker,
                    analysis_date,
                    report["action"],
                    report["target"],
                    report["entry"],
                    report["exit"],
                    report["cagr"],
                    report["revenue_growth"],
                    report["debt_to_equity"],
                    report["confidence"],
                    report["analyst_score"],
                    report["latest_price"],
                    json.dumps(report["raw_metrics"]),
                ),
            )
            self.connection.commit()

    def insert_graveyard(self, ticker: str, analysis_date: str, action: str, confidence: int, final_outcome: str, final_return: float, reason: str) -> None:
        with self.lock:
            cursor = self.connection.cursor()
            cursor.execute(
                """
                INSERT INTO graveyard
                (ticker, analysis_date, action, confidence, final_outcome, final_return, reason)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (ticker, analysis_date, action, confidence, final_outcome, final_return, reason),
            )
            self.connection.commit()

    def fetch_graveyard(self, ticker: str) -> List[sqlite3.Row]:
        with self.lock:
            cursor = self.connection.cursor()
            cursor.execute(
                """
                SELECT * FROM graveyard
                WHERE ticker = ?
                ORDER BY analysis_date DESC
                """,
                (ticker,),
            )
            return cursor.fetchall()

    def update_outcome(self, report_id: int, actual_return: float, outcome: str) -> None:
        with self.lock:
            cursor = self.connection.cursor()
            cursor.execute(
                """
                UPDATE reports
                SET actual_return_7d = ?, outcome = ?
                WHERE id = ?
                """,
                (actual_return, outcome, report_id),
            )
            self.connection.commit()

    def fetch_pending_outcomes(self, ticker: str) -> List[sqlite3.Row]:
        with self.lock:
            cursor = self.connection.cursor()
            cursor.execute(
                """
                SELECT * FROM reports
                WHERE ticker = ? AND actual_return_7d IS NULL
                ORDER BY analysis_date ASC
                """,
                (ticker,),
            )
            return cursor.fetchall()

    def fetch_recent_history(self, ticker: str, limit: int = 50) -> List[sqlite3.Row]:
        with self.lock:
            cursor = self.connection.cursor()
            cursor.execute(
                """
                SELECT * FROM reports
                WHERE ticker = ? AND actual_return_7d IS NOT NULL
                ORDER BY analysis_date DESC
                LIMIT ?
                """,
                (ticker, limit),
            )
            return cursor.fetchall()

    def fetch_recent_reports(self, ticker: str, limit: int = 5) -> List[sqlite3.Row]:
        with self.lock:
            cursor = self.connection.cursor()
            cursor.execute(
                """
                SELECT * FROM reports
                WHERE ticker = ?
                ORDER BY analysis_date DESC, id DESC
                LIMIT ?
                """,
                (ticker, limit),
            )
            return cursor.fetchall()

    def clear_reports(self) -> None:
        with self.lock:
            cursor = self.connection.cursor()
            cursor.execute("DELETE FROM reports")
            self.connection.commit()


class PublicDataScraper:
    def __init__(self) -> None:
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": USER_AGENT})

    def fetch_yahoo_quote_summary(self, ticker: str, modules: List[str]) -> Dict[str, Any]:
        url = f"https://query2.finance.yahoo.com/v10/finance/quoteSummary/{ticker}"
        params = {"modules": ",".join(modules)}
        retries = 3
        backoff = 2
        for attempt in range(1, retries + 1):
            response = self.session.get(url, params=params, timeout=25)
            if response.status_code == 429:
                if attempt == retries:
                    raise RuntimeError("Yahoo API rate limit exceeded after retries")
                time.sleep(backoff)
                backoff *= 2
                continue
            response.raise_for_status()
            data = response.json()
            result = data.get("quoteSummary", {}).get("result")
            if not result:
                raise RuntimeError(f"Yahoo summary data not found for {ticker}")
            return result[0]
        raise RuntimeError("Unable to retrieve Yahoo summary data")

    def fetch_public_analyst_data(self, ticker: str) -> Dict[str, Any]:
        modules = [
            "recommendationTrend",
            "earningsTrend",
            "financialData",
            "defaultKeyStatistics",
            "summaryProfile",
        ]
        return self.fetch_yahoo_quote_summary(ticker, modules)

    def fetch_sec_company_tickers(self) -> Dict[str, Any]:
        url = "https://www.sec.gov/files/company_tickers.json"
        response = self.session.get(url, timeout=25)
        response.raise_for_status()
        return response.json()

    def fetch_sec_company_facts(self, cik: int) -> Dict[str, Any]:
        url = f"https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json"
        response = self.session.get(url, timeout=25)
        response.raise_for_status()
        return response.json()

    def fetch_fred_series(self, series_id: str) -> Optional[Dict[str, Any]]:
        url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={series_id}"
        try:
            data = pd.read_csv(url)
        except Exception:
            return None
        if data.empty or series_id not in data.columns:
            return None
        data["observation_date"] = pd.to_datetime(data["observation_date"], errors="coerce")
        values = pd.to_numeric(data[series_id], errors="coerce").dropna()
        if values.empty:
            return None
        latest_idx = values.index[-1]
        return {
            "series": series_id,
            "label": FRED_SERIES.get(series_id, series_id),
            "date": data.loc[latest_idx, "observation_date"].date().isoformat(),
            "value": round(float(values.iloc[-1]), 2),
        }

    def fetch_yahoo_rss_news(self, ticker: str) -> List[Dict[str, Any]]:
        url = f"https://feeds.finance.yahoo.com/rss/2.0/headline?s={ticker}&region=US&lang=en-US"
        response = self.session.get(url, timeout=20)
        response.raise_for_status()
        return self.parse_rss_items(response.content, "Yahoo Finance RSS")

    def fetch_google_news_rss(self, ticker: str) -> List[Dict[str, Any]]:
        query = urllib.parse.quote(f"{ticker} stock when:90d")
        url = f"https://news.google.com/rss/search?q={query}&hl=en-US&gl=US&ceid=US:en"
        response = self.session.get(url, timeout=20)
        response.raise_for_status()
        return self.parse_rss_items(response.content, "Google News RSS")

    @staticmethod
    def parse_rss_items(content: bytes, publisher: str) -> List[Dict[str, Any]]:
        root = ET.fromstring(content)
        items = []
        for item in root.findall(".//item"):
            title = (item.findtext("title") or "").strip()
            link = (item.findtext("link") or "").strip()
            pub_date = (item.findtext("pubDate") or "").strip()
            published_at = None
            if pub_date:
                try:
                    published_at = email.utils.parsedate_to_datetime(pub_date)
                    if published_at.tzinfo is None:
                        published_at = published_at.replace(tzinfo=datetime.timezone.utc)
                except (TypeError, ValueError):
                    published_at = None
            if title:
                items.append(
                    {
                        "title": title,
                        "link": link,
                        "publisher": publisher,
                        "published_at": published_at,
                    }
                )
        return items

    def fetch_alpha_vantage(self, params: Dict[str, str]) -> Dict:
        """Fetch data from Alpha Vantage API."""
        response = self.session.get(ALPHA_VANTAGE_BASE, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()
        if "Error Message" in data:
            raise RuntimeError(data["Error Message"])
        if "Note" in data:
            raise RuntimeError(data["Note"])
        return data

    def fetch_alpha_vantage_weekly(self, ticker: str, api_key: str) -> pd.DataFrame:
        """Fetch weekly OHLC from Alpha Vantage."""
        payload = {
            "function": "TIME_SERIES_WEEKLY_ADJUSTED",
            "symbol": ticker,
            "apikey": api_key,
        }
        data = self.fetch_alpha_vantage(payload)
        raw = data.get("Weekly Adjusted Time Series")
        if raw is None:
            raise RuntimeError("Weekly OHLC data not found for ticker")
        df = pd.DataFrame.from_dict(raw, orient="index")
        df.index = pd.to_datetime(df.index)
        df = df.sort_index()
        df = df.rename(columns={
            "1. open": "open",
            "2. high": "high",
            "3. low": "low",
            "4. close": "close",
            "5. adjusted close": "adjusted_close",
            "6. volume": "volume",
            "7. dividend amount": "dividend",
        })
        df = df.astype(float)
        five_years_ago = pd.Timestamp.now() - pd.DateOffset(years=5)
        df = df[df.index >= five_years_ago]
        return df

    def fetch_alpha_vantage_overview(self, ticker: str, api_key: str) -> Dict:
        """Fetch company overview from Alpha Vantage."""
        payload = {
            "function": "OVERVIEW",
            "symbol": ticker,
            "apikey": api_key,
        }
        return self.fetch_alpha_vantage(payload)


class StockAgent:
    def __init__(self, db_path: str = DB_PATH):
        self.db = AgentDatabase(db_path)
        self.scraper = PublicDataScraper()
        self._sec_ticker_cache: Optional[Dict[str, Any]] = None

    @staticmethod
    def compute_cagr(start_value: float, end_value: float, years: float) -> float:
        if start_value <= 0 or end_value <= 0 or years <= 0:
            return 0.0
        return ((end_value / start_value) ** (1 / years) - 1) * 100

    @staticmethod
    def safe_float(value: Any) -> Optional[float]:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def extract_statement_series(statement: pd.DataFrame, names: List[str]) -> pd.Series:
        if statement.empty:
            return pd.Series(dtype="float64")
        normalized_names = {name.lower().replace(" ", "") for name in names}
        for row_label in statement.index:
            if str(row_label).lower().replace(" ", "") in normalized_names:
                return pd.to_numeric(statement.loc[row_label], errors="coerce").dropna()
        for column in statement.columns:
            if str(column).lower().replace(" ", "") in normalized_names:
                return pd.to_numeric(statement[column], errors="coerce").dropna()
        return pd.Series(dtype="float64")

    def lookup_cik(self, ticker: str) -> Optional[int]:
        try:
            if self._sec_ticker_cache is None:
                self._sec_ticker_cache = self.scraper.fetch_sec_company_tickers()
            for item in self._sec_ticker_cache.values():
                if str(item.get("ticker", "")).upper() == ticker.upper():
                    return int(item["cik_str"])
        except Exception as exc:
            print(f"Warning: SEC ticker lookup unavailable for {ticker}: {exc}")
        return None

    @staticmethod
    def extract_sec_facts_series(company_facts: Dict[str, Any], concepts: List[str], unit: str = "USD") -> List[Dict[str, Any]]:
        facts = company_facts.get("facts", {}).get("us-gaap", {})
        for concept in concepts:
            units = facts.get(concept, {}).get("units", {})
            rows = units.get(unit) or units.get("USD/shares") or []
            annual = []
            seen_periods = set()
            for row in rows:
                if row.get("form") not in {"10-K", "10-Q"}:
                    continue
                value = StockAgent.safe_float(row.get("val"))
                period = row.get("end")
                if value is None or not period or period in seen_periods:
                    continue
                annual.append({"date": period, "value": value, "form": row.get("form"), "concept": concept})
                seen_periods.add(period)
            if annual:
                return sorted(annual, key=lambda item: item["date"])
        return []

    def fetch_sec_snapshot(self, ticker: str) -> Dict[str, Any]:
        cik = self.lookup_cik(ticker)
        if cik is None:
            return {"available": False, "source": "SEC EDGAR", "reason": "CIK not found"}
        try:
            facts = self.scraper.fetch_sec_company_facts(cik)
        except Exception as exc:
            return {"available": False, "source": "SEC EDGAR", "reason": str(exc), "cik": cik}

        revenue = self.extract_sec_facts_series(facts, ["Revenues", "RevenueFromContractWithCustomerExcludingAssessedTax"])
        operating_cashflow = self.extract_sec_facts_series(facts, ["NetCashProvidedByUsedInOperatingActivities"])
        assets = self.extract_sec_facts_series(facts, ["Assets"])
        liabilities = self.extract_sec_facts_series(facts, ["Liabilities"])
        return {
            "available": True,
            "source": "SEC EDGAR",
            "cik": cik,
            "entity": facts.get("entityName", ticker),
            "revenue": revenue[-8:],
            "operating_cashflow": operating_cashflow[-8:],
            "assets": assets[-4:],
            "liabilities": liabilities[-4:],
        }

    def fetch_macro_context(self) -> Dict[str, Any]:
        observations = []
        for series_id in FRED_SERIES:
            observation = self.scraper.fetch_fred_series(series_id)
            if observation:
                observations.append(observation)
        note = "FRED CSV endpoints; no API key required." if observations else "FRED data unavailable."
        return {"source": "FRED", "observations": observations, "note": note}

    def fetch_stock_profile(self, ticker: str, alpha_api_key: Optional[str] = None) -> Dict[str, Any]:
        """Fetch stock profile from multiple sources with reconciliation."""
        print(f"Fetching public data for {ticker}...")
        sources_used = []
        data_quality = {"sources_used": [], "freshness_hours": None, "discrepancy_flag": False, "reliability_score": 0}

        yfinance_data = None
        alpha_data = None

        # Primary: yfinance
        try:
            ticker_obj = yf.Ticker(ticker)
            history = ticker_obj.history(period="5y", interval="1wk", auto_adjust=False)
            if history.empty:
                raise RuntimeError("No price history from yfinance")
            daily_history = ticker_obj.history(period="3mo", interval="1d", auto_adjust=False)
            if daily_history is None or (isinstance(daily_history, pd.DataFrame) and daily_history.empty):
                daily_history = pd.DataFrame()

            try:
                raw_profile = self.scraper.fetch_public_analyst_data(ticker)
            except Exception:
                raw_profile = {}

            cashflow = ticker_obj.quarterly_cashflow
            if cashflow is None or (isinstance(cashflow, pd.DataFrame) and cashflow.empty):
                cashflow = pd.DataFrame()

            financials = ticker_obj.quarterly_financials
            if financials is None or (isinstance(financials, pd.DataFrame) and financials.empty):
                financials = pd.DataFrame()

            info = ticker_obj.info or {}
            sources_used.append("yfinance")
            data_quality["sources_used"].append("yfinance")
            data_quality["freshness_hours"] = 0.5  # yfinance typically 15-20 min delayed
            data_quality["reliability_score"] = 7
            yfinance_data = {
                "ticker_obj": ticker_obj,
                "history": history,
                "daily_history": daily_history,
                "earnings": financials,
                "cashflow": cashflow,
                "financials": financials,
                "info": info,
                "public_summary": raw_profile,
            }

        except Exception as e:
            print(f"yfinance failed for {ticker}: {e}. Trying Alpha Vantage...")
            if not alpha_api_key:
                raise RuntimeError("yfinance failed and no Alpha Vantage API key provided")
            # Fallback: Alpha Vantage
            try:
                history = self.scraper.fetch_alpha_vantage_weekly(ticker, alpha_api_key)
                daily_history = pd.DataFrame()  # Alpha Vantage doesn't have daily easily
                raw_profile = self.scraper.fetch_alpha_vantage_overview(ticker, alpha_api_key)
                cashflow = pd.DataFrame()  # Not fetched here
                financials = pd.DataFrame()
                info = raw_profile  # Use overview as info
                sources_used.append("alphavantage")
                data_quality["sources_used"].append("alphavantage")
                data_quality["freshness_hours"] = 24  # Alpha Vantage delays
                data_quality["reliability_score"] = 9
                alpha_data = {
                    "ticker_obj": None,
                    "history": history,
                    "daily_history": daily_history,
                    "earnings": financials,
                    "cashflow": cashflow,
                    "financials": financials,
                    "info": info,
                    "public_summary": raw_profile,
                }
            except Exception as e2:
                raise RuntimeError(f"Both yfinance and Alpha Vantage failed: {e}, {e2}")

        # Supplement with SEC if available
        sec_snapshot = self.fetch_sec_snapshot(ticker)
        if sec_snapshot.get("available"):
            sources_used.append("sec_edgar")
            data_quality["sources_used"].append("sec_edgar")
            data_quality["reliability_score"] += 1

        # Reconciliation: Compare prices if both sources available
        if yfinance_data and alpha_api_key:
            # Try to fetch Alpha for comparison
            try:
                alpha_history = self.scraper.fetch_alpha_vantage_weekly(ticker, alpha_api_key)
                if not alpha_history.empty and not yfinance_data["history"].empty:
                    yf_latest = yfinance_data["history"]["Close"].iloc[-1]
                    alpha_latest = alpha_history["adjusted_close"].iloc[-1] if "adjusted_close" in alpha_history.columns else alpha_history["close"].iloc[-1]
                    diff_pct = abs(yf_latest - alpha_latest) / yf_latest * 100
                    if diff_pct > 5:
                        data_quality["discrepancy_flag"] = True
                        data_quality["discrepancy_detail"] = f"Price discrepancy: yfinance {yf_latest:.2f}, Alpha {alpha_latest:.2f} ({diff_pct:.1f}%)"
                    else:
                        data_quality["discrepancy_flag"] = False
            except Exception as e:
                print(f"Warning: Failed to fetch Alpha Vantage for comparison: {e}")
                data_quality["discrepancy_flag"] = False  # Can't compare, assume no discrepancy
                data_quality["discrepancy_detail"] = "Comparison failed - unable to fetch Alpha Vantage data"

        data_quality["sources_used"] = sources_used

        # Use yfinance data if available, else alpha
        final_data = yfinance_data or alpha_data

        return {**final_data, "data_quality": data_quality}

    def build_signal_breakdown(
        self,
        overview: Dict[str, Any],
        cashflow: pd.DataFrame,
        summary: Dict[str, Any],
        trend_metrics: Dict[str, Any],
        analyst_sentiment: Dict[str, Any],
        news_data: Dict[str, Any],
    ) -> Dict[str, Any]:
        signals = []

        dte = self.safe_float(overview.get("debtToEquity") or overview.get("DebtToEquity"))
        if dte is not None:
            contribution = round(max(-20, min(20, 8 - dte / 10)), 1)
            signals.append(
                {
                    "name": "Balance sheet",
                    "contribution": contribution,
                    "detail": f"Debt/equity is {dte:.2f}.",
                }
            )
        else:
            signals.append({"name": "Balance sheet", "contribution": 0, "detail": "Debt/equity unavailable."})

        cashflow_recent = self.extract_statement_series(cashflow, ["operatingCashflow", "Operating Cash Flow", "Total Cash From Operating Activities"])
        if len(cashflow_recent) >= 2:
            growth = cashflow_recent.iloc[0] - cashflow_recent.iloc[1]
            contribution = 12 if growth >= 0 else -8
            direction = "improved" if growth >= 0 else "weakened"
            signals.append(
                {
                    "name": "Operating cash flow",
                    "contribution": contribution,
                    "detail": f"Recent operating cash flow {direction} versus the prior period.",
                }
            )
        else:
            signals.append({"name": "Operating cash flow", "contribution": 0, "detail": "Cash-flow data unavailable."})

        analyst_score = self.extract_analyst_score(summary)
        if analyst_score is not None:
            signals.append(
                {
                    "name": "Analyst intensity",
                    "contribution": int(max(-10, min(10, (analyst_score - 50) / 5))),
                    "detail": f"Analyst bullish share is {analyst_score:.1f}%.",
                }
            )
        else:
            signals.append({"name": "Analyst intensity", "contribution": 0, "detail": "Analyst count unavailable."})

        earnings_growth = self.extract_estimate_growth(summary)
        if earnings_growth is not None:
            signals.append(
                {
                    "name": "Earnings estimate growth",
                    "contribution": int(min(15, max(-15, earnings_growth / 4))),
                    "detail": f"Forward estimate growth signal is {earnings_growth:.2f}.",
                }
            )
        else:
            signals.append({"name": "Earnings estimate growth", "contribution": 0, "detail": "Forward estimate growth unavailable."})

        if trend_metrics.get("direction") == "Rising":
            signals.append({"name": "Long trend", "contribution": 8, "detail": "Latest weekly close is above the 5-year starting close."})
        if trend_metrics.get("momentum") == "Bullish":
            signals.append({"name": "Short momentum", "contribution": 7, "detail": "Latest weekly close is above the close five weeks ago."})
        elif trend_metrics.get("momentum") == "Bearish":
            signals.append({"name": "Short momentum", "contribution": -5, "detail": "Latest weekly close is below the close five weeks ago."})
        close_vs_50wk = trend_metrics.get("close_vs_50wk")
        if close_vs_50wk is not None:
            signals.append(
                {
                    "name": "50-week position",
                    "contribution": int(max(-10, min(10, close_vs_50wk * 20))),
                    "detail": f"Close is {close_vs_50wk:.2%} versus the 20-week average proxy.",
                }
            )

        if analyst_sentiment.get("sentiment") == "Bullish":
            signals.append({"name": "Analyst consensus", "contribution": 10, "detail": "Buy count is stronger than hold/sell count."})
        elif analyst_sentiment.get("sentiment") == "Cautious":
            signals.append({"name": "Analyst consensus", "contribution": 2, "detail": "Analysts are positive, but not decisive."})
        elif analyst_sentiment.get("sentiment") == "Unknown":
            signals.append({"name": "Analyst consensus", "contribution": 0, "detail": "Analyst mix unavailable."})

        news_sentiment = news_data.get("sentiment")
        if news_sentiment == "Positive":
            signals.append({"name": "News tone", "contribution": 6, "detail": "Recent headlines skew positive."})
        elif news_sentiment == "Negative":
            signals.append({"name": "News tone", "contribution": -6, "detail": "Recent headlines skew negative."})
        else:
            signals.append({"name": "News tone", "contribution": 0, "detail": "Recent headlines look neutral or sparse."})

        total_delta = sum(signal["contribution"] for signal in signals)
        return {"base": 50, "signals": signals, "total_delta": round(total_delta, 1), "score": max(1, min(100, round(50 + total_delta)))}

    def compute_confidence(
        self,
        overview: Dict[str, Any],
        cashflow: pd.DataFrame,
        summary: Dict[str, Any],
        trend_metrics: Dict[str, Any],
        analyst_sentiment: Dict[str, Any],
        news_data: Dict[str, Any],
    ) -> int:
        return int(
            self.build_signal_breakdown(
                overview,
                cashflow,
                summary,
                trend_metrics,
                analyst_sentiment,
                news_data,
            )["score"]
        )

    @staticmethod
    def extract_analyst_score(summary: Dict[str, Any]) -> Optional[float]:
        trend = summary.get("recommendationTrend", {})
        ratings = trend.get("trend")
        if ratings and isinstance(ratings, list):
            rating = ratings[0]
            strong_buy = StockAgent.safe_float(rating.get("strongBuy")) or 0
            buy = StockAgent.safe_float(rating.get("buy")) or 0
            hold = StockAgent.safe_float(rating.get("hold")) or 0
            sell = StockAgent.safe_float(rating.get("sell")) or 0
            strong_sell = StockAgent.safe_float(rating.get("strongSell")) or 0
            total = strong_buy + buy + hold + sell + strong_sell
            if total <= 0:
                return None
            return ((strong_buy + buy) / total) * 100
        return None

    @staticmethod
    def extract_estimate_growth(summary: Dict[str, Any]) -> Optional[float]:
        earnings_trend = summary.get("earningsTrend", {}).get("trend")
        if earnings_trend and isinstance(earnings_trend, list):
            first = earnings_trend[0]
            growth = first.get("growth")
            return StockAgent.safe_float(growth)
        return None

    @staticmethod
    def build_growth_points(financials: pd.DataFrame, cashflow: pd.DataFrame, sec_snapshot: Dict[str, Any]) -> Dict[str, Any]:
        revenue_series = StockAgent.extract_statement_series(
            financials,
            ["Total Revenue", "Revenue", "Revenues", "reportedRevenue", "Operating Revenue"],
        )
        cashflow_series = StockAgent.extract_statement_series(
            cashflow,
            ["Operating Cash Flow", "operatingCashflow", "Total Cash From Operating Activities"],
        )

        source = "yfinance financial statements"

        def from_series(series: pd.Series) -> List[Dict[str, Any]]:
            points = []
            for idx, value in series.items():
                if pd.isna(value):
                    continue
                date = idx.date().isoformat() if hasattr(idx, "date") else str(idx)
                points.append({"date": date, "value": float(value)})
            return sorted(points, key=lambda item: item["date"])[-8:]

        revenue_points = from_series(revenue_series)
        cashflow_points = from_series(cashflow_series)

        if not revenue_points and sec_snapshot.get("available"):
            revenue_points = [{"date": item["date"], "value": item["value"]} for item in sec_snapshot.get("revenue", [])]
            cashflow_points = [{"date": item["date"], "value": item["value"]} for item in sec_snapshot.get("operating_cashflow", [])]
            source = "SEC EDGAR companyfacts"

        growth_rate = None
        if len(revenue_points) >= 2 and revenue_points[0]["value"]:
            growth_rate = ((revenue_points[-1]["value"] / revenue_points[0]["value"]) - 1) * 100

        return {
            "source": source,
            "revenue": revenue_points,
            "operating_cashflow": cashflow_points,
            "revenue_change": round(growth_rate, 2) if growth_rate is not None else None,
        }

    @staticmethod
    def format_compact_money(value: float) -> str:
        absolute = abs(value)
        if absolute >= 1_000_000_000_000:
            return f"${value / 1_000_000_000_000:.2f}T"
        if absolute >= 1_000_000_000:
            return f"${value / 1_000_000_000:.2f}B"
        if absolute >= 1_000_000:
            return f"${value / 1_000_000:.2f}M"
        return f"${value:,.0f}"

    @staticmethod
    def format_compact_number(value: float) -> str:
        absolute = abs(value)
        if absolute >= 1_000_000_000:
            return f"{value / 1_000_000_000:.2f}B"
        if absolute >= 1_000_000:
            return f"{value / 1_000_000:.2f}M"
        if absolute >= 1_000:
            return f"{value / 1_000:.2f}K"
        return f"{value:,.0f}"

    def compute_daily_volume_profile(self, daily_history: pd.DataFrame, days: int = 30) -> Dict[str, Any]:
        if daily_history.empty or "Volume" not in daily_history.columns:
            return {
                "source": "yfinance daily candles",
                "days": [],
                "average_volume": None,
                "latest_volume": None,
                "latest_vs_average": None,
                "highest_volume_day": None,
            }

        frame = daily_history.copy()
        frame.index = pd.to_datetime(frame.index)
        frame = frame.dropna(subset=["Volume"]).tail(days)
        if frame.empty:
            return {
                "source": "yfinance daily candles",
                "days": [],
                "average_volume": None,
                "latest_volume": None,
                "latest_vs_average": None,
                "highest_volume_day": None,
            }

        volumes = pd.to_numeric(frame["Volume"], errors="coerce").dropna()
        average_volume = float(volumes.mean()) if not volumes.empty else None
        latest_volume = float(volumes.iloc[-1]) if not volumes.empty else None
        highest_idx = volumes.idxmax() if not volumes.empty else None
        daily_rows = []
        for idx, row in frame.iterrows():
            volume = self.safe_float(row.get("Volume"))
            close = self.safe_float(row.get("Close"))
            if volume is None:
                continue
            daily_rows.append(
                {
                    "date": idx.date().isoformat(),
                    "volume": round(volume),
                    "close": round(close, 2) if close is not None else None,
                    "vs_average": round(volume / average_volume, 2) if average_volume else None,
                }
            )

        highest_day = None
        if highest_idx is not None:
            highest_volume = float(volumes.loc[highest_idx])
            highest_day = {"date": highest_idx.date().isoformat(), "volume": round(highest_volume)}

        return {
            "source": "yfinance daily candles",
            "days": daily_rows,
            "average_volume": round(average_volume) if average_volume is not None else None,
            "latest_volume": round(latest_volume) if latest_volume is not None else None,
            "latest_vs_average": round(latest_volume / average_volume, 2) if latest_volume is not None and average_volume else None,
            "highest_volume_day": highest_day,
        }

    def analyze_ticker(self, ticker: str, alpha_api_key: Optional[str] = None) -> Dict[str, Any]:
        profile = self.fetch_stock_profile(ticker, alpha_api_key)
        history = profile["history"]
        daily_history = profile["daily_history"]
        start_price = float(history["Close"].iloc[0])
        latest_price = float(history["Close"].iloc[-1])
        years = (history.index[-1] - history.index[0]).days / 365.25
        cagr = self.compute_cagr(start_price, latest_price, years)

        earnings = profile["earnings"].copy()
        revenue_change = 0.0
        cashflow = profile["cashflow"].copy()
        summary = profile["public_summary"]
        overview = profile["info"]
        sec_snapshot = self.fetch_sec_snapshot(ticker)
        growth_journey = self.build_growth_points(earnings, cashflow, sec_snapshot)
        if growth_journey.get("revenue_change") is not None:
            revenue_change = growth_journey["revenue_change"]
        trend_metrics = self.compute_trend_metrics(history)
        risk_metrics = self.compute_risk_metrics(history)
        daily_volume = self.compute_daily_volume_profile(daily_history)
        news_data = self.analyze_news_sentiment(profile["ticker_obj"], ticker, months=3)
        macro_context = self.fetch_macro_context()
        analyst_sentiment = self.build_analyst_sentiment(summary)
        signal_breakdown = self.build_signal_breakdown(overview, cashflow, summary, trend_metrics, analyst_sentiment, news_data)
        confidence = int(signal_breakdown["score"])

        action, target, entry, exit_price = self.recommendation(
            cagr,
            confidence,
            latest_price,
            trend_metrics,
            analyst_sentiment,
            news_data,
            revenue_change,
        )

        often_info = summary.get("summaryProfile", {})
        raw_metrics = {
            "sector": overview.get("sector") or often_info.get("industry") or "N/A",
            "industry": overview.get("industry") or often_info.get("industry") or "N/A",
            "debt_to_equity": self.safe_float(overview.get("debtToEquity") or overview.get("DebtToEquity")),
            "analyst_score": self.extract_analyst_score(summary),
            "earnings_estimate_growth": self.extract_estimate_growth(summary),
            "recommendation_counts": analyst_sentiment,
            "market_cap": self.safe_float(overview.get("marketCap") or overview.get("MarketCap")),
            "beta": self.safe_float(overview.get("beta")),
            "average_volume": self.safe_float(overview.get("averageVolume") or overview.get("averageVolume10Day")),
            "sec_source": sec_snapshot.get("source"),
            "sec_cik": sec_snapshot.get("cik"),
        }

        projection_ranges = self.compute_projection_ranges(latest_price, cagr, confidence)
        investment_projections = self.compute_investment_projections(latest_price, projection_ranges)
        learning_insights = self.backtest_confidence_scores(ticker)
        report = {
            "ticker": ticker,
            "analysis_date": datetime.date.today().isoformat(),
            "latest_price": latest_price,
            "cagr": round(cagr, 2),
            "revenue_growth": round(revenue_change, 2),
            "debt_to_equity": raw_metrics["debt_to_equity"],
            "confidence": confidence,
            "analyst_score": raw_metrics["analyst_score"],
            "action": action,
            "target": round(target, 2),
            "entry": round(entry, 2),
            "exit": round(exit_price, 2),
            "projection_ranges": projection_ranges,
            "investment_projections": investment_projections,
            "signal_breakdown": signal_breakdown,
            "trend_metrics": trend_metrics,
            "risk_metrics": risk_metrics,
            "daily_volume": daily_volume,
            "macro_context": macro_context,
            "sec_snapshot": sec_snapshot,
            "growth_journey": growth_journey,
            "news_sentiment": news_data,
            "recommendation_summary": analyst_sentiment,
            "reasoning": None,
            "learning_insights": learning_insights,
            "raw_metrics": raw_metrics,
            "data_quality": profile["data_quality"],
        }
        report["reasoning"] = self.build_reasoning_text(report)
        report["thesis"] = self.build_thesis(report)

        return report

    def recommendation(
        self,
        cagr: float,
        confidence: int,
        latest_price: float,
        trend_metrics: Dict[str, Any],
        analyst_sentiment: Dict[str, Any],
        news_data: Dict[str, Any],
        revenue_change: float,
    ) -> tuple:
        score = confidence
        score += max(-10, min(15, cagr / 2))
        if revenue_change > 3:
            score += 6
        elif revenue_change < -3:
            score -= 6

        volume_spike = trend_metrics.get("volume_spike")
        if volume_spike is not None:
            score += 5 if volume_spike >= 1.2 else -3

        score = max(1, min(100, round(score)))

        if score >= 70:
            action = "Buy"
        elif score >= 50:
            action = "Hold"
        else:
            action = "Sell"

        range_span = latest_price * 0.10
        entry = latest_price - range_span
        exit_price = latest_price + range_span
        target = latest_price * (1 + min(0.13, score / 200))
        if action == "Sell":
            target = latest_price * 0.98
        return action, round(target, 2), round(entry, 2), round(exit_price, 2)

    def compute_trend_metrics(self, history: pd.DataFrame) -> Dict[str, Any]:
        metrics: Dict[str, Any] = {
            "direction": "Unknown",
            "momentum": "Neutral",
            "volume_spike": None,
            "avg_volume": None,
            "close_vs_50wk": None,
        }
        if history.empty:
            return metrics

        closes = history["Close"].dropna()
        volumes = history["Volume"].dropna()
        if closes.empty:
            return metrics

        if len(closes) >= 20:
            metrics["close_vs_50wk"] = round(closes.iloc[-1] / closes.rolling(20).mean().iloc[-1] - 1, 4)
        metrics["direction"] = "Rising" if closes.iloc[-1] > closes.iloc[0] else "Falling"
        metrics["momentum"] = "Bullish" if closes.iloc[-1] > closes.iloc[-5] else "Bearish"
        if len(volumes) >= 10:
            avg_vol = float(volumes.tail(10).mean())
            metrics["avg_volume"] = round(avg_vol, 2)
            metrics["volume_spike"] = round(float(volumes.iloc[-1]) / avg_vol, 2) if avg_vol > 0 else None
        return metrics

    def compute_risk_metrics(self, history: pd.DataFrame) -> Dict[str, Any]:
        closes = history["Close"].dropna() if not history.empty else pd.Series(dtype="float64")
        if len(closes) < 3:
            return {"annualized_volatility": None, "max_drawdown": None, "one_year_return": None, "distance_from_high": None}

        weekly_returns = closes.pct_change().dropna()
        annualized_volatility = float(weekly_returns.std() * math.sqrt(52) * 100) if not weekly_returns.empty else None
        running_high = closes.cummax()
        drawdowns = closes / running_high - 1
        max_drawdown = float(drawdowns.min() * 100)

        one_year_return = None
        if len(closes) >= 52:
            one_year_return = float((closes.iloc[-1] / closes.iloc[-52] - 1) * 100)

        high_52w = closes.tail(52).max() if len(closes) >= 52 else closes.max()
        distance_from_high = float((closes.iloc[-1] / high_52w - 1) * 100) if high_52w else None
        return {
            "annualized_volatility": round(annualized_volatility, 2) if annualized_volatility is not None else None,
            "max_drawdown": round(max_drawdown, 2),
            "one_year_return": round(one_year_return, 2) if one_year_return is not None else None,
            "distance_from_high": round(distance_from_high, 2) if distance_from_high is not None else None,
        }

    def analyze_news_sentiment(self, ticker_obj: yf.Ticker, ticker: str, months: int = 3) -> Dict[str, Any]:
        news = []
        source = "yfinance"
        try:
            news = ticker_obj.news or []
        except Exception:
            news = []
        if not news:
            try:
                news = self.scraper.fetch_yahoo_rss_news(ticker)
                source = "Yahoo Finance RSS"
            except Exception as exc:
                print(f"Warning: RSS news unavailable for {ticker}: {exc}")
                try:
                    news = self.scraper.fetch_google_news_rss(ticker)
                    source = "Google News RSS"
                except Exception as google_exc:
                    print(f"Warning: Google News RSS unavailable for {ticker}: {google_exc}")
                    news = []

        positive = ["upgrade", "beat", "surge", "gain", "outperform", "record", "strong", "bullish", "raise", "growth", "buyback", "partnership"]
        negative = ["downgrade", "miss", "drop", "decline", "weak", "bearish", "risk", "loss", "lawsuit", "probe", "cut", "tariff", "delay"]
        cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=months * 31)

        def score_news_items(news_items: List[Dict[str, Any]]) -> tuple:
            score = 0
            headlines = []
            for item in news_items[:30]:
                content = item.get("content") if isinstance(item.get("content"), dict) else {}
                title = str(item.get("title") or content.get("title") or "").strip()
                if not title:
                    continue
                publish_time = item.get("providerPublishTime") or item.get("published_at") or item.get("pubDate") or content.get("pubDate")
                published_at = None
                if isinstance(publish_time, (int, float)):
                    published_at = datetime.datetime.fromtimestamp(publish_time, tz=datetime.timezone.utc)
                elif isinstance(publish_time, datetime.datetime):
                    published_at = publish_time if publish_time.tzinfo else publish_time.replace(tzinfo=datetime.timezone.utc)
                elif isinstance(publish_time, str):
                    try:
                        published_at = datetime.datetime.fromisoformat(publish_time.replace("Z", "+00:00"))
                    except ValueError:
                        try:
                            published_at = email.utils.parsedate_to_datetime(publish_time)
                        except (TypeError, ValueError):
                            published_at = None
                if published_at and published_at < cutoff:
                    continue
                lower = title.lower()
                impact = sum(1 for term in positive if term in lower) - sum(1 for term in negative if term in lower)
                score += impact
                canonical = item.get("canonicalUrl") if isinstance(item.get("canonicalUrl"), dict) else {}
                click = content.get("clickThroughUrl") if isinstance(content.get("clickThroughUrl"), dict) else {}
                link = item.get("link") or canonical.get("url") or click.get("url") or content.get("canonicalUrl", {}).get("url", "") if isinstance(content.get("canonicalUrl"), dict) else ""
                provider = item.get("provider") if isinstance(item.get("provider"), dict) else {}
                publisher = item.get("publisher") or provider.get("displayName") or content.get("provider", {}).get("displayName", "Unknown") if isinstance(content.get("provider"), dict) else "Unknown"
                headlines.append(
                    {
                        "title": title,
                        "publisher": publisher,
                        "published_at": published_at.date().isoformat() if published_at else "Unknown date",
                        "impact": impact,
                        "url": link,
                    }
                )
                if len(headlines) >= 8:
                    break
            return score, headlines

        score, headlines = score_news_items(news)
        if not headlines and source == "yfinance":
            try:
                news = self.scraper.fetch_yahoo_rss_news(ticker)
                source = "Yahoo Finance RSS"
                score, headlines = score_news_items(news)
            except Exception as exc:
                print(f"Warning: RSS news unavailable for {ticker}: {exc}")
                try:
                    news = self.scraper.fetch_google_news_rss(ticker)
                    source = "Google News RSS"
                    score, headlines = score_news_items(news)
                except Exception as google_exc:
                    print(f"Warning: Google News RSS unavailable for {ticker}: {google_exc}")
        if not headlines and source == "Yahoo Finance RSS":
            try:
                news = self.scraper.fetch_google_news_rss(ticker)
                source = "Google News RSS"
                score, headlines = score_news_items(news)
            except Exception as google_exc:
                print(f"Warning: Google News RSS unavailable for {ticker}: {google_exc}")

        sentiment = "Neutral"
        if score > 0:
            sentiment = "Positive"
        elif score < 0:
            sentiment = "Negative"

        return {
            "sentiment": sentiment,
            "headline_count": len(headlines),
            "score": score,
            "top_headline": headlines[0]["title"] if headlines else "No recent headlines available",
            "items": headlines,
            "window": f"last {months} months",
            "source": source,
        }

    def build_analyst_sentiment(self, summary: Dict[str, Any]) -> Dict[str, Any]:
        trend = summary.get("recommendationTrend", {}).get("trend")
        if trend and isinstance(trend, list) and len(trend) > 0:
            rec = trend[0]
            buy = self.safe_float(rec.get("buy"))
            hold = self.safe_float(rec.get("hold"))
            sell = self.safe_float(rec.get("sell"))
            sentiment = "Bullish"
            if buy is None:
                sentiment = "Unknown"
            elif buy < (hold or 0) + (sell or 0):
                sentiment = "Cautious"
            return {
                "buy": buy,
                "hold": hold,
                "sell": sell,
                "sentiment": sentiment,
            }
        return {"buy": None, "hold": None, "sell": None, "sentiment": "Unknown"}

    def build_reasoning_text(self, report: Dict[str, Any]) -> str:
        lines = []
        lines.append(f"Market sentiment is {report['news_sentiment']['sentiment']} based on recent headlines.")
        lines.append(f"Analyst flow is {report['recommendation_summary']['sentiment']} with buy/hold/sell counts {report['recommendation_summary']['buy'] or 'N/A'}/{report['recommendation_summary']['hold'] or 'N/A'}/{report['recommendation_summary']['sell'] or 'N/A'}.")
        lines.append(f"Price momentum is {report['trend_metrics']['direction'].lower()} and trend is {report['trend_metrics']['momentum'].lower()}.")
        lines.append(f"Revenue trend is {report['revenue_growth']}% and estimated 5Y CAGR is {report['cagr']}%.")
        lines.append(f"I mark this as {report['action']} because the signal score combines momentum, sentiment, earnings trajectory, and balance-sheet inputs. Treat it as a research signal, not a prediction.")
        return ' '.join(lines)

    def build_thesis(self, report: Dict[str, Any]) -> Dict[str, str]:
        bull_points = []
        bear_points = []

        if report["cagr"] > 10:
            bull_points.append(f"5-year price CAGR is strong at {report['cagr']}%.")
        else:
            bear_points.append(f"5-year price CAGR is modest at {report['cagr']}%.")

        if report["trend_metrics"].get("momentum") == "Bullish":
            bull_points.append("Recent weekly price momentum is positive.")
        else:
            bear_points.append("Recent weekly price momentum is not supportive.")

        if report["recommendation_summary"].get("sentiment") == "Bullish":
            bull_points.append("Analyst recommendation mix skews bullish.")
        elif report["recommendation_summary"].get("sentiment") == "Unknown":
            bear_points.append("Analyst recommendation data is missing, reducing confidence.")
        else:
            bear_points.append("Analyst recommendation mix is cautious.")

        if report["news_sentiment"].get("sentiment") == "Negative":
            bear_points.append("Recent headline tone is negative.")
        elif report["news_sentiment"].get("sentiment") == "Positive":
            bull_points.append("Recent headline tone is positive.")

        dte = report.get("debt_to_equity")
        if dte is None:
            bear_points.append("Debt/equity data is unavailable.")
        elif dte > 100:
            bear_points.append(f"Leverage looks elevated with debt/equity near {dte:.1f}.")

        bull = " ".join(bull_points) if bull_points else "The bullish case is weak until stronger growth, sentiment, or trend data appears."
        bear = " ".join(bear_points) if bear_points else "The main bear case is valuation and execution risk if current momentum fades."
        watch = "Watch the next earnings update, forward guidance, analyst revisions, and whether price holds above its recent moving-average trend."
        return {"bull": bull, "bear": bear, "watch": watch}

    def compute_investment_projections(self, latest_price: float, projection_ranges: Dict[str, Dict[str, float]]) -> Dict[str, Dict[str, float]]:
        projections = {}
        for term in ["6m", "12m"]:
            band = projection_ranges.get(term, {})
            if latest_price <= 0 or not band:
                projections[term] = {"low": None, "expected": None, "high": None, "return_pct": None}
            else:
                expected = band.get("expected")
                projections[term] = {
                    "low": round(1000 * band["low"] / latest_price, 2),
                    "expected": round(1000 * expected / latest_price, 2) if expected is not None else None,
                    "high": round(1000 * band["high"] / latest_price, 2),
                    "return_pct": round((expected / latest_price - 1) * 100, 2) if expected is not None else None,
                }
        return projections

    def compute_projection_ranges(self, latest_price: float, cagr: float, confidence: int) -> Dict[str, Dict[str, float]]:
        quality = max(-1.0, min(1.0, (confidence - 50) / 50))
        cagr_factor = max(-0.2, min(0.2, cagr / 100))

        def build_band(base: float, multiplier: float) -> Dict[str, float]:
            expected_delta = base + cagr_factor * multiplier + quality * 0.02
            expected = latest_price * (1 + expected_delta)
            low = latest_price * (1 - max(0.04, abs(base) * 0.6))
            high = latest_price * (1 + max(0.04, expected_delta + 0.05))
            return {"low": round(low, 2), "high": round(high, 2), "expected": round(expected, 2)}

        return {
            "3m": build_band(0.05, 0.4),
            "6m": build_band(0.09, 0.6),
            "12m": build_band(0.15, 1.0),
        }

    def backtest_confidence_scores(self, ticker: str, lookback_days: int = 365) -> Dict[str, Any]:
        """
        Backtest confidence scores against historical outcomes.
        Includes graveyard for survivorship bias, proper win definitions, baselines.
        """
        history = self.db.fetch_recent_history(ticker, limit=200)
        graveyard = self.db.fetch_graveyard(ticker)
        total_records = len(history) + len(graveyard)
        if total_records < 100:
            return {"error": f"Insufficient data for backtesting (need >=100 total records, have {total_records})", "win_rate": None, "average_return": None, "calibration": None, "baseline_win_rate": None}

        outcomes = []
        # Process active history
        for row in history:
            if row["actual_return_7d"] is not None:
                analysis_date = datetime.datetime.fromisoformat(row["analysis_date"])
                outcome_date = analysis_date + datetime.timedelta(days=7)
                current_date = datetime.datetime.now()
                if outcome_date > current_date:
                    continue  # Avoid look-ahead bias
                predicted_action = row["action"]
                actual_return = row["actual_return_7d"]
                confidence = row["confidence"]
                # Win definitions with slippage: Buy needs >1%, Sell needs <-1%, Hold stable
                if predicted_action == "Buy" and actual_return > 1:
                    win = True
                elif predicted_action == "Sell" and actual_return < -1:
                    win = True
                elif predicted_action == "Hold" and abs(actual_return) < 2.5:
                    win = True
                else:
                    win = False
                outcomes.append({"confidence": confidence, "win": win, "return": actual_return, "action": predicted_action})

        # Process graveyard (catastrophic losses)
        for row in graveyard:
            confidence = row["confidence"]
            final_return = row["final_return"] or -100  # Assume bankruptcy if not specified
            predicted_action = row["action"]
            # Graveyard always loses, except if Hold and stable
            if predicted_action == "Hold" and abs(final_return) < 2.5:
                win = True
            else:
                win = False
            outcomes.append({"confidence": confidence, "win": win, "return": final_return, "action": predicted_action})

        if not outcomes:
            return {"error": "No valid outcomes after filters", "win_rate": None, "average_return": None, "calibration": None, "baseline_win_rate": None}

        # Calculate win rate
        wins = sum(1 for o in outcomes if o["win"])
        win_rate = round((wins / len(outcomes)) * 100, 2)

        # Average return
        avg_return = round(sum(o["return"] for o in outcomes) / len(outcomes), 2)

        # Baseline: True buy-and-hold win rate (what % of periods were positive)
        market_ups = sum(1 for o in outcomes if o["return"] > 1)
        baseline_win_rate = round((market_ups / len(outcomes)) * 100, 2) if outcomes else 0

        # Calibration by decile (10-point buckets)
        buckets = {}
        buy_sell_outcomes = [o for o in outcomes if o["action"] in ["Buy", "Sell"]]
        for o in buy_sell_outcomes:
            bucket = (o["confidence"] // 10) * 10
            if bucket not in buckets:
                buckets[bucket] = []
            buckets[bucket].append(o["win"])

        calibration = {}
        for bucket in range(0, 101, 10):
            wins_list = buckets.get(bucket, [])
            if len(wins_list) >= 10:  # Require 10 samples
                calibration[f"{bucket}-{bucket+9}"] = round((sum(wins_list) / len(wins_list)) * 100, 2)
            else:
                calibration[f"{bucket}-{bucket+9}"] = "insufficient data"

        return {
            "records": len(outcomes),
            "win_rate": win_rate,
            "average_return": avg_return,
            "calibration": calibration,
            "baseline_win_rate": baseline_win_rate,
            "note": f"Backtested on {len(outcomes)} predictions (including {len(graveyard)} graveyard). Win: Buy >1%, Sell <-1%, Hold stable. Baseline: buy-and-hold win rate. Excludes look-ahead."
        }

    def generate_html_report(self, report: Dict[str, Any]) -> str:
        rows = []
        action_colors = {"Buy": "text-green-400", "Hold": "text-yellow-300", "Sell": "text-red-400"}
        action_color = action_colors.get(report["action"], "text-slate-100")
        color_mappings = {
            "positive": "text-green-300",
            "negative": "text-red-300",
            "neutral": "text-slate-200",
        }
        metrics = {
            "Current Price": f"${report['latest_price']:.2f}",
            "5Y CAGR": f"{report['cagr']}%",
            "Revenue Trend": f"{report['revenue_growth']}%",
            "Debt to Equity": report['debt_to_equity'] or "N/A",
            "Signal Score": f"{report['confidence']}/100",
            "Analyst Bullish Share": f"{report['analyst_score']:.1f}%" if report['analyst_score'] is not None else "N/A",
        }
        for label, value in metrics.items():
            value_str = str(value)
            if value_str.startswith("-"):
                color = color_mappings["negative"]
            elif value_str.replace("%", "").replace("$", "").isdigit() and float(value_str.replace("%", "").replace("$", "")) > 0:
                color = color_mappings["positive"]
            else:
                color = color_mappings["neutral"]
            rows.append(
                f"<tr class=\"border-b border-slate-700\"><td class=\"px-4 py-3 text-sm text-slate-300\">{label}</td>"
                f"<td class=\"px-4 py-3 text-sm font-semibold {color}\">{value}</td></tr>"
            )
        table_rows = "\n".join(rows)
        signal_rows = "\n".join(
            f"<tr class=\"border-b border-slate-700\"><td class=\"px-4 py-3 text-sm text-slate-200\">{html.escape(signal['name'])}</td>"
            f"<td class=\"px-4 py-3 text-sm font-semibold {'text-green-300' if signal['contribution'] > 0 else 'text-red-300' if signal['contribution'] < 0 else 'text-slate-300'}\">{signal['contribution']:+g}</td>"
            f"<td class=\"px-4 py-3 text-sm text-slate-300\">{html.escape(signal['detail'])}</td></tr>"
            for signal in report["signal_breakdown"]["signals"]
        )
        projection_rows = "\n".join(
            f"<tr class=\"border-b border-slate-700\"><td class=\"px-4 py-3 text-sm text-slate-300\">{label}</td>"
            f"<td class=\"px-4 py-3 text-sm font-semibold text-red-300\">${values['low']:.2f}</td>"
            f"<td class=\"px-4 py-3 text-sm font-semibold text-blue-300\">${values['expected']:.2f}</td>"
            f"<td class=\"px-4 py-3 text-sm font-semibold text-green-300\">${values['high']:.2f}</td>"
            f"<td class=\"px-4 py-3 text-sm text-slate-300\">{values['return_pct']:+.2f}%</td></tr>"
            for label, values in [
                ("6 months", report["investment_projections"]["6m"]),
                ("1 year", report["investment_projections"]["12m"]),
            ]
            if values["expected"] is not None
        )
        learning = report.get("learning_insights", {})
        latest_outcome = learning.get("latest_outcome") or {}
        learning_summary = (
            f"{learning.get('records', 0)} completed outcomes, {learning.get('win_rate')}% win rate, "
            f"{learning.get('average_return')}% average 7-day return."
            if learning.get("records")
            else learning.get("note", "No completed outcomes yet.")
        )
        previous = report.get("previous_run", {})
        previous_summary = (
            f"{previous['date']}: {previous['action']} at ${previous['share_price']:.2f}, target ${previous['target']:.2f}, "
            f"7-day outcome {previous['outcome'] or 'pending'}."
            if previous.get("available")
            else "No previous run found for this ticker."
        )
        latest_outcome_summary = (
            f"Latest closed call: {latest_outcome.get('date')} {latest_outcome.get('action')} returned {latest_outcome.get('return_7d')}% ({latest_outcome.get('outcome')})."
            if latest_outcome
            else "No closed call yet."
        )
        escaped_reasoning = html.escape(report["reasoning"])
        escaped_bull = html.escape(report["thesis"]["bull"])
        escaped_bear = html.escape(report["thesis"]["bear"])
        escaped_watch = html.escape(report["thesis"]["watch"])
        escaped_learning_note = html.escape(learning.get("note", ""))
        generated_at = datetime.datetime.now().strftime("%Y-%m-%d %H:%M")
        risk = report.get("risk_metrics", {})
        growth = report.get("growth_journey", {})
        revenue_points = growth.get("revenue", [])
        max_revenue = max((abs(point["value"]) for point in revenue_points), default=0)
        growth_rows = "\n".join(
            f"<div class=\"grid grid-cols-[5.5rem_1fr_6.5rem] items-center gap-3 text-sm\">"
            f"<span class=\"text-slate-400\">{html.escape(point['date'])}</span>"
            f"<div class=\"h-3 rounded bg-slate-900\"><div class=\"h-3 rounded bg-blue-400\" style=\"width: {max(4, min(100, abs(point['value']) / max_revenue * 100)) if max_revenue else 0}%\"></div></div>"
            f"<span class=\"text-right font-mono text-slate-200\">{self.format_compact_money(point['value'])}</span>"
            f"</div>"
            for point in revenue_points
        ) or "<p class=\"text-sm text-slate-400\">No revenue points available from yfinance or SEC EDGAR.</p>"
        sec = report.get("sec_snapshot", {})
        sec_summary = (
            f"SEC EDGAR CIK {sec.get('cik')} for {html.escape(sec.get('entity', report['ticker']))}."
            if sec.get("available")
            else f"SEC EDGAR unavailable: {html.escape(str(sec.get('reason', 'unknown')))}."
        )
        news_items = report.get("news_sentiment", {}).get("items", [])
        news_rows = "\n".join(
            f"<li class=\"rounded-lg bg-slate-900 p-3\">"
            f"<div class=\"flex flex-col gap-1 md:flex-row md:items-start md:justify-between\">"
            f"<a class=\"font-medium text-blue-300 hover:text-blue-200\" href=\"{html.escape(item.get('url') or '#')}\" target=\"_blank\" rel=\"noreferrer\">{html.escape(item['title'])}</a>"
            f"<span class=\"shrink-0 text-xs {'text-green-300' if item['impact'] > 0 else 'text-red-300' if item['impact'] < 0 else 'text-slate-400'}\">impact {item['impact']:+d}</span>"
            f"</div>"
            f"<p class=\"mt-1 text-xs text-slate-400\">{html.escape(item['publisher'])} | {html.escape(item['published_at'])}</p>"
            f"</li>"
            for item in news_items
        ) or "<li class=\"rounded-lg bg-slate-900 p-3 text-sm text-slate-400\">No recent Yahoo Finance headlines were returned for this ticker.</li>"
        macro_rows = "\n".join(
            f"<div class=\"rounded-lg bg-slate-900 p-3\"><p class=\"text-xs uppercase text-slate-400\">{html.escape(item['label'])}</p><p class=\"text-lg font-semibold text-slate-100\">{item['value']}</p><p class=\"text-xs text-slate-500\">{item['date']}</p></div>"
            for item in report.get("macro_context", {}).get("observations", [])
        ) or "<p class=\"text-sm text-slate-400\">FRED macro data unavailable.</p>"
        daily_volume = report.get("daily_volume", {})
        volume_days = daily_volume.get("days", [])
        max_daily_volume = max((day["volume"] for day in volume_days), default=0)
        volume_rows = "\n".join(
            f"<tr class=\"border-b border-slate-700\">"
            f"<td class=\"px-4 py-3 text-sm text-slate-300\">{html.escape(day['date'])}</td>"
            f"<td class=\"px-4 py-3 text-sm font-mono text-slate-100\">{self.format_compact_number(day['volume'])}</td>"
            f"<td class=\"px-4 py-3 text-sm text-slate-300\">{('$' + format(day['close'], '.2f')) if day.get('close') is not None else 'N/A'}</td>"
            f"<td class=\"px-4 py-3\"><div class=\"h-2 rounded bg-slate-950\"><div class=\"h-2 rounded bg-cyan-400\" style=\"width: {max(4, min(100, day['volume'] / max_daily_volume * 100)) if max_daily_volume else 0}%\"></div></div></td>"
            f"<td class=\"px-4 py-3 text-sm {'text-green-300' if day.get('vs_average') and day['vs_average'] >= 1.2 else 'text-red-300' if day.get('vs_average') and day['vs_average'] <= 0.8 else 'text-slate-300'}\">{str(day.get('vs_average')) + 'x' if day.get('vs_average') is not None else 'N/A'}</td>"
            f"</tr>"
            for day in volume_days[-20:]
        ) or "<tr><td class=\"px-4 py-3 text-sm text-slate-400\" colspan=\"5\">No daily volume data available.</td></tr>"
        highest_volume_day = daily_volume.get("highest_volume_day") or {}
        volume_summary = (
            f"Latest daily volume {self.format_compact_number(daily_volume['latest_volume'])}, "
            f"{daily_volume['latest_vs_average']}x the recent average of {self.format_compact_number(daily_volume['average_volume'])}."
            if daily_volume.get("latest_volume") and daily_volume.get("average_volume")
            else "Daily volume summary unavailable."
        )
        high_volume_summary = (
            f"Highest recent volume: {self.format_compact_number(highest_volume_day['volume'])} on {highest_volume_day['date']}."
            if highest_volume_day
            else "Highest-volume day unavailable."
        )

        discrepancy_detail_row = ""
        if report.get("data_quality") and report["data_quality"].get("discrepancy_detail"):
            discrepancy_detail_row = (
                f"<tr class=\"border-b border-slate-700\">"
                f"<td class=\"px-4 py-3 text-sm text-slate-300\">Discrepancy Detail</td>"
                f"<td class=\"px-4 py-3 text-sm font-semibold text-red-300\">{html.escape(report['data_quality'].get('discrepancy_detail', ''))}</td>"
                f"</tr>"
            )

        return f"""<!DOCTYPE html>
<html lang=\"en\">
<head>
  <meta charset=\"UTF-8\">
  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0\">
  <title>{report['ticker']} Alpha-Agent Pro</title>
  <script src=\"https://cdn.tailwindcss.com\"></script>
</head>
<body class=\"bg-slate-950 text-slate-100 min-h-screen p-6\">
  <div class=\"max-w-6xl mx-auto\">
    <div class=\"p-6 bg-slate-900 text-white rounded-xl shadow-xl border border-slate-700\">
      <div class=\"border-b border-slate-700 pb-3 mb-4\">
        <div class=\"mb-3\">
          <a class=\"inline-flex items-center rounded-lg border border-slate-700 px-3 py-2 text-sm font-semibold text-blue-300 hover:bg-slate-800\" href=\"/\">Back to Main Page</a>
        </div>
        <h1 class=\"text-2xl font-bold text-blue-400\">{report['ticker']} Analysis</h1>
        <p class=\"text-xs text-slate-400 mt-1\">Generated {generated_at}. Educational research only; not financial advice.</p>
      </div>
      <div class=\"grid grid-cols-1 md:grid-cols-4 gap-4 mb-6\">
        <div class=\"p-3 bg-slate-800 rounded\"> <p class=\"text-xs text-slate-400 uppercase\">Current Price</p> <p class=\"text-xl font-mono\">${report['latest_price']:.2f}</p> </div>
        <div class=\"p-3 bg-slate-800 rounded\"> <p class=\"text-xs text-slate-400 uppercase\">5Y CAGR</p> <p class=\"text-xl font-mono\">{report['cagr']}%</p> </div>
        <div class=\"p-3 bg-slate-800 rounded\"> <p class=\"text-xs text-slate-400 uppercase\">Recommendation</p> <p class=\"text-xl font-bold {action_color}\">{report['action']}</p> </div>
        <div class=\"p-3 bg-slate-800 rounded\"> <p class=\"text-xs text-slate-400 uppercase\">1Y Target</p> <p class=\"text-xl font-mono\">${report['target']:.2f}</p> </div>
      </div>
      <div class=\"mb-6 p-4 bg-slate-800 rounded-xl border border-slate-700\">
        <h2 class=\"text-lg font-semibold text-slate-100 mb-2\">Investment Thesis</h2>
        <p class=\"text-slate-300 mb-2\"><strong class=\"text-green-300\">Bull case:</strong> {escaped_bull}</p>
        <p class=\"text-slate-300 mb-2\"><strong class=\"text-red-300\">Bear case:</strong> {escaped_bear}</p>
        <p class=\"text-slate-300\"><strong class=\"text-blue-300\">Watch:</strong> {escaped_watch}</p>
      </div>
      <div class=\"grid grid-cols-1 lg:grid-cols-2 gap-4\">
        <div class=\"p-4 bg-slate-800 rounded-xl border border-slate-700\">
          <h2 class=\"text-lg font-semibold text-slate-100 mb-2\">Growth Journey</h2>
          <div class=\"space-y-3 rounded-lg bg-slate-950 p-4\">
            {growth_rows}
            <p class=\"text-xs text-slate-400\">Source: {html.escape(growth.get('source', 'Unknown'))}. {sec_summary}</p>
          </div>
        </div>
        <div class=\"p-4 bg-slate-800 rounded-xl border border-slate-700\">
          <h2 class=\"text-lg font-semibold text-slate-100 mb-2\">Data Quality</h2>
          <div class=\"overflow-hidden rounded-lg\">
            <table class=\"min-w-full divide-y divide-slate-700\">
              <tbody class=\"bg-slate-900\">
                <tr class=\"border-b border-slate-700\"><td class=\"px-4 py-3 text-sm text-slate-300\">Sources Used</td><td class=\"px-4 py-3 text-sm font-semibold text-slate-200\">{', '.join(report['data_quality']['sources_used'])}</td></tr>
                <tr class=\"border-b border-slate-700\"><td class=\"px-4 py-3 text-sm text-slate-300\">Data Freshness</td><td class=\"px-4 py-3 text-sm font-semibold {'text-green-300' if report['data_quality']['freshness_hours'] <= 1 else 'text-yellow-300' if report['data_quality']['freshness_hours'] <= 24 else 'text-red-300'}\">{report['data_quality']['freshness_hours']} hours</td></tr>
                <tr class=\"border-b border-slate-700\"><td class=\"px-4 py-3 text-sm text-slate-300\">Reliability Score</td><td class=\"px-4 py-3 text-sm font-semibold {'text-green-300' if report['data_quality']['reliability_score'] >= 8 else 'text-yellow-300' if report['data_quality']['reliability_score'] >= 5 else 'text-red-300'}\">{report['data_quality']['reliability_score']}/10</td></tr>
                <tr class=\"border-b border-slate-700\"><td class=\"px-4 py-3 text-sm text-slate-300\">Discrepancy Flag</td><td class=\"px-4 py-3 text-sm font-semibold {'text-red-300' if report['data_quality']['discrepancy_flag'] else 'text-green-300'}\">{'Yes' if report['data_quality']['discrepancy_flag'] else 'No'}</td></tr>
                {discrepancy_detail_row}
              </tbody>
            </table>
          </div>
        </div>
      </div>
      <div class=\"mt-6 grid grid-cols-1 lg:grid-cols-2 gap-4\">
        <div class=\"p-4 bg-slate-800 rounded-xl border border-slate-700\">
          <h2 class=\"text-lg font-semibold text-slate-100 mb-2\">Why This Rating</h2>
          <p class=\"text-slate-300 text-sm leading-6\">{escaped_reasoning}</p>
        </div>
        <div class=\"p-4 bg-slate-800 rounded-xl border border-slate-700\">
          <h2 class=\"text-lg font-semibold text-slate-100 mb-2\">Accountability</h2>
          <p class=\"text-slate-300 mb-2\">{html.escape(learning_summary)}</p>
          <p class=\"text-slate-300 mb-2\">{html.escape(latest_outcome_summary)}</p>
          <p class=\"text-slate-400 text-sm\">{escaped_learning_note}</p>
        </div>
      </div>
      <div class=\"mt-6 p-4 bg-slate-800 rounded-xl border border-slate-700\">
        <h2 class=\"text-lg font-semibold text-slate-100 mb-3\">Signal Breakdown</h2>
        <div class=\"overflow-x-auto rounded-lg\">
          <table class=\"min-w-full divide-y divide-slate-700\">
            <thead class=\"bg-slate-900\"><tr><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Signal</th><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Impact</th><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Why it matters</th></tr></thead>
            <tbody class=\"bg-slate-900\">{signal_rows}</tbody>
          </table>
        </div>
      </div>
      <div class=\"mt-6 grid grid-cols-1 lg:grid-cols-3 gap-4\">
        <div class=\"p-4 bg-slate-800 rounded-xl border border-slate-700\">
          <h2 class=\"text-lg font-semibold text-slate-100 mb-2\">Sentiment</h2>
          <p class=\"text-slate-300 mb-2\"><strong>News:</strong> {report['news_sentiment']['sentiment']}</p>
          <p class=\"text-slate-300 mb-2\"><strong>Analyst:</strong> {report['recommendation_summary']['sentiment']}</p>
          <p class=\"text-slate-300 text-sm\">News window: {html.escape(report['news_sentiment'].get('window', 'recent'))}; {report['news_sentiment'].get('headline_count', 0)} headlines scored from {html.escape(report['news_sentiment'].get('source', 'news feed'))}.</p>
        </div>
        <div class=\"p-4 bg-slate-800 rounded-xl border border-slate-700\">
          <h2 class=\"text-lg font-semibold text-slate-100 mb-2\">Trend</h2>
          <p class=\"text-slate-300 mb-2\"><strong>Direction:</strong> {report['trend_metrics']['direction']}</p>
          <p class=\"text-slate-300 mb-2\"><strong>Momentum:</strong> {report['trend_metrics']['momentum']}</p>
          <p class=\"text-slate-300 mb-2\"><strong>Volume spike:</strong> {report['trend_metrics']['volume_spike'] or 'N/A'}x</p>
        </div>
        <div class=\"p-4 bg-slate-800 rounded-xl border border-slate-700\">
          <h2 class=\"text-lg font-semibold text-slate-100 mb-2\">Market Metrics</h2>
          <p class=\"text-slate-300 mb-2\"><strong>Avg volume:</strong> {report['trend_metrics']['avg_volume'] or 'N/A'}</p>
          <p class=\"text-slate-300 mb-2\"><strong>Close vs 50wk:</strong> {report['trend_metrics']['close_vs_50wk'] or 'N/A'}</p>
          <p class=\"text-slate-300 text-sm\">Analyst ratios: Buy {report['recommendation_summary']['buy'] or 'N/A'}, Hold {report['recommendation_summary']['hold'] or 'N/A'}, Sell {report['recommendation_summary']['sell'] or 'N/A'}</p>
        </div>
      </div>
      <div class=\"mt-6 p-4 bg-slate-800 rounded-xl border border-slate-700\">
        <h2 class=\"text-lg font-semibold text-slate-100 mb-3\">Recent News That May Matter</h2>
        <ul class=\"space-y-3\">{news_rows}</ul>
      </div>
      <div class=\"mt-6 p-4 bg-slate-800 rounded-xl border border-slate-700\">
        <h2 class=\"text-lg font-semibold text-slate-100 mb-3\">Daily Trading Volume</h2>
        <div class=\"grid grid-cols-1 md:grid-cols-3 gap-3 mb-4\">
          <div class=\"rounded-lg bg-slate-900 p-3\"><p class=\"text-xs uppercase text-slate-400\">Latest Volume</p><p class=\"text-lg font-semibold text-slate-100\">{self.format_compact_number(daily_volume['latest_volume']) if daily_volume.get('latest_volume') else 'N/A'}</p></div>
          <div class=\"rounded-lg bg-slate-900 p-3\"><p class=\"text-xs uppercase text-slate-400\">Avg Daily Volume</p><p class=\"text-lg font-semibold text-slate-100\">{self.format_compact_number(daily_volume['average_volume']) if daily_volume.get('average_volume') else 'N/A'}</p></div>
          <div class=\"rounded-lg bg-slate-900 p-3\"><p class=\"text-xs uppercase text-slate-400\">Latest vs Avg</p><p class=\"text-lg font-semibold text-slate-100\">{str(daily_volume.get('latest_vs_average')) + 'x' if daily_volume.get('latest_vs_average') is not None else 'N/A'}</p></div>
        </div>
        <p class=\"mb-3 text-sm text-slate-400\">{html.escape(volume_summary)} {html.escape(high_volume_summary)}</p>
        <div class=\"overflow-x-auto rounded-lg\">
          <table class=\"min-w-full divide-y divide-slate-700\">
            <thead class=\"bg-slate-900\"><tr><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Date</th><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Volume</th><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Close</th><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Relative Bar</th><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Vs Avg</th></tr></thead>
            <tbody class=\"bg-slate-900\">{volume_rows}</tbody>
          </table>
        </div>
        <p class=\"mt-3 text-xs text-slate-400\">Source: {html.escape(daily_volume.get('source', 'daily candles'))}. Showing up to the latest 20 trading days from the recent 3-month daily history.</p>
      </div>
      <div class=\"mt-6 p-4 bg-slate-800 rounded-xl border border-slate-700\">
        <h2 class=\"text-lg font-semibold text-slate-100 mb-3\">Risk Context</h2>
        <div class=\"grid grid-cols-1 md:grid-cols-4 gap-3\">
          <div class=\"rounded-lg bg-slate-900 p-3\"><p class=\"text-xs uppercase text-slate-400\">Annualized Volatility</p><p class=\"text-lg font-semibold text-slate-100\">{str(risk.get('annualized_volatility')) + '%' if risk.get('annualized_volatility') is not None else 'N/A'}</p></div>
          <div class=\"rounded-lg bg-slate-900 p-3\"><p class=\"text-xs uppercase text-slate-400\">Max Drawdown</p><p class=\"text-lg font-semibold text-red-300\">{str(risk.get('max_drawdown')) + '%' if risk.get('max_drawdown') is not None else 'N/A'}</p></div>
          <div class=\"rounded-lg bg-slate-900 p-3\"><p class=\"text-xs uppercase text-slate-400\">1Y Return</p><p class=\"text-lg font-semibold text-slate-100\">{str(risk.get('one_year_return')) + '%' if risk.get('one_year_return') is not None else 'N/A'}</p></div>
          <div class=\"rounded-lg bg-slate-900 p-3\"><p class=\"text-xs uppercase text-slate-400\">From 52W High</p><p class=\"text-lg font-semibold text-slate-100\">{str(risk.get('distance_from_high')) + '%' if risk.get('distance_from_high') is not None else 'N/A'}</p></div>
        </div>
      </div>
      <div class=\"mt-6 p-4 bg-slate-800 rounded-xl border border-slate-700\">
        <h2 class=\"text-lg font-semibold text-slate-100 mb-3\">Macro Backdrop</h2>
        <div class=\"grid grid-cols-1 md:grid-cols-5 gap-3\">{macro_rows}</div>
        <p class=\"mt-3 text-xs text-slate-400\">Source: {html.escape(report.get('macro_context', {}).get('note', 'FRED'))}</p>
      </div>
      <div class=\"mt-6 p-4 bg-slate-800 rounded-xl border border-slate-700\">
        <h2 class=\"text-lg font-semibold text-slate-100 mb-3\">Action Card</h2>
        <p class=\"text-slate-300 mb-2\">Entry Range: <span class=\"text-slate-100 font-semibold\">${report['entry']:.2f}</span></p>
        <p class=\"text-slate-300 mb-2\">Exit Range: <span class=\"text-slate-100 font-semibold\">${report['exit']:.2f}</span></p>
        <p class=\"text-slate-300 mb-2\">3M Range: <span class=\"text-slate-100 font-semibold\">${report['projection_ranges']['3m']['low']:.2f} - ${report['projection_ranges']['3m']['high']:.2f}</span></p>
        <p class=\"text-slate-300 mb-2\">6M Range: <span class=\"text-slate-100 font-semibold\">${report['projection_ranges']['6m']['low']:.2f} - ${report['projection_ranges']['6m']['high']:.2f}</span></p>
        <p class=\"text-slate-300 mb-2\">12M Range: <span class=\"text-slate-100 font-semibold\">${report['projection_ranges']['12m']['low']:.2f} - ${report['projection_ranges']['12m']['high']:.2f}</span></p>
        <p class=\"text-slate-300 mb-2\">Previous Run: <span class=\"text-slate-100 font-semibold\">{html.escape(previous_summary)}</span></p>
        <p class=\"text-slate-300\">Signal Note: Ranges are illustrative scenarios based on current price, historical CAGR, and signal score. Fees, taxes, dividends, and slippage are excluded.</p>
      </div>
      <div class=\"mt-6 p-4 bg-slate-800 rounded-xl border border-slate-700\">
        <h2 class=\"text-lg font-semibold text-slate-100 mb-3\">If You Invest $1,000 Today</h2>
        <div class=\"overflow-x-auto rounded-lg\">
          <table class=\"min-w-full divide-y divide-slate-700\">
            <thead class=\"bg-slate-900\"><tr><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Horizon</th><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Downside</th><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Base</th><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Upside</th><th class=\"px-4 py-3 text-left text-xs uppercase text-slate-400\">Base Return</th></tr></thead>
            <tbody class=\"bg-slate-900\">{projection_rows}</tbody>
          </table>
        </div>
        <p class=\"mt-3 text-sm text-slate-400\">This is a scenario calculator, not a forecast. It answers what $1,000 would become if the displayed scenario prices occurred.</p>
      </div>
      <div class=\"mt-6 p-4 bg-slate-950 rounded-xl border border-slate-700\">
        <h2 class=\"text-sm font-semibold uppercase text-slate-400 mb-2\">Risk Disclaimer</h2>
        <p class=\"text-sm text-slate-400\">This report is generated from public data and heuristic scoring. It may be stale, incomplete, or wrong. Do your own research or consult a licensed financial advisor before investing.</p>
      </div>
    </div>
  </div>
</body>
</html>"""

    def store_report(self, ticker: str, report: Dict[str, Any]) -> None:
        self.db.insert_report(ticker, report["analysis_date"], report)

    def update_past_outcomes(self, ticker: str) -> None:
        pending = self.db.fetch_pending_outcomes(ticker)
        if not pending:
            return

        ticker_obj = yf.Ticker(ticker)
        end_date = datetime.date.today() + datetime.timedelta(days=8)
        history = ticker_obj.history(start="2000-01-01", end=end_date.isoformat())
        history.index = pd.to_datetime(history.index)
        for row in pending:
            analysis_date = datetime.datetime.fromisoformat(row["analysis_date"]).date()
            if analysis_date + datetime.timedelta(days=7) >= datetime.date.today():
                continue
            target_date = analysis_date + datetime.timedelta(days=7)
            candidates = history.loc[history.index.date >= target_date]
            if candidates.empty:
                continue
            future_price = float(candidates["Close"].iloc[0])
            actual_return = (future_price - row["share_price"]) / row["share_price"] * 100
            if actual_return <= -50:  # Catastrophic loss threshold
                self.db.insert_graveyard(
                    ticker, row["analysis_date"], row["action"],
                    row["confidence"], "Loss", round(actual_return, 2),
                    "Delisting/bankruptcy/>50% loss"
                )
            else:
                # Align with backtest: Buy >1%, Sell <-1%, Hold stable
                if row["action"] == "Buy" and actual_return > 1:
                    outcome = "Win"
                elif row["action"] == "Sell" and actual_return < -1:
                    outcome = "Win"
                elif row["action"] == "Hold" and abs(actual_return) < 2.5:
                    outcome = "Win"
                else:
                    outcome = "Loss"
                self.db.update_outcome(row["id"], round(actual_return, 2), outcome)

    def build_learning_insights(self, ticker: str) -> Dict[str, Any]:
        history = self.db.fetch_recent_history(ticker, limit=100)
        if not history:
            return {
                "accuracy": None,
                "win_rate": None,
                "records": 0,
                "average_return": None,
                "best_return": None,
                "worst_return": None,
                "latest_outcome": None,
                "note": "No completed 7-day outcomes yet. Learning claims are not calibrated until enough outcomes accumulate.",
            }

        wins = sum(1 for row in history if row["outcome"] == "Win")
        win_rate = wins / len(history) * 100
        returns = [row["actual_return_7d"] for row in history if row["actual_return_7d"] is not None]
        average_return = sum(returns) / len(returns) if returns else None
        latest = history[0]
        return {
            "accuracy": round(win_rate, 2),
            "win_rate": round(win_rate, 2),
            "records": len(history),
            "average_return": round(average_return, 2) if average_return is not None else None,
            "best_return": round(max(returns), 2) if returns else None,
            "worst_return": round(min(returns), 2) if returns else None,
            "latest_outcome": {
                "date": latest["analysis_date"],
                "action": latest["action"],
                "return_7d": latest["actual_return_7d"],
                "outcome": latest["outcome"],
            },
            "note": "This is an accountability log, not a trained model calibration yet.",
        }

    def build_previous_run(self, ticker: str) -> Dict[str, Any]:
        recent = self.db.fetch_recent_reports(ticker, limit=1)
        if not recent:
            return {"available": False}
        row = recent[0]
        return {
            "available": True,
            "date": row["analysis_date"],
            "action": row["action"],
            "target": row["target"],
            "share_price": row["share_price"],
            "confidence": row["confidence"],
            "outcome": row["outcome"],
            "actual_return_7d": row["actual_return_7d"],
        }

    def run_ticker(self, ticker: str, output_html: bool = True) -> Dict[str, Any]:
        self.update_past_outcomes(ticker)
        report = self.analyze_ticker(ticker)
        report["learning_insights"] = self.build_learning_insights(ticker)
        report["previous_run"] = self.build_previous_run(ticker)
        self.store_report(ticker, report)
        filename = f"agent_report_{ticker.upper()}.html"
        if output_html:
            html = self.generate_html_report(report)
            with open(filename, "w", encoding="utf-8") as f:
                f.write(html)
        report["report_filename"] = filename
        print(f"Saved report: {filename}")
        return report

    def run_multiple(self, tickers: List[str]) -> List[Dict[str, Any]]:
        results: List[Dict[str, Any]] = []
        for ticker in tickers:
            try:
                report = self.run_ticker(ticker)
                results.append(
                    {
                        "ticker": ticker,
                        "status": "ok",
                        "report": report["report_filename"],
                        "summary": {
                            "action": report["action"],
                            "latest_price": report["latest_price"],
                            "cagr": report["cagr"],
                            "confidence": report["confidence"],
                            "news_sentiment": report["news_sentiment"]["sentiment"],
                            "news_count": report["news_sentiment"]["headline_count"],
                            "growth_source": report["growth_journey"]["source"],
                            "macro_points": len(report.get("macro_context", {}).get("observations", [])),
                            "latest_daily_volume": report.get("daily_volume", {}).get("latest_volume"),
                            "latest_volume_vs_average": report.get("daily_volume", {}).get("latest_vs_average"),
                            "analyst_sentiment": report["recommendation_summary"]["sentiment"],
                            "direction": report["trend_metrics"]["direction"],
                            "momentum": report["trend_metrics"]["momentum"],
                            "three_month": report["projection_ranges"]["3m"],
                            "six_month": report["projection_ranges"]["6m"],
                            "twelve_month": report["projection_ranges"]["12m"],
                            "investment_projection": report["investment_projections"],
                            "learning": report.get("learning_insights", {}),
                        },
                    }
                )
            except Exception as exc:
                results.append({"ticker": ticker, "status": "error", "report": "", "error": str(exc)})
        return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Alpha-Agent Pro: daily learning financial analysis agent")
    parser.add_argument("--tickers", required=True, help="Comma-separated ticker symbols")
    parser.add_argument("--daily", action="store_true", help="Update outcomes and analyze tickers in daily mode")
    parser.add_argument("--report-only", action="store_true", help="Generate HTML only from the latest run without updating history")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    tickers = [symbol.strip().upper() for symbol in args.tickers.split(",") if symbol.strip()]
    agent = StockAgent()
    if args.daily:
        print("Running daily update for:", tickers)
        agent.run_multiple(tickers)
    elif args.report_only:
        print("Report-only mode is not yet supported. Use --daily to run the agent.")
    else:
        agent.run_multiple(tickers)
