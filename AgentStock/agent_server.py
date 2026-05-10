import json
import os
import glob
from typing import Any, Dict, List

from flask import Flask, redirect, render_template, request, send_from_directory, url_for

from alpha_agent import StockAgent

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "tickers.json")

app = Flask(__name__, template_folder="templates")
agent = StockAgent()


def load_config() -> Dict[str, Any]:
    if os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, "r", encoding="utf-8") as handle:
            return json.load(handle)
    return {"tickers": ["MSFT"]}


def save_config(config: Dict[str, Any]) -> None:
    with open(CONFIG_PATH, "w", encoding="utf-8") as handle:
        json.dump(config, handle, indent=2)


def clear_ticker_data() -> int:
    save_config({"tickers": []})
    agent.db.clear_reports()
    deleted_reports = 0
    for report_path in glob.glob(os.path.join(BASE_DIR, "agent_report_*.html")):
        try:
            os.remove(report_path)
            deleted_reports += 1
        except OSError:
            continue
    return deleted_reports


@app.route("/", methods=["GET", "POST"])
def index():
    config = load_config()
    tickers = ",".join(config.get("tickers", []))
    results: List[Dict[str, Any]] = []
    message = ""

    if request.method == "POST":
        tickers = request.form.get("tickers", "")
        parsed = [ticker.strip().upper() for ticker in tickers.split(",") if ticker.strip()]
        save_config({"tickers": parsed})
        results = agent.run_multiple(parsed)
        message = "Agent run completed. Check report files and history database."

    return render_template("index.html", tickers=tickers, results=results, message=message)


@app.route("/clear", methods=["POST"])
def clear():
    deleted_reports = clear_ticker_data()
    return render_template(
        "index.html",
        tickers="",
        results=[],
        message=f"Cleared saved tickers, history rows, and {deleted_reports} generated report file(s).",
    )


@app.route("/reports/<path:filename>")
def serve_report(filename: str):
    return send_from_directory(BASE_DIR, filename)


@app.route("/api/run", methods=["POST"])
def api_run():
    payload = request.get_json(force=True, silent=True) or {}
    tickers = payload.get("tickers") or []
    if isinstance(tickers, str):
        tickers = [ticker.strip().upper() for ticker in tickers.split(",") if ticker.strip()]
    elif isinstance(tickers, list):
        tickers = [str(ticker).strip().upper() for ticker in tickers if str(ticker).strip()]

    save_config({"tickers": tickers})
    results = agent.run_multiple(tickers)
    return {"status": "ok", "tickers": tickers, "results": results}


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080, debug=True)
