"""FinSight data pipeline.

Fetches ~2y of daily OHLCV for every S&P 500 constituent (plus a curated
ETF universe from etfs.csv) from the Yahoo Finance v8 chart endpoint,
computes technical indicators (SMA 20/50/200, RSI-14 Wilder, MACD 12/26/9,
52w range, relative strength vs SPY), pulls fundamentals (trailing/forward
P/E, dividend yield, profit margin, ROE, revenue growth) via the Yahoo
quoteSummary crumb flow, applies the "oversold now / strong long term"
screener (with a P/E gate for stocks), and writes data.json for the site.

Usage:  py fetch_data.py [--workers N] [--no-cache] [--live] [--min-ok N]
"""
import csv
import json
import os
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests

BASE = os.path.dirname(os.path.abspath(__file__))
RAW_DIR = os.path.join(BASE, "data", "raw")
FUND_DIR = os.path.join(BASE, "data", "fund")
NEWS_DIR = os.path.join(BASE, "data", "news")
os.makedirs(RAW_DIR, exist_ok=True)
os.makedirs(FUND_DIR, exist_ok=True)
os.makedirs(NEWS_DIR, exist_ok=True)

ET = ZoneInfo("America/New_York")
UA = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    )
}
SESSION = requests.Session()

CANDLE_BARS = 130          # trading days kept for chart rendering
RSI_MAX = 38.0             # oversold: RSI(14) at/below this
DD_MIN = -0.30             # long-term strength: no more than 30% off 52w high
PE_MAX = 60.0              # long-term strength (stocks only): 0 < trailing P/E <= this
CACHE_MAX_AGE_H = 20.0     # re-fetch cached charts/fundamentals older than this (hours)

INDICES = {  # market-pulse tickers -> display names
    "SPY": "S&P 500 ETF",
    "QQQ": "Nasdaq 100 ETF",
    "^GSPC": "S&P 500",
    "^VIX": "CBOE VIX",
}


# ---------------------------------------------------------------- fetch ----
def yahoo_symbol(sym: str) -> str:
    return sym.strip().replace(".", "-")


def _cache_fresh(path: str) -> bool:
    """True if the cache file was modified within CACHE_MAX_AGE_H hours."""
    try:
        return (time.time() - os.path.getmtime(path)) < CACHE_MAX_AGE_H * 3600
    except OSError:
        return False


def fetch_chart(sym: str, retries: int = 4):
    ysym = yahoo_symbol(sym)
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ysym}?range=2y&interval=1d"
    cache = os.path.join(RAW_DIR, ysym.replace("^", "_") + ".json")
    # --live bypasses the raw chart cache (used by the CI intraday runs so the
    # latest price is always fresh); fundamentals/news stay cache-friendly.
    if os.path.exists(cache) and _cache_fresh(cache) and "--no-cache" not in sys.argv and "--live" not in sys.argv:
        try:
            with open(cache, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    last_err = None
    for attempt in range(retries):
        try:
            r = SESSION.get(url, headers=UA, timeout=25)
            if r.status_code == 200:
                j = r.json()
                result = j.get("chart", {}).get("result")
                if result:
                    with open(cache, "w", encoding="utf-8") as f:
                        json.dump(result[0], f)
                    return result[0]
                last_err = str(j.get("chart", {}).get("error"))
            elif r.status_code in (429, 999):
                last_err = f"HTTP {r.status_code}"
                time.sleep(4 * (attempt + 1) + random.random() * 2)
            else:
                last_err = f"HTTP {r.status_code}"
                time.sleep(1.0 * (attempt + 1))
        except Exception as e:  # noqa: BLE001
            last_err = repr(e)
            time.sleep(1.5 * (attempt + 1))
    print(f"  FAIL {sym}: {last_err}", flush=True)
    return None


# --------------------------------------------------------- fundamentals ----
CRUMB_LOCK = threading.Lock()
_crumb = {"value": None}


def get_crumb(force: bool = False):
    """Yahoo cookie + crumb handshake required by the quoteSummary endpoint."""
    with CRUMB_LOCK:
        if _crumb["value"] and not force:
            return _crumb["value"]
        try:
            SESSION.get("https://fc.yahoo.com", headers=UA, timeout=15)  # 404 is fine: sets cookies
            r = SESSION.get(
                "https://query1.finance.yahoo.com/v1/test/getcrumb",
                headers=UA,
                timeout=15,
            )
            if r.status_code == 200 and r.text and "<" not in r.text:
                _crumb["value"] = r.text.strip()
                return _crumb["value"]
        except Exception:  # noqa: BLE001
            pass
        return None


def _raw_num(mod: dict, key: str):
    v = mod.get(key)
    if isinstance(v, dict):  # yahoo wraps scalars as {"raw": x, "fmt": "..."}
        v = v.get("raw")
    return float(v) if isinstance(v, (int, float)) else None


def parse_fundamentals(res: dict) -> dict:
    sd = res.get("summaryDetail") or {}
    ks = res.get("defaultKeyStatistics") or {}
    fd = res.get("financialData") or {}
    margin = _raw_num(ks, "profitMargins")
    if margin is None:
        margin = _raw_num(fd, "profitMargins")
    return {
        "pe": _raw_num(sd, "trailingPE"),
        "fpe": _raw_num(sd, "forwardPE"),
        "div_yield": _raw_num(sd, "dividendYield"),  # fraction; *100 at record time
        "margin": margin,
        "roe": _raw_num(fd, "returnOnEquity"),
        "rev_growth": _raw_num(fd, "revenueGrowth"),
    }


def fetch_fundamentals(sym: str, retries: int = 3):
    ysym = yahoo_symbol(sym)
    cache = os.path.join(FUND_DIR, ysym.replace("^", "_") + ".json")
    if os.path.exists(cache) and _cache_fresh(cache) and "--no-cache" not in sys.argv:
        try:
            with open(cache, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    crumb = get_crumb()
    if not crumb:
        return None
    url = (
        "https://query1.finance.yahoo.com/v10/finance/quoteSummary/"
        f"{ysym}?modules=summaryDetail,defaultKeyStatistics,financialData"
        f"&crumb={crumb}"
    )
    last_err = None
    for attempt in range(retries):
        try:
            r = SESSION.get(url, headers=UA, timeout=20)
            if r.status_code == 200:
                result = r.json().get("quoteSummary", {}).get("result")
                if result:
                    data = parse_fundamentals(result[0])
                    with open(cache, "w", encoding="utf-8") as f:
                        json.dump(data, f)
                    return data
                last_err = "empty result"
            elif r.status_code == 401:
                last_err = "HTTP 401"
                crumb = get_crumb(force=True) or crumb
            else:
                last_err = f"HTTP {r.status_code}"
                time.sleep(1.0 * (attempt + 1))
        except Exception as e:  # noqa: BLE001
            last_err = repr(e)
            time.sleep(1.0 * (attempt + 1))
    print(f"  FUND FAIL {sym}: {last_err}", flush=True)
    return None


def fetch_news(sym: str, retries: int = 2):
    """Latest headlines via Yahoo's open search API. Daily-dated cache; never fatal."""
    ysym = yahoo_symbol(sym)
    cache = os.path.join(NEWS_DIR, ysym.replace("^", "_") + ".json")
    today = datetime.now(ET).strftime("%Y-%m-%d")
    if os.path.exists(cache) and "--no-cache" not in sys.argv:
        try:
            with open(cache, "r", encoding="utf-8") as f:
                cached = json.load(f)
            if cached.get("d") == today:
                return cached.get("items") or []
        except Exception:
            pass
    url = "https://query1.finance.yahoo.com/v1/finance/search"

    def _norm(t):
        return str(t).replace(".", "").replace("-", "").upper()

    target = _norm(sym)
    for attempt in range(retries + 1):
        try:
            r = SESSION.get(
                url,
                params={"q": sym, "newsCount": 10, "quotesCount": 0},
                headers=UA,
                timeout=15,
            )
            if r.status_code == 200:
                items = []
                for n in (r.json().get("news") or []):
                    title = (n.get("title") or "").strip()
                    if not title:
                        continue
                    # Keep only items Yahoo primarily tags to THIS symbol, so a
                    # foreign/other company sharing the ticker (e.g. Roche SWX:ROP)
                    # does not leak into this stock's headlines.
                    rel = n.get("relatedTickers") or []
                    if rel and _norm(rel[0]) != target:
                        continue
                    items.append(
                        {
                            "title": title,
                            "pub": (n.get("publisher") or "").strip(),
                            "link": n.get("link") or "",
                            "ts": int(n.get("providerPublishTime") or 0),
                        }
                    )
                    if len(items) >= 5:
                        break
                with open(cache, "w", encoding="utf-8") as f:
                    json.dump({"d": today, "items": items}, f)
                return items
            time.sleep(1.0 * (attempt + 1))
        except Exception:
            time.sleep(1.0 * (attempt + 1))
    return []


# ------------------------------------------------------------ indicators ----
def to_frame(result: dict) -> pd.DataFrame:
    qa = result["indicators"]["quote"][0]
    df = pd.DataFrame(
        {
            "t": result.get("timestamp", []),
            "open": qa.get("open"),
            "high": qa.get("high"),
            "low": qa.get("low"),
            "close": qa.get("close"),
            "volume": qa.get("volume"),
        }
    )
    df = df.dropna(subset=["close"]).reset_index(drop=True)
    df["date"] = [
        datetime.fromtimestamp(int(t), ET).strftime("%Y-%m-%d") for t in df["t"]
    ]
    return df


def rsi_wilder(close: np.ndarray, period: int = 14) -> np.ndarray:
    delta = np.diff(close)
    gain = np.where(delta > 0, delta, 0.0)
    loss = np.where(delta < 0, -delta, 0.0)
    avg_gain = pd.Series(gain).ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    avg_loss = pd.Series(loss).ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
    rs = avg_gain / avg_loss.replace(0, np.nan)
    rsi = 100 - 100 / (1 + rs)
    rsi = rsi.where(avg_loss != 0, 100.0)  # no losses -> RSI 100
    return np.concatenate([[np.nan], rsi.to_numpy(dtype=float)])


def macd_arrays(close: np.ndarray):
    s = pd.Series(close)
    ema12 = s.ewm(span=12, adjust=False).mean()
    ema26 = s.ewm(span=26, adjust=False).mean()
    line = ema12 - ema26
    signal = line.ewm(span=9, adjust=False).mean()
    hist = line - signal
    return line.to_numpy(), signal.to_numpy(), hist.to_numpy()


def rnd(x, nd=4):
    return None if x is None or (isinstance(x, float) and not np.isfinite(x)) else round(float(x), nd)


def compute_record(sym, meta, result, spy_ret126=None, fund=None, fund_gate=True, news=None):
    df = to_frame(result)
    if len(df) < 60:
        return None
    close = df["close"].to_numpy(dtype=float)
    n = len(df)

    sma20 = pd.Series(close).rolling(20).mean().to_numpy()
    sma50 = pd.Series(close).rolling(50).mean().to_numpy()
    sma200 = pd.Series(close).rolling(200).mean().to_numpy() if n >= 200 else np.full(n, np.nan)
    rsi = rsi_wilder(close)
    _, macd_sig, macd_hist = macd_arrays(close)

    last = close[-1]
    prev = close[-2] if n >= 2 else last
    win = df.tail(252)
    high52 = float(win["high"].max())
    low52 = float(win["low"].min())
    vol = df["volume"].to_numpy(dtype=float)
    avg_vol20 = float(np.nanmean(vol[-20:])) if n >= 5 else 0.0
    ret126 = last / close[max(0, n - 127)] - 1 if n > 10 else None
    ret252 = last / close[max(0, n - 253)] - 1 if n > 240 else None
    slope200 = (sma200[-1] / sma200[-21] - 1) if (n >= 220 and np.isfinite(sma200[-21]) and sma200[-21] != 0) else None

    ind = {
        "price": round(last, 2),
        "chg": round(last - prev, 2),
        "chg_pct": round((last / prev - 1) * 100, 2) if prev else 0.0,
        "vol": int(vol[-1]) if np.isfinite(vol[-1]) else 0,
        "rel_vol": round(vol[-1] / avg_vol20, 2) if avg_vol20 > 0 and np.isfinite(vol[-1]) else None,
        "rsi14": rnd(rsi[-1], 1),
        "macd": rnd(macd_hist[-1] + macd_sig[-1], 3),  # macd line
        "macd_sig": rnd(macd_sig[-1], 3),
        "macd_hist": rnd(macd_hist[-1], 3),
        "sma20": rnd(sma20[-1]),
        "sma50": rnd(sma50[-1]),
        "sma200": rnd(sma200[-1]),
        "sma200_slope20": rnd(slope200 * 100, 2) if slope200 is not None else None,
        "dist_sma20": rnd((last / sma20[-1] - 1) * 100, 2) if np.isfinite(sma20[-1]) else None,
        "dist_sma50": rnd((last / sma50[-1] - 1) * 100, 2) if np.isfinite(sma50[-1]) else None,
        "dist_sma200": rnd((last / sma200[-1] - 1) * 100, 2) if np.isfinite(sma200[-1]) else None,
        "high52": round(high52, 2),
        "low52": round(low52, 2),
        "pos52": rnd((last - low52) / (high52 - low52), 3) if high52 > low52 else None,
        "dd52": rnd((last / high52 - 1) * 100, 2),
        "ret6m": rnd(ret126 * 100, 2) if ret126 is not None else None,
        "ret12m": rnd(ret252 * 100, 2) if ret252 is not None else None,
        "rs_spy": rnd((ret126 - spy_ret126) * 100, 2) if (ret126 is not None and spy_ret126 is not None) else None,
    }

    # ---- fundamentals (Yahoo quoteSummary; None when unavailable) ----
    def _pct(v, nd=2):
        return rnd(v * 100, nd) if v is not None else None

    if fund:
        ind["pe"] = rnd(fund.get("pe"), 1)
        ind["fpe"] = rnd(fund.get("fpe"), 1)
        ind["div_yield"] = _pct(fund.get("div_yield"))
        ind["margin"] = _pct(fund.get("margin"), 1)
        ind["roe"] = _pct(fund.get("roe"), 1)
        ind["rev_growth"] = _pct(fund.get("rev_growth"), 1)
    else:
        ind["pe"] = ind["fpe"] = ind["div_yield"] = None
        ind["margin"] = ind["roe"] = ind["rev_growth"] = None

    # ---- screener: oversold now, strong long term ----
    history_ok = bool(n >= 220 and np.isfinite(sma200[-1]))
    pass_oversold = bool(
        ind["rsi14"] is not None
        and ind["rsi14"] <= RSI_MAX
        and ind["dist_sma20"] is not None
        and ind["dist_sma20"] < 0
        and ind["macd_hist"] is not None
        and ind["macd_hist"] < 0
    )
    pass_strong_tech = bool(
        history_ok
        and ind["dist_sma200"] is not None
        and ind["dist_sma200"] > 0
        and ind["sma50"] is not None
        and ind["sma200"] is not None
        and ind["sma50"] > ind["sma200"]
        and ind["sma200_slope20"] is not None
        and ind["sma200_slope20"] > 0
        and ind["dd52"] is not None
        and ind["dd52"] >= DD_MIN * 100
    )
    # fundamentals gate (stocks only): profitable and not extremely overvalued
    pass_fund = bool(
        not fund_gate
        or (ind["pe"] is not None and 0 < ind["pe"] <= PE_MAX)
    )
    pass_strong = pass_strong_tech and pass_fund
    ind["pass_oversold"] = pass_oversold
    ind["pass_strong_tech"] = pass_strong_tech
    ind["pass_fund"] = pass_fund
    ind["pass_strong"] = pass_strong
    ind["passed"] = pass_oversold and pass_strong
    ind["history_ok"] = history_ok

    # ---- score 0-100: oversold depth x long-term strength ----
    score = None
    if ind["rsi14"] is not None:
        ov = min(max((RSI_MAX + 4 - ind["rsi14"]) / 26.0, 0.0), 1.0)  # rsi 42->0, 16->1
        strength = 0.0
        if history_ok:
            d = min(max((ind["dist_sma200"] or 0) / 25.0, 0.0), 1.0)
            rs = min(max(((ind["rs_spy"] or 0) + 10) / 30.0, 0.0), 1.0)
            pos = min(max(((ind["pos52"] or 0) - 0.25) / 0.75, 0.0), 1.0)
            slope = min(max((ind["sma200_slope20"] or 0) / 4.0, 0.0), 1.0)
            strength = 0.3 * d + 0.25 * rs + 0.2 * pos + 0.25 * slope
        score = round((0.45 * ov + 0.55 * strength) * 100, 1)
    ind["score"] = score

    # ---- candle window for charts ----
    k = min(CANDLE_BARS, n)
    sl = df.tail(k)
    candles = {
        "t": [int(d.replace("-", "")) for d in sl["date"]],
        "o": [rnd(x) for x in sl["open"]],
        "h": [rnd(x) for x in sl["high"]],
        "l": [rnd(x) for x in sl["low"]],
        "c": [rnd(x) for x in sl["close"]],
        "v": [int(x) if np.isfinite(x) else 0 for x in sl["volume"].to_numpy(dtype=float)],
        "s20": [rnd(x) for x in sma20[-k:]],
        "s50": [rnd(x) for x in sma50[-k:]],
        "s200": [rnd(x) for x in sma200[-k:]],
    }

    rec = {
        "sym": meta["Symbol"],
        "name": meta["Security"],
        "sector": meta["GICS Sector"],
        "subind": meta["GICS Sub-Industry"],
        "is_etf": bool(meta.get("is_etf", False)),
        **ind,
        "news": news or [],
        "candles": candles,
    }
    return rec


# ------------------------------------------------------------------ main ----
def main():
    t0 = time.time()
    with open(os.path.join(BASE, "constituents.csv"), newline="", encoding="utf-8") as f:
        constituents = list(csv.DictReader(f))
    print(f"Constituents: {len(constituents)}", flush=True)

    etf_metas = []
    etf_csv = os.path.join(BASE, "etfs.csv")
    if os.path.exists(etf_csv):
        with open(etf_csv, newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                sym = (row.get("Symbol") or "").strip()
                if not sym:
                    continue
                etf_metas.append(
                    {
                        "Symbol": sym,
                        "Security": (row.get("Name") or sym).strip(),
                        "GICS Sector": (row.get("Category") or "ETF").strip(),
                        "GICS Sub-Industry": "",
                        "is_etf": True,
                    }
                )
    print(f"ETFs: {len(etf_metas)}", flush=True)
    all_metas = constituents + etf_metas
    etf_syms = {m["Symbol"] for m in etf_metas}

    workers = 5
    for a in sys.argv:
        if a.startswith("--workers"):
            workers = int(a.split("=")[1]) if "=" in a else workers
    if "--workers" in sys.argv:
        i = sys.argv.index("--workers")
        if i + 1 < len(sys.argv):
            workers = int(sys.argv[i + 1])

    # benchmark first (SPY 6m return used for relative strength)
    spy_res = fetch_chart("SPY")
    spy_ret126 = None
    if spy_res:
        spy_df = to_frame(spy_res)
        c = spy_df["close"].to_numpy(dtype=float)
        if len(c) > 127:
            spy_ret126 = c[-1] / c[-127] - 1
    print(f"SPY 6m return: {spy_ret126 * 100:.2f}%" if spy_ret126 else "SPY fetch failed", flush=True)

    # market indices
    market = {}
    for isym, iname in INDICES.items():
        res = fetch_chart(isym)
        if not res:
            continue
        df = to_frame(res)
        c = df["close"].to_numpy(dtype=float)
        k = min(CANDLE_BARS, len(df))
        market[isym.replace("^", "")] = {
            "name": iname,
            "price": round(c[-1], 2),
            "chg": round(c[-1] - c[-2], 2),
            "chg_pct": round((c[-1] / c[-2] - 1) * 100, 2),
            "closes": [round(x, 2) for x in c[-k:]],
            "dates": [int(d.replace("-", "")) for d in df.tail(k)["date"]],
        }

    records, failed = [], []
    done = 0

    def work(meta):
        res = fetch_chart(meta["Symbol"])
        if not res:
            return meta["Symbol"], None
        fund = fetch_fundamentals(meta["Symbol"])
        news = fetch_news(meta["Symbol"])
        try:
            return meta["Symbol"], compute_record(
                meta["Symbol"],
                meta,
                res,
                spy_ret126,
                fund=fund,
                fund_gate=not meta.get("is_etf", False),
                news=news,
            )
        except Exception as e:  # noqa: BLE001
            print(f"  COMPUTE FAIL {meta['Symbol']}: {e!r}", flush=True)
            return meta["Symbol"], None

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(work, m): m for m in all_metas}
        for fut in as_completed(futs):
            sym, rec = fut.result()
            done += 1
            if rec:
                records.append(rec)
            else:
                failed.append(sym)
            if done % 50 == 0:
                print(f"  progress {done}/{len(all_metas)} ({time.time() - t0:.0f}s)", flush=True)

    records.sort(key=lambda r: r["sym"])
    last_bar = max(r["candles"]["t"][-1] for r in records) if records else None

    stock_records = [r for r in records if r["sym"] not in etf_syms]
    etf_records = [r for r in records if r["sym"] in etf_syms]

    out = {
        "generated": datetime.now(ET).strftime("%Y-%m-%d %H:%M %Z"),
        "last_bar": last_bar,
        "universe": len(stock_records),
        "universe_etfs": len(etf_records),
        "thresholds": {"rsi_max": RSI_MAX, "dd_min_pct": DD_MIN * 100, "pe_max": PE_MAX},
        "market": market,
        "tickers": stock_records,
        "etfs": etf_records,
    }
    # CI safety valve: if too many symbols failed (e.g. Yahoo throttling the
    # runner's IP during a high-frequency run), refuse to write data.json and
    # exit non-zero so the workflow keeps the last good deployed site.
    min_ok = 0
    for i, a in enumerate(sys.argv):
        if a == "--min-ok" and i + 1 < len(sys.argv):
            min_ok = int(sys.argv[i + 1])
    if min_ok and len(records) < min_ok:
        print(f"GUARD: only {len(records)} symbols fetched, below --min-ok {min_ok}; "
              f"not writing data.json")
        sys.exit(2)

    out_path = os.path.join(BASE, "data.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(out, f, separators=(",", ":"))

    # ---- stats to tune defaults ----
    passed = [r for r in stock_records if r["passed"]]
    ov = [r for r in stock_records if r["pass_oversold"]]
    tech = [r for r in stock_records if r["pass_strong_tech"]]
    st = [r for r in stock_records if r["pass_strong"]]
    print(f"\nDone in {time.time() - t0:.0f}s | ok={len(records)} failed={len(failed)}")
    print(f"failed: {failed}")
    print(f"STOCKS  oversold: {len(ov)} | strong(tech): {len(tech)} | BOTH: {len(passed)}")
    pe_missing = sum(1 for r in tech if r["pe"] is None)
    pe_neg = sum(1 for r in tech if r["pe"] is not None and r["pe"] <= 0)
    pe_high = sum(1 for r in tech if r["pe"] is not None and r["pe"] > PE_MAX)
    print(
        f"  P/E gate excluded: missing={pe_missing} non-positive={pe_neg} "
        f"> {PE_MAX:g}={pe_high}  -> strong after gate: {len(st)}"
    )
    for rsi_cut in (30, 35, 38, 40, 45):
        cnt = sum(
            1
            for r in stock_records
            if r["rsi14"] is not None and r["rsi14"] <= rsi_cut and r["pass_strong"]
        )
        print(f"  rsi<={rsi_cut} & strong: {cnt}")
    etf_strong = [r for r in etf_records if r["pass_strong"]]
    etf_pass = [r for r in etf_records if r["passed"]]
    print(f"ETFS    ok: {len(etf_records)} | strong: {len(etf_strong)} | BOTH: {len(etf_pass)}")
    print(f"data.json size: {os.path.getsize(out_path) / 1e6:.1f} MB")


if __name__ == "__main__":
    main()