"""Build self-contained pages from data.json.

- index.html   : FinSight screener      (template.html + full data.json)
- daymark.html : Daymark dashboard      (template_daymark.html + compact market/
                 price/opportunity data + encrypted holdings blob)

Optional watchlist.txt: one symbol per line. Symbols outside the FinSight
universe (S&P 500 + curated ETFs) get a lightweight live quote from Yahoo
(same source as the screener pipeline) so the Daymark portfolio can value
them. Quote failures are non-fatal: the page shows "quote unavailable".
"""
import json
import os
import time

import requests

BASE = os.path.dirname(os.path.abspath(__file__))

UA = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    )
}

OPP_TOP_EXTRA = 80   # non-passing names kept (highest scores) for context
OPP_MAX = 150        # hard cap on opportunity rows


def _read(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except OSError:
        return default


def _json_escape(s):
    # escape "</script" sequences that could break out of the script tag
    return s.replace("</", "<\\/")


# ------------------------------------------------------------------ index --
data_txt = _read(os.path.join(BASE, "data.json"))
assert data_txt is not None, "data.json missing - run fetch_data.py first"
tpl = _read(os.path.join(BASE, "template.html"))
assert "__DATA_JSON__" in tpl, "placeholder missing"
out = tpl.replace("__DATA_JSON__", _json_escape(data_txt))
path = os.path.join(BASE, "index.html")
with open(path, "w", encoding="utf-8") as f:
    f.write(out)
print(f"wrote {path} ({os.path.getsize(path) / 1e6:.2f} MB)")

# ---------------------------------------------------------------- daymark --
data = json.loads(data_txt)


def build_price_map(d):
    """{sym: [price, chg_pct, name]} for everything the pipeline covered."""
    pm = {}
    for t in d.get("tickers", []) + d.get("etfs", []):
        sym = t.get("sym")
        if sym and t.get("price") is not None:
            pm[sym] = [
                round(float(t["price"]), 2),
                round(float(t.get("chg_pct") or 0.0), 2),
                t.get("name") or sym,
            ]
    return pm


def read_watchlist():
    txt = _read(os.path.join(BASE, "watchlist.txt"))
    if not txt:
        return []
    seen, out = set(), []
    for line in txt.splitlines():
        s = line.split("#", 1)[0].strip().upper()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


def fetch_watch_quotes(symbols, pmap):
    """Lightweight Yahoo v8 quote for watchlist symbols not already covered."""
    todo = [s for s in symbols if s not in pmap]
    if not todo:
        return
    sess = requests.Session()
    for sym in todo:
        ysym = sym.replace(".", "-")
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ysym}?range=5d&interval=1d"
        try:
            r = sess.get(url, headers=UA, timeout=15)
            if r.status_code != 200:
                raise RuntimeError(f"HTTP {r.status_code}")
            res = (r.json().get("chart") or {}).get("result")
            if not res:
                raise RuntimeError("no chart result")
            meta = res[0].get("meta") or {}
            price = meta.get("regularMarketPrice")
            prev = meta.get("chartPreviousClose")
            if price is None:
                closes = [c for c in
                          ((res[0].get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
                          if c is not None]
                if len(closes) >= 2:
                    price, prev = closes[-1], closes[-2]
            if price is None:
                raise RuntimeError("no price in response")
            chg = round((float(price) / float(prev) - 1) * 100, 2) if prev else 0.0
            pmap[sym] = [round(float(price), 2), chg,
                         meta.get("longName") or meta.get("shortName") or sym]
            print(f"  watch quote OK   {sym}: {price} ({chg}%)", flush=True)
        except Exception as e:  # noqa: BLE001
            pmap[sym] = None
            print(f"  watch quote FAIL {sym}: {e!r}", flush=True)
        time.sleep(0.4)


def build_opportunities(d):
    counts = {"passing": 0, "oversold": 0, "strong": 0, "total": 0}
    rows = []
    for t in d.get("tickers", []) + d.get("etfs", []):
        if not t.get("history_ok", True):
            continue
        counts["total"] += 1
        f = []
        if t.get("pass_oversold"):
            f.append("O")
            counts["oversold"] += 1
        if t.get("pass_strong"):
            f.append("S")
            counts["strong"] += 1
        if t.get("pass_strong_tech"):
            f.append("T")
        if t.get("pass_fund"):
            f.append("F")
        passed = bool(t.get("passed"))
        if passed:
            counts["passing"] += 1
        news = (t.get("news") or [{}])
        news0 = news[0] if news and isinstance(news[0], dict) else {}
        pe = t.get("pe")
        if pe is None:
            pe = t.get("fpe")
        rows.append({
            "s": t.get("sym"),
            "n": t.get("name") or t.get("sym"),
            "sec": t.get("sector") or "",
            "etf": bool(t.get("is_etf")),
            "p": t.get("price"),
            "d": t.get("chg_pct"),
            "r": t.get("rsi14"),
            "dd": t.get("dd52"),
            "pos": t.get("pos52"),
            "pe": pe,
            "sc": t.get("score"),
            "f": f,
            "passed": passed,
            "news": (news0.get("title") or "")[:110],
            "news_link": news0.get("link") or "",
        })
    passed_rows = [r for r in rows if r["passed"]]
    rest = sorted((r for r in rows if not r["passed"]),
                  key=lambda r: -(r["sc"] or 0))[:OPP_TOP_EXTRA]
    sel = sorted(passed_rows + rest, key=lambda r: -(r["sc"] or 0))[:OPP_MAX]
    return sel, counts


pmap = build_price_map(data)
watch = read_watchlist()
if watch:
    print(f"watchlist: {len(watch)} symbols", flush=True)
    fetch_watch_quotes(watch, pmap)

opps, opp_counts = build_opportunities(data)

market = {}
for k, m in (data.get("market") or {}).items():
    if isinstance(m, dict) and m.get("price") is not None:
        market[k] = {"price": round(float(m["price"]), 2),
                     "chg_pct": round(float(m.get("chg_pct") or 0.0), 2),
                     "name": m.get("name") or k}

daymark = {
    "generated": data.get("generated") or "",
    "market": market,
    "price_map": pmap,
    "opportunities": opps,
    "opp_counts": opp_counts,
}

tpl2 = _read(os.path.join(BASE, "template_daymark.html"))
assert tpl2 is not None, "template_daymark.html missing"
assert "__DAYMARK_DATA__" in tpl2 and "__HOLDINGS_ENC__" in tpl2, "daymark placeholders missing"

hold_txt = _read(os.path.join(BASE, "holdings.enc.json"))
hold_json = "null"
if hold_txt:
    try:
        json.loads(hold_txt)  # validate shape before embedding
        hold_json = hold_txt
    except ValueError:
        print("WARNING: holdings.enc.json is not valid JSON - embedding null", flush=True)

out2 = (tpl2.replace("__DAYMARK_DATA__", _json_escape(json.dumps(daymark)))
           .replace("__HOLDINGS_ENC__", _json_escape(hold_json)))
path2 = os.path.join(BASE, "daymark.html")
with open(path2, "w", encoding="utf-8") as f:
    f.write(out2)
print(f"wrote {path2} ({os.path.getsize(path2) / 1e3:.1f} KB, "
      f"{len(opps)} opportunities, holdings={'yes' if hold_json != 'null' else 'no'})")