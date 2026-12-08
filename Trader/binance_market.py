#!/usr/bin/env python3
"""Public Binance Spot market data (no account, key, or trading endpoints).

A chart adapter exposes Binance candles in the shape used by the installed
rule-based skills. Prices are always quoted in USDT, never represented as USD.
"""
import datetime as dt
import json
import math
import os
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

SITE = os.path.dirname(os.path.abspath(__file__))
API = "https://data-api.binance.vision"
WS_BASE = "wss://data-stream.binance.vision/ws/"
CACHE = os.path.join(SITE, "cache", "binance")
FALLBACK_MARKETS = os.path.join(SITE, "data", "crypto", "binance_usdt.json")
MAX_HISTORY_CACHES = 10
HISTORY_DAYS = 64
CANDLE_MS = 300_000
# Binance Spot klines are aligned to UTC by default (including 2h, 4h, 1d).
INTERVAL_MS = {"5m": CANDLE_MS, "1h": 3_600_000, "2h": 7_200_000,
               "4h": 14_400_000, "1d": 86_400_000}
_catalog_lock = threading.Lock()
_cache_lock = threading.Lock()


class BinanceError(Exception):
    pass


class InvalidPair(BinanceError):
    """The exchange confirmed that a Spot/USDT pair is unavailable."""


def normalize_pair(text):
    """BTC, BTCUSDT, BTC/USDT, BTC-USDT -> BTC-USDT.

    Legacy BTC-USD and BTCUSD select BTC/USDT; they are NOT USD prices.
    Only Binance Spot USDT-quoted pairs are supported.
    """
    raw = str(text or "").strip().upper().replace("/", "-")
    if not raw or not re.fullmatch(r"[A-Z0-9-]{1,28}", raw):
        raise BinanceError("Use a Binance Spot USDT pair, for example BTC-USDT.")
    if raw.endswith("-USDT"):
        base = raw[:-5]
    elif raw.endswith("-USD"):
        base = raw[:-4]
    elif "-" in raw:
        raise BinanceError("Only Binance Spot USDT pairs are supported; try BTC-USDT.")
    elif raw.endswith("USDT") and len(raw) > 4:
        base = raw[:-4]
    elif raw.endswith("USD") and len(raw) > 3 and raw not in {"TUSD", "FDUSD", "BUSD"}:
        base = raw[:-3]
    else:
        base = raw
    if not re.fullmatch(r"[A-Z0-9]{1,20}", base) or base == "USDT":
        raise BinanceError("Invalid Binance base asset; try BTC-USDT.")
    return base + "-USDT"


def exchange_symbol(pair):
    return normalize_pair(pair).replace("-", "")


def _get(path, params=None, timeout=15, max_bytes=25_000_000):
    if not path.startswith("/api/v3/"):
        raise BinanceError("Unsupported market-data endpoint.")
    url = API + path + (("?" + urllib.parse.urlencode(params)) if params else "")
    req = urllib.request.Request(url, headers={"User-Agent": "ArenaMarketDashboard/1.0", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            body = r.read(max_bytes + 1)
        if len(body) > max_bytes:
            raise BinanceError("Binance response exceeded the size limit.")
        doc = json.loads(body)
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            payload = json.loads(exc.read(2048))
            detail = str(payload.get("msg") or "")
        except (ValueError, OSError):
            pass
        if exc.code in (418, 429):
            raise BinanceError("Binance rate limited this request (HTTP %s); wait before retrying." % exc.code) from exc
        if exc.code == 400 and "invalid symbol" in detail.lower():
            raise InvalidPair("Binance does not recognize this Spot/USDT pair; it may be unsupported or delisted.") from exc
        raise BinanceError("Binance market data returned HTTP %s%s" % (exc.code, ": " + detail if detail else "")) from exc
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        raise BinanceError("Binance market data could not be read: %s" % str(exc)[:180]) from exc
    if isinstance(doc, dict) and isinstance(doc.get("code"), int) and doc.get("code") < 0:
        raise BinanceError("Binance: %s" % (doc.get("msg") or doc["code"]))
    return doc


def _positive(value, name):
    try:
        out = float(value)
    except (TypeError, ValueError):
        raise BinanceError("Binance returned an invalid %s." % name)
    if not math.isfinite(out) or out <= 0:
        raise BinanceError("Binance returned a nonpositive or nonfinite %s." % name)
    return out


def server_time_ms():
    doc = _get("/api/v3/time", timeout=10)
    try:
        return int(doc["serverTime"])
    except (KeyError, TypeError, ValueError) as exc:
        raise BinanceError("Binance did not provide a valid exchange timestamp.") from exc


def check_exchange_clock(now_ms=None):
    """Fail closed when the server and exchange clocks disagree materially."""
    local = int(time.time() * 1000) if now_ms is None else int(now_ms)
    exchange = server_time_ms()
    if abs(exchange - local) > 150_000:
        raise BinanceError("The server and Binance clocks differ by over 2.5 minutes; verify the server clock.")
    return exchange


def validate_pair(pair):
    """Validate a single pair with current exchange metadata, not the saved catalog."""
    canonical = normalize_pair(pair)
    symbol = exchange_symbol(canonical)
    doc = _get("/api/v3/exchangeInfo", {"symbol": symbol}, timeout=12)
    found = doc.get("symbols") if isinstance(doc, dict) else None
    market = next((item for item in (found or []) if isinstance(item, dict) and item.get("symbol") == symbol), None)
    if not market or market.get("quoteAsset") != "USDT" or market.get("baseAsset") != canonical[:-5]:
        raise InvalidPair("Binance does not recognize %s as a Spot/USDT pair." % canonical)
    if market.get("status") != "TRADING" or market.get("isSpotTradingAllowed") is not True:
        raise InvalidPair("%s is not currently an active Binance Spot market." % canonical)
    return canonical


def quote(pair):
    """A last-trade snapshot plus rolling 24-hour stats; not an order book."""
    canonical = normalize_pair(pair)
    symbol = exchange_symbol(canonical)
    ticker = _get("/api/v3/ticker/24hr", {"symbol": symbol}, timeout=12)
    if not isinstance(ticker, dict) or ticker.get("symbol") != symbol:
        raise BinanceError("Binance returned stats for the wrong pair.")
    trades = _get("/api/v3/trades", {"symbol": symbol, "limit": 1}, timeout=12)
    if not isinstance(trades, list) or not trades:
        raise BinanceError("Binance returned no recent trade for %s." % canonical)
    last = trades[-1]
    price = _positive(last.get("price"), "last trade price")
    try:
        trade_ms = int(last["time"])
        stats_ms = int(ticker["closeTime"])
        pct = float(ticker["priceChangePercent"])
        if not math.isfinite(pct):
            raise ValueError("invalid percentage")
    except (KeyError, TypeError, ValueError) as exc:
        raise BinanceError("Binance returned an invalid trade or statistics timestamp.") from exc
    iso = lambda t: dt.datetime.fromtimestamp(t / 1000, dt.timezone.utc).isoformat().replace("+00:00", "Z")  # noqa: E731
    return {"symbol": canonical, "exchange_symbol": symbol, "base": canonical[:-5], "currency": "USDT",
            "price": price, "change_pct": pct, "open24h": _positive(ticker.get("openPrice"), "24-hour open"),
            "high": _positive(ticker.get("highPrice"), "24-hour high"),
            "low": _positive(ticker.get("lowPrice"), "24-hour low"),
            "time": iso(trade_ms), "trade_time_ms": trade_ms, "stats_time": iso(stats_ms),
            "source": "Binance Spot", "streaming": False, "change_basis": "rolling 24h"}


def klines(pair, interval, limit=500, end_ms=None, start_ms=None):
    if interval not in INTERVAL_MS or not 1 <= int(limit) <= 1000:
        raise BinanceError("Unsupported Binance candle interval or limit.")
    params = {"symbol": exchange_symbol(pair), "interval": interval, "limit": int(limit)}
    if end_ms is not None:
        params["endTime"] = int(end_ms)
    if start_ms is not None:
        params["startTime"] = int(start_ms)
    rows = _get("/api/v3/klines", params, timeout=15)
    if not isinstance(rows, list):
        raise BinanceError("Binance did not return a candle list.")
    parsed = []
    previous = None
    for r in rows:
        if not isinstance(r, list) or len(r) < 7:
            raise BinanceError("Binance returned a malformed candle.")
        try:
            stamp = int(r[0]); o = _positive(r[1], "open"); h = _positive(r[2], "high")
            lo = _positive(r[3], "low"); close = _positive(r[4], "close"); vol = float(r[5]); end = int(r[6])
        except (TypeError, ValueError) as exc:
            raise BinanceError("Binance returned an invalid candle.") from exc
        step = INTERVAL_MS[interval]
        if stamp < 0 or stamp % step or end != stamp + step - 1:
            raise BinanceError("Binance returned an invalid candle time grid.")
        if not math.isfinite(vol) or vol < 0 or h < max(o, close, lo) or lo > min(o, close, h):
            raise BinanceError("Binance returned inconsistent candle prices or volume.")
        if previous is not None and stamp <= previous:
            raise BinanceError("Binance returned candles out of order.")
        previous = stamp
        parsed.append([stamp, o, h, lo, close, vol, end])
    return parsed


def chart_text(pair, interval, rows, quote_snapshot=None, now_ms=None, internal_symbol=None):
    """Encode Binance candles in the installed tools' expected chart schema."""
    canonical = normalize_pair(pair)
    if not rows:
        raise BinanceError("Binance returned no %s candles for %s." % (interval, canonical))
    now_ms = int(time.time() * 1000) if now_ms is None else int(now_ms)
    q = quote_snapshot or {}
    meta = {"symbol": internal_symbol or canonical, "currency": "USDT", "instrumentType": "CRYPTOCURRENCY",
            "exchangeTimezoneName": "UTC", "dataGranularity": interval, "regularMarketTime": now_ms // 1000,
            "regularMarketPrice": q.get("price") or rows[-1][4], "previousClose": q.get("open24h"),
            "source": "Binance Spot", "exchangeSymbol": exchange_symbol(canonical)}
    values = {"open": [r[1] for r in rows], "high": [r[2] for r in rows], "low": [r[3] for r in rows],
              "close": [r[4] for r in rows], "volume": [r[5] for r in rows]}
    return json.dumps({"chart": {"result": [{"meta": meta, "timestamp": [r[0] // 1000 for r in rows],
                                              "indicators": {"quote": [values]}}], "error": None}}, separators=(",", ":"))


def history_chart(pair, now_ms, internal_symbol=None, check_cancel=None):
    """60+ days of 5-minute candles, paginated and cached; always refresh the tail."""
    check_cancel = check_cancel or (lambda: None)
    check_cancel()
    canonical = normalize_pair(pair)
    now_ms = int(now_ms)
    cutoff = now_ms - HISTORY_DAYS * 24 * 60 * 60 * 1000
    os.makedirs(CACHE, exist_ok=True)
    path = os.path.join(CACHE, "history-" + exchange_symbol(canonical) + ".json")
    rows = []
    with _cache_lock:
        try:
            with open(path, encoding="utf-8") as fh:
                doc = json.load(fh)
            candidate = doc.get("rows") or []
            if (candidate and candidate[0][0] <= cutoff + 1_800_000
                    and candidate[-1][0] >= now_ms - 500 * CANDLE_MS and candidate[-1][0] <= now_ms):
                rows = candidate
        except (OSError, ValueError, TypeError, KeyError, IndexError):
            rows = []
    if rows:
        check_cancel()
        fresh = klines(canonical, "5m", limit=1000, start_ms=rows[-1][0], end_ms=now_ms)
        check_cancel()
        by_time = {int(r[0]): r for r in rows}
        by_time.update({int(r[0]): r for r in fresh})
        rows = [by_time[k] for k in sorted(by_time) if k >= cutoff - CANDLE_MS]
    else:
        pages, end = [], now_ms
        for _ in range(21):
            check_cancel()
            part = klines(canonical, "5m", limit=1000, end_ms=end)
            check_cancel()
            if not part:
                break
            pages.append(part)
            oldest = int(part[0][0])
            if oldest <= cutoff or len(part) < 1000:
                break
            end = oldest - 1
        by_time = {int(r[0]): r for page in pages for r in page if int(r[0]) >= cutoff - CANDLE_MS}
        rows = [by_time[k] for k in sorted(by_time)]
    if not rows:
        raise BinanceError("Binance has no 5-minute candle history for %s." % canonical)
    with _cache_lock:
        try:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump({"fetched": time.time(), "symbol": canonical, "rows": rows}, fh, separators=(",", ":"))
            os.replace(tmp, path)
            old = sorted((os.path.join(CACHE, f) for f in os.listdir(CACHE) if f.startswith("history-") and f.endswith(".json")),
                         key=os.path.getmtime, reverse=True)
            for extra in old[MAX_HISTORY_CACHES:]:
                os.remove(extra)
        except OSError:
            pass  # caching is optional; the fresh data can still be used
    return chart_text(canonical, "5m", rows, now_ms=now_ms, internal_symbol=internal_symbol)


def markets():
    """Discover active Binance Spot/USDT pairs; use a bundled snapshot offline."""
    os.makedirs(CACHE, exist_ok=True)
    path = os.path.join(CACHE, "markets.json")
    with _catalog_lock:
        try:
            with open(path, encoding="utf-8") as fh:
                doc = json.load(fh)
            if time.time() - float(doc.get("fetched", 0)) < 6 * 3600 and doc.get("markets"):
                return doc["markets"], "Binance exchangeInfo (cached)"
        except (OSError, ValueError, TypeError):
            pass
        try:
            doc = _get("/api/v3/exchangeInfo", timeout=30)
            symbols = doc.get("symbols") if isinstance(doc, dict) else None
            if not isinstance(symbols, list):
                raise BinanceError("Binance exchangeInfo did not contain symbols.")
            out = sorted({str(s.get("baseAsset")) + "-USDT" for s in symbols
                          if s.get("status") == "TRADING" and s.get("quoteAsset") == "USDT"
                          and s.get("isSpotTradingAllowed") and re.fullmatch(r"[A-Z0-9]{1,20}", str(s.get("baseAsset") or ""))})
            if not out:
                raise BinanceError("Binance exchangeInfo returned no active USDT spot markets.")
            try:
                with open(path + ".tmp", "w", encoding="utf-8") as fh:
                    json.dump({"fetched": time.time(), "markets": out}, fh)
                os.replace(path + ".tmp", path)
            except OSError:
                pass
            return out, "Binance exchangeInfo"
        except BinanceError:
            for fallback in (path, FALLBACK_MARKETS):
                try:
                    with open(fallback, encoding="utf-8") as fh:
                        doc = json.load(fh)
                    out = doc.get("markets") if isinstance(doc, dict) else doc
                    if isinstance(out, list) and out:
                        return out, "saved Binance market list; availability may have changed"
                except (OSError, ValueError, TypeError):
                    pass
            return [s + "-USDT" for s in ("BTC", "ETH", "BNB", "SOL", "XRP", "DOGE")], "built-in examples; availability unverified"
