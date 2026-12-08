#!/usr/bin/env python3
"""Eleven workers, one symbol, real time.

Workers turn the bundled day-trader skills into short reports, with clearly
labeled independent illustrations or limited data where a stock-oriented
skill does not support crypto. They hand files to each other in a per-run
trader/ folder, the same way the skills are chained by hand:

    scanner -> news -> entry -> exit -> timemachine -> budget -> risk -> broker
    with alerts, analyst and pelosi alongside

The last step reads every report and writes one result: entry, stop, target
(the close), size and odds.

Nothing here places an order. The broker skill only prints a ticket.

  python3 workers.py BTC-USDT           # Binance Spot, run everything, print the result
  python3 workers.py AAPL --json out.json
  python3 workers.py AAPL --now "2026-12-04 10:15"   # replay a past moment (testing)
"""
import concurrent.futures
import datetime
import decimal
import importlib.util
import json
import math
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import traceback
import types

import binance_market as binance
import multi_timeframe as mtf

SITE = os.path.dirname(os.path.abspath(__file__))
# These are exact copies of the installed skill files, bundled to make the
# dashboard portable. Environment variables can point to another installation.
SKILLS = os.environ.get("TRADER_SKILLS_DIR", os.path.join(SITE, "skills"))
PY = sys.executable
STOCK_ROOT = os.environ.get("TRADER_STOCK_DATA", os.path.join(SITE, "data", "stock"))
CRYPTO_ROOT = os.environ.get("TRADER_CRYPTO_DATA", os.path.join(SITE, "data", "crypto"))
CACHE = os.path.join(SITE, "cache")

for _n in ("trader-scanner", "trader-entry", "trader-timemachine"):
    sys.path.insert(0, os.path.join(SKILLS, _n))
import scan as scanner  # noqa: E402  (trader-scanner/scan.py)
import entry  # noqa: E402  (trader-entry/entry.py)
import timemachine as tm  # noqa: E402  (trader-timemachine/timemachine.py)


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


exit_mod = _load("exit_mod", os.path.join(SKILLS, "trader-exit", "exit.py"))

TOOLS = {
    "scanner": ("trader-scanner", "scan.py"),
    "news": ("trader-news", "news.py"),
    "entry": ("trader-entry", "entry.py"),
    "exit": ("trader-exit", "exit.py"),
    "timemachine": ("trader-timemachine", "timemachine.py"),
    "budget": ("trader-budget", "size.py"),
    "risk": ("trader-risk", "check.py"),
    "broker": ("trader-broker", "ticket.py"),
    "alerts": ("trader-alerts", "alerts.py"),
    "analyst": ("trader-analyst", "facts.py"),
    "pelosi": ("trader-pelosi", "ptr.py"),
}

WORKERS = [
    ("scanner", "Scanner", "trader-scanner", "Daily setups, recent levels and crypto multi-timeframe filter"),
    ("news", "News", "trader-news", "Headlines and filings from the last 24 hours"),
    ("entry", "Entry", "trader-entry", "Has the breakout rule triggered right now?"),
    ("exit", "Exit", "trader-exit", "The stop and the target, set before the entry"),
    ("timemachine", "Time Machine", "trader-timemachine", "10,000 replays of the plan on past sessions"),
    ("budget", "Budget", "trader-budget", "How many shares fit the max loss"),
    ("risk", "Risk", "trader-risk", "Example checks and limits; crypto is not approved"),
    ("broker", "Broker", "trader-broker", "The ticket it would print (nothing is sent)"),
    ("alerts", "Alerts", "trader-alerts", "Market clock, live quote and the levels to watch"),
    ("analyst", "Analyst", "trader-analyst", "SEC company facts or limited crypto market context"),
    ("pelosi", "Pelosi", "trader-pelosi", "Limited search of delayed House disclosures"),
]
WORKER_NAME = {w[0]: w[1] for w in WORKERS}

K_ATR = 1.5            # stop = 1.5 x ATR(14) of 5-minute bars (the pack's atr:1.5 rule)
TARGET_R = 2.0         # the pack's default target
INTERVAL = 300
CRYPTO_CFG = {"no_entries_before": "00:15", "no_entries_after": "23:30"}
PTR_SCAN = 40          # newest PTR filings the Pelosi worker reads
PTR_TIME_BUDGET = 35.0 # maximum additional time spent fetching uncached PDFs
FAST_CHECK_SECONDS = 6.0  # unavailable candles fail closed; optional quote never delays the check
BREAKEVEN_2R = 1.0 / 3.0

DEFAULT_SETTINGS = {"budget": 5000.0, "max_loss": 50.0, "sec_user_agent": ""}

SETUP_NAMES = {
    "breakout_20d": "20-day closing-high breakout",
    "bull_flag": "bull flag",
    "reclaim_ma20": "reclaimed the 20-day average",
    "oversold": "oversold (RSI under 30)",
    "oversold_bounce": "oversold bounce",
}


# ------------------------------------------------------------------ symbols

def _read_lines(path):
    try:
        with open(path, encoding="utf-8") as fh:
            return [ln.strip() for ln in fh if ln.strip()]
    except OSError:
        return []


def load_stocks():
    out = []
    for ln in _read_lines(os.path.join(STOCK_ROOT, "universe.txt")):
        s = ln.split("|")[0].strip().upper().replace(".", "-")
        if s:
            out.append(s)
    return out


def load_crypto():
    out = {}
    for ln in _read_lines(os.path.join(CRYPTO_ROOT, "trader", "universe-crypto.txt")):
        parts = ln.split("|")
        sym = parts[0].strip().upper()
        if sym:
            out[sym] = parts[1].strip() if len(parts) > 1 else sym
    return out


STOCKS = load_stocks()
STOCK_SET = set(STOCKS)
CRYPTO = load_crypto()


def normalize_symbol(text, kind=None):
    """Explicit crypto selects a Binance Spot/USDT pair; stock stays Yahoo."""
    s = str(text or "").strip().upper().replace(".", "-").replace("/", "-")
    if kind == "stock":
        return s
    if kind == "crypto":
        return binance.normalize_pair(s)
    # Preserve stock precedence for ambiguous bare symbols. Explicit crypto
    # inputs and legacy Yahoo -USD pairs are mapped to Binance USDT and labeled.
    if s.endswith("-USDT") or (s.endswith("USDT") and len(s) > 4):
        return binance.normalize_pair(s)
    if s in STOCK_SET:
        return s
    if s in CRYPTO or s + "-USD" in CRYPTO:
        return binance.normalize_pair(s)
    if s.endswith("USD") and (s[:-3] + "-USD") in CRYPTO:
        return binance.normalize_pair(s)
    return s


def valid_symbol(sym):
    if str(sym or "").endswith("-USDT"):
        return bool(re.fullmatch(r"[A-Z0-9]{1,20}-USDT", sym))
    return bool(re.fullmatch(r"[A-Z][A-Z0-9-]{0,19}", sym or ""))


def is_crypto(sym):
    return str(sym or "").endswith("-USDT")


# ------------------------------------------------------------------ formatting

def clean(o):
    """Anything -> JSON-safe."""
    if isinstance(o, dict):
        return {str(k): clean(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [clean(v) for v in o]
    if isinstance(o, (datetime.datetime, datetime.date, datetime.time)):
        return o.isoformat()
    if isinstance(o, decimal.Decimal):
        return float(o)
    if isinstance(o, float) and (math.isnan(o) or math.isinf(o)):
        return None
    return o


# Runs are serialized by the server, but thread-local formatting prevents
# stock requests or independent tests from inheriting a crypto currency.
_FMT = threading.local()


def money(x):
    """Price with enough precision and an explicit quote currency."""
    if x is None:
        return "—"
    x = float(x)
    a = abs(x)
    if getattr(_FMT, "currency", "USD") == "USDT":
        decimals = 8 if a >= 0.0001 or not a else max(8, min(14, 3 - math.floor(math.log10(a))))
        return format(x, ",.%df" % decimals).rstrip("0").rstrip(".") + " USDT"
    if a >= 1000:
        return "$" + format(x, ",.2f")
    if a >= 1:
        return "$%.2f" % x
    if a >= 0.01:
        return "$%.6f" % x
    if a >= 0.0001:
        return "$%.8f" % x
    if a == 0:
        return "$0.00000000"
    decimals = max(8, min(14, 3 - math.floor(math.log10(a))))
    return "$" + format(x, ".%df" % decimals)


def money0(x):
    """Whole quote-currency amount, for example $5,000 or 5,000 USDT."""
    if x is None:
        return "—"
    amount = format(float(x), ",.0f")
    return amount + " USDT" if getattr(_FMT, "currency", "USD") == "USDT" else "$" + amount


def big(x):
    """109417000000 -> $109.42B"""
    if x is None:
        return "—"
    x = float(x)
    for cut, suf in ((1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")):
        if abs(x) >= cut:
            return "$%.2f%s" % (x / cut, suf)
    return "$%.2f" % x


def pct(x, dp=2, sign=True):
    if x is None:
        return "—"
    return (("%+." if sign else "%.") + str(dp) + "f%%") % float(x)


def num(x, dp=2):
    if x is None:
        return "—"
    return format(float(x), ",.%df" % dp)


def dhaka(dt):
    """Naive UTC -> Dhaka (UTC+6), naive."""
    return dt + datetime.timedelta(hours=6)


_NOW = [None]      # the current run's clock, so a time from another day carries its date


def stamp(dt):
    """A UTC time -> '14:00 Dhaka', or 'Dec 05 03:00 Dhaka' when it is not from today."""
    if dt is None:
        return "—"
    d = dhaka(dt)
    now = _NOW[0]
    if now is not None and d.date() != dhaka(now).date():
        return d.strftime("%b %d %H:%M Dhaka")
    return d.strftime("%H:%M Dhaka")


def day_stamp(dt):
    d = dhaka(dt)
    return d.strftime("%a %Y-%m-%d %H:%M Dhaka")


def parse_iso(text):
    if not text:
        return None
    try:
        dt = datetime.datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return dt


def clock12(hm24):
    """'13:20' -> '1:20 PM' (the skills' clock parser reads a bare 1-8 o'clock as p.m.)."""
    h, m = int(hm24[:2]), int(hm24[3:5])
    return "%d:%02d %s" % (h % 12 or 12, m, "AM" if h < 12 else "PM")


def clock12_min(minutes):
    h, m = divmod(int(minutes), 60)
    return "%d:%02d %s" % (h % 12 or 12, m, "AM" if h < 12 else "PM")


def clock24_min(minutes):
    h, m = divmod(int(minutes), 60)
    return "%02d:%02d" % (h, m)


def hm(dt):
    return dt.strftime("%H:%M")


def dist(price_now, level, over, under):
    """'0.43% under the 1h high'"""
    if not price_now or not level:
        return "—"
    g = 100.0 * (price_now / level - 1)
    return "%.2f%% %s" % (abs(g), over if g >= 0 else under)


def report(status, headline, **kw):
    r = {"status": status, "headline": headline, "facts": [], "lines": [], "tables": [], "links": [],
         "notes": [], "raw": None}
    r.update(kw)
    return r


def fact(label, value, hint=None):
    return {"label": label, "value": value, "hint": hint}


def table(title, columns, rows, note=None):
    return {"title": title, "columns": columns, "rows": rows, "note": note}


def link(title, url, meta=None):
    return {"title": title, "url": url, "meta": meta}


# ------------------------------------------------------------------ the run

class RunCancelled(Exception):
    """An unfinished analysis was superseded by its cancellation-token holder."""


def check_cancel(run):
    event = getattr(run, "cancel_event", None)
    if event is not None and event.is_set():
        raise RunCancelled("Analysis superseded by a newer request.")


class Run:
    def __init__(self, run_id, symbol, settings=None, emit=None, pinned=None, kind=None):
        self.id = run_id
        self.symbol = symbol
        self.kind = kind or ("crypto" if is_crypto(symbol) else "stock")
        self.settings = dict(DEFAULT_SETTINGS)
        self.settings.update({k: v for k, v in (settings or {}).items() if v is not None})
        self.emit = emit or (lambda ev: None)
        self.work = os.path.join(SITE, "work", run_id)
        self.trader = os.path.join(self.work, "trader")
        os.makedirs(os.path.join(self.trader, "state"), exist_ok=True)
        self.pinned = pinned                      # naive UTC; testing / replay only
        self.now = pinned or entry.utc_now()      # naive UTC
        _NOW[0] = self.now
        self.local = entry.to_eastern(self.now)   # naive New York
        self.dhaka = dhaka(self.now)
        self.data = {}
        self.reports = {}
        self.dead = None
        self.clock = {}
        self._t0 = {}
        self.write_config()

    def write_config(self):
        with open(os.path.join(SKILLS, "trader-budget", "config.example.json"), encoding="utf-8") as fh:
            cfg = json.load(fh)
        cfg["budget"] = float(self.settings.get("budget") or 5000)
        cfg["max_loss_per_trade_usd"] = float(self.settings.get("max_loss") or 50)
        ua = (self.settings.get("sec_user_agent") or "").strip()
        if ua:
            cfg["sec_user_agent"] = ua
        else:
            cfg.pop("sec_user_agent", None)
        if self.kind == "crypto":
            cfg.update(CRYPTO_CFG, flat_by="23:55")
        config_path = os.path.join(self.trader, "config.json")
        with open(config_path, "w", encoding="utf-8") as fh:
            json.dump(cfg, fh, indent=2)
        try:
            os.chmod(config_path, 0o600)
        except OSError:
            pass

    def say(self, etype, **kw):
        self.emit(dict(kw, t=etype))

    def begin(self, wid):
        self._t0[wid] = time.time()
        self.say("worker", id=wid, status="running")

    def finish(self, wid, rep):
        rep["id"] = wid
        rep["seconds"] = round(time.time() - self._t0.get(wid, time.time()), 1)
        self.reports[wid] = rep
        self.say("worker", id=wid, report=clean(rep))

    def cli(self, wid, args, timeout=120, clock=False):
        """Run one skill's command-line tool in this run's folder."""
        folder, tool = TOOLS[wid]
        cmd = [PY, os.path.join(SKILLS, folder, tool)] + list(args)
        if self.pinned and (wid in ("budget", "risk", "broker") or clock):
            cmd += ["--now", self.local.strftime("%Y-%m-%d %H:%M")]
        try:
            env = os.environ.copy()
            env.pop("SEC_USER_AGENT", None)  # the user-selected value is read from the private per-run config
            p = subprocess.run(cmd, cwd=self.work, capture_output=True, text=True, timeout=timeout, env=env)
        except subprocess.TimeoutExpired:
            return 124, None, "%s did not answer in %d seconds" % (tool, timeout)
        out = (p.stdout or "").strip()
        err = (p.stderr or "").strip()
        doc = None
        if out:
            try:
                doc = json.loads(out)
            except ValueError:
                doc = None
        if doc is None and out and not err:
            err = out
        return p.returncode, doc, err


# ------------------------------------------------------------------ 24/7 crypto session

def use_24_7():
    """The session becomes the whole New York day, in memory only. The installed skills are not edited."""
    day = lambda d: (datetime.time(0, 0), datetime.time(23, 59, 59))  # noqa: E731
    entry.session = day
    exit_mod.session = day
    entry.trading_day = lambda d: (True, "")  # noqa: E731
    tm.OPEN_MIN, tm.CLOSE_MIN, tm.SESSION_BARS = 0, 24 * 60, 288
    tm.NYSE_EARLY_CLOSE = {}  # crypto does not observe NYSE half-days


def restore_nyse():
    entry.session = _NYSE_SESSION
    exit_mod.session = _EXIT_SESSION
    entry.trading_day = _NYSE_TRADING_DAY
    tm.OPEN_MIN, tm.CLOSE_MIN, tm.SESSION_BARS = 9 * 60 + 30, 16 * 60, 78
    tm.NYSE_EARLY_CLOSE = _TM_EARLY_CLOSE


_NYSE_SESSION, _NYSE_TRADING_DAY = entry.session, entry.trading_day
_EXIT_SESSION = exit_mod.session
_TM_EARLY_CLOSE = tm.NYSE_EARLY_CLOSE


# ------------------------------------------------------------------ bars

def chart_5m(sym, rng="5d", now=None):
    """Five-minute Binance USDT candles for crypto; Yahoo for stocks."""
    if is_crypto(sym):
        now = now or entry.utc_now()
        now_ms = entry.ts_of(now) * 1000
        rows = binance.klines(sym, "5m", limit=500, end_ms=now_ms)
        text = binance.chart_text(sym, "5m", rows, now_ms=now_ms)
    else:
        text = entry.yahoo_get(entry.chart_path(sym, rng, "5m"))
    ch = entry.parse_chart(text, sym)
    if ch["symbol"] != entry.yahoo_symbol(sym):
        raise entry.EntryError("the chart holds %s, not %s" % (ch["symbol"], sym))
    return ch


def closed_bars(chart, now_utc):
    """Completed 5-minute bars only (the live tick and the forming bar are left out)."""
    now_ts = entry.ts_of(now_utc)
    data_ts = chart.get("data_time")
    as_of = min(now_ts, int(data_ts)) if isinstance(data_ts, (int, float)) else now_ts
    out = []
    for b in chart["bars"]:
        if b["t"] % INTERVAL or b["t"] + INTERVAL > as_of:
            continue
        out.append(dict(b, et=entry.to_eastern(entry.utc_of(b["t"]))))
    return out


def bar_end(b):
    return entry.to_eastern(entry.utc_of(b["t"] + INTERVAL))


def daily_ohlc(series, now_utc, crypto):
    """[(date, close, high, low)] of settled daily bars, oldest first."""
    t = series.get("t") or []
    hs, ls, cs = series.get("h"), series.get("l"), series.get("c") or []
    today_et = entry.to_eastern(now_utc).date()
    sess = entry.session(today_et)
    local = entry.to_eastern(now_utc)
    today_done = sess is None or local.time() >= sess[1]
    day0 = datetime.datetime(now_utc.year, now_utc.month, now_utc.day, tzinfo=datetime.timezone.utc).timestamp()
    out = {}
    for i, ts in enumerate(t):
        c = cs[i] if i < len(cs) else None
        if ts is None or c is None:
            continue
        h = hs[i] if hs and i < len(hs) and hs[i] is not None else c
        l = ls[i] if ls and i < len(ls) and ls[i] is not None else c
        if crypto:
            if ts >= day0:          # today's UTC bar is still trading
                continue
            d = datetime.datetime.fromtimestamp(ts, datetime.timezone.utc).date()
        else:
            d = entry.to_eastern(entry.utc_of(ts)).date()
            if d > today_et or (d == today_et and not today_done):
                continue
        out[d] = (float(c), float(h), float(l))
    return [(d,) + out[d] for d in sorted(out)]


def outcome_after(bars, trig_bar, side, entry_price, stop, target):
    """What happened after the trigger bar: the stop first, the target, or still open."""
    long = side == "long"
    after = [b for b in bars if b["t"] > trig_bar["t"]]
    for b in after:
        if long:
            if b["l"] <= stop:
                return {"hit": "stop", "time": hm(bar_end(b)), "price": stop, "bars": len(after)}
            if b["h"] >= target:
                return {"hit": "target", "time": hm(bar_end(b)), "price": target, "bars": len(after)}
        else:
            if b["h"] >= stop:
                return {"hit": "stop", "time": hm(bar_end(b)), "price": stop, "bars": len(after)}
            if b["l"] <= target:
                return {"hit": "target", "time": hm(bar_end(b)), "price": target, "bars": len(after)}
    last = after[-1] if after else trig_bar
    risk = abs(entry_price - stop)
    r = ((last["c"] - entry_price) if long else (entry_price - last["c"])) / risk if risk else 0.0
    return {"hit": None, "last_close": last["c"], "last_time": hm(bar_end(last)), "bars": len(after), "open_r": round(r, 3)}


# ------------------------------------------------------------------ worker 1: scanner

def top_crypto(n=15):
    try:
        with open(os.path.join(CRYPTO_ROOT, "trader", "cg-context.json"), encoding="utf-8") as fh:
            ctx = json.load(fh)
    except (OSError, ValueError):
        return [binance.normalize_pair(s) for s in CRYPTO][:n]
    ranked = sorted(ctx.items(), key=lambda kv: -(kv[1].get("vol") or 0))
    return [binance.normalize_pair(s) for s, _ in ranked][:n]


def crypto_level_rows(run, syms, prefetched=None):
    """The last complete UTC hour's 5-minute bars. UTC avoids DST fold ambiguity."""
    hour_start_ts = (entry.ts_of(run.now) // 3600) * 3600
    prev_start_ts = hour_start_ts - 3600
    hour_start = entry.to_eastern(entry.utc_of(hour_start_ts))
    prev_start = entry.to_eastern(entry.utc_of(prev_start_ts))
    rows = []
    for s in syms:
        row = {"symbol": s}
        try:
            if prefetched is not None and s in prefetched:
                ch = prefetched[s]
                if isinstance(ch, Exception):
                    raise ch
            else:
                ch = chart_5m(s, now=run.now)
            bars = closed_bars(ch, run.now)
            prev = [b for b in bars if prev_start_ts <= b["t"] < hour_start_ts]
            if len(prev) != 12 or not bars:
                row["error"] = "only %d of 12 bars in the last completed hour" % len(prev)
                rows.append(row)
                continue
            # Require the complete 5m path from the ATR warm-up through the
            # latest expected close. Missing a current-hour bar could hide a
            # trigger or a subsequent stop/target; skipping it is unsafe.
            last_expected = (entry.ts_of(run.now) // INTERVAL - 1) * INTERVAL
            first_needed = min(prev_start_ts, last_expected - 14 * INTERVAL,
                               hour_start_ts - 14 * INTERVAL)
            needed = range(first_needed, last_expected + INTERVAL, INTERVAL)
            available = {b["t"] for b in bars}
            missing = [t for t in needed if t not in available]
            if missing or bars[-1]["t"] != last_expected:
                row["error"] = "missing or stale 5-minute candles in the ATR/trigger window"
                rows.append(row)
                continue
            hi, lo = max(b["h"] for b in prev), min(b["l"] for b in prev)
            atr, n = exit_mod.atr_of(bars[-15:])
            last = bars[-1]
            after = [b for b in bars if b["t"] >= hour_start_ts]
            row.update(last=last["c"], last_time=hm(bar_end(last)), hi=hi, lo=lo, atr=atr, atr_n=n,
                       long_trig=next((b for b in after if b["c"] > hi), None),
                       short_trig=next((b for b in after if b["c"] < lo), None),
                       gap_long=100.0 * (last["c"] / hi - 1), gap_short=100.0 * (last["c"] / lo - 1))
            if s == run.symbol:
                run.data["crypto"] = dict(chart=ch, bars=bars, prev=prev, hi=hi, lo=lo, atr=atr, atr_n=n,
                                          last=last, hour_start=hour_start, prev_start=prev_start,
                                          hour_start_ts=hour_start_ts)
        except Exception as e:  # noqa: BLE001
            row["error"] = str(e)[:140]
        rows.append(row)
    return rows


def w_scanner(run):
    sym = run.symbol
    provider = "Binance Spot" if run.kind == "crypto" else "Yahoo"
    quote_note = None
    snapshot = None
    try:
        if run.kind == "crypto":
            # Check the clock and the selected market concurrently, before any
            # result can use these inputs. A historical run must not be future.
            if run.pinned and run.now > entry.utc_now() + datetime.timedelta(seconds=150):
                raise binance.BinanceError("The requested historical replay time is in the future.")
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                f_clock = pool.submit(binance.check_exchange_clock)
                f_pair = pool.submit(binance.validate_pair, sym)
                f_clock.result(); f_pair.result()
            now_ms = entry.ts_of(run.now) * 1000
            # 5m and all four actual Binance timeframes are independent
            # requests. Fetch them in parallel, not one after another. The
            # daily rows still feed both the scanner and 1d trend evaluation.
            pool = concurrent.futures.ThreadPoolExecutor(max_workers=6)
            try:
                f_daily = pool.submit(binance.klines, sym, "1d", limit=181, end_ms=now_ms)
                f_chart = pool.submit(chart_5m, sym, now=run.now)
                f_frames = {iv: pool.submit(binance.klines, sym, iv, limit=mtf.FETCH_LIMIT, end_ms=now_ms)
                            for iv in ("1h", "2h", "4h")}
                f_quote = pool.submit(binance.quote, sym) if not run.pinned else None
                # Do not block the live decision indefinitely on an exchange
                # stall. Missing/late candles fail closed rather than voting.
                deadline = time.monotonic() + FAST_CHECK_SECONDS
                def ready(future):
                    try:
                        return future.result(timeout=max(0.001, deadline - time.monotonic()))
                    except concurrent.futures.TimeoutError as exc:
                        raise binance.BinanceError("Binance candle response exceeded the fast-check limit.") from exc
                candles = ready(f_daily)
                try:
                    fast_chart = ready(f_chart)
                except Exception as exc:  # a missing 5m chart blocks an entry, not other frames
                    fast_chart = exc
                fast_frames, fast_errors = {"1d": candles}, {}
                for iv, future in f_frames.items():
                    try:
                        fast_frames[iv] = ready(future)
                    except Exception as exc:
                        fast_errors[iv] = str(exc)[:180] or "Binance candles were unavailable."
                # A quote is optional here and has its own live stream; never
                # delay the decision waiting for its REST snapshot.
                if f_quote is not None:
                    if f_quote.done():
                        try:
                            snapshot = f_quote.result()
                            run.data["initial_quote"] = snapshot
                        except Exception as exc:
                            quote_note = "Binance last-trade snapshot unavailable: %s" % str(exc)[:140]
                    else:
                        quote_note = "Initial REST quote was still loading; the independent live quote updates separately."
            finally:
                pool.shutdown(wait=False, cancel_futures=True)
            text = binance.chart_text(sym, "1d", candles, quote_snapshot=snapshot, now_ms=now_ms)
        else:
            text = scanner.yahoo_get(scanner.chart_path(sym, "6mo", "1d"))
        series = scanner.parse_chart(text, sym)
    except Exception as e:  # noqa: BLE001
        msg = str(e)
        if msg.startswith("no data for %s: " % sym):
            msg = msg[len("no data for %s: " % sym):]
        if run.kind == "stock" and "No data found" in msg:
            msg = "Yahoo does not know this ticker (no data found: it may be delisted, or the symbol is wrong)"
        run.dead = "%s has no usable daily data for %s: %s" % (provider, sym, msg[:180])
        return report("error", run.dead)
    meta = series.get("meta") or {}
    currency = str(meta.get("currency") or "").upper()
    instrument = str(meta.get("instrumentType") or "").upper()
    exchange_tz = str(meta.get("exchangeTimezoneName") or "")
    expected_currency = "USDT" if run.kind == "crypto" else "USD"
    if (currency and currency != expected_currency) or (run.kind == "crypto" and currency != "USDT"):
        run.dead = "%s reports %s in %s, not %s; analysis is blocked." % (provider, sym, currency or "unknown currency", expected_currency)
        return report("blocked", run.dead)
    if run.kind == "crypto" and instrument != "CRYPTOCURRENCY":
        run.dead = "%s is not identified as Binance Spot crypto; analysis is blocked." % sym
        return report("blocked", run.dead)
    if run.kind == "stock" and (instrument and instrument not in ("EQUITY", "ETF") or
                                exchange_tz and exchange_tz != "America/New_York"):
        run.dead = ("%s is not identified as a US-session stock or ETF by Yahoo (%s, %s). "
                    "This strategy uses NYSE hours only." % (sym, instrument or "unknown type", exchange_tz or "unknown timezone"))
        return report("blocked", run.dead)
    live = (snapshot or {}).get("price") if run.kind == "crypto" else meta.get("regularMarketPrice")
    live_ts = (snapshot or {}).get("trade_time_ms", 0) / 1000 if run.kind == "crypto" else meta.get("regularMarketTime")
    ohlc = daily_ohlc(series, run.now, run.kind == "crypto")
    if len(ohlc) < scanner.MIN_DAILY_BARS:
        run.dead = "%s has only %d settled daily bars for %s; the scanner's rules need %d." % (
            provider, len(ohlc), sym, scanner.MIN_DAILY_BARS)
        return report("error", run.dead)
    closes = [x[1] for x in ohlc]
    tags, nums = scanner.find_setups(closes)          # the scanner skill's own rule
    last_date, last_close = ohlc[-1][0], ohlc[-1][1]
    atr_d, atr_n = exit_mod.atr_of([{"h": x[2], "l": x[3], "c": x[1]} for x in ohlc[-15:]])
    run.data["daily"] = {"tags": tags, "nums": nums, "last_date": last_date.isoformat(), "last_close": last_close,
                         "atr": atr_d, "live": live, "live_ts": live_ts}
    ref = live if live else last_close
    facts = [
        fact("Last settled close", money(last_close), last_date.isoformat() + (" (UTC day)" if run.kind == "crypto" else "")),
        fact("Latest quote", money(live), stamp(entry.utc_of(live_ts)) if live_ts else "timestamp unavailable"),
        fact("Daily setup", ", ".join(SETUP_NAMES.get(t, t) for t in tags) if tags else "none"),
        fact("RSI(14), daily", "%.1f" % nums["rsi"] if nums["rsi"] is not None else "—"),
        fact("20-day high", money(nums["high20"]), "%s from %s" % (pct(100.0 * (ref / nums["high20"] - 1)), "the latest quote" if live else "the last settled close")),
        fact("20-day average", money(nums["ma20"]), "%s from %s" % (pct(100.0 * (ref / nums["ma20"] - 1)), "the latest quote" if live else "the last settled close")),
        fact("10-day run", pct(nums["run_pct"], 1)),
        fact("5-day range", pct(nums["range5_pct"], 1, sign=False)),
        fact("Daily ATR(14)", money(atr_d), "%.2f%% of the last close, %d bars" % (100.0 * atr_d / last_close, atr_n)),
    ]
    if tags:
        head = "%s: %s." % (sym, ", ".join(SETUP_NAMES.get(t, t) for t in tags))
    else:
        head = "%s has no daily setup right now." % sym
    head += " RSI(14) %.1f; last settled close %s (%s)." % (nums["rsi"], money(last_close), last_date.isoformat())
    lines = ["The scanner's daily rules were run on settled closes only, so today's unfinished bar cannot fake a signal."]
    tables, notes = [], []
    raw = {"symbol": sym, "setups": tags, "numbers": nums, "last_settled_close": last_close,
           "last_settled_date": last_date.isoformat(), "daily_atr14": atr_d, "live_price": live}
    if run.kind == "stock":
        try:
            with open(os.path.join(STOCK_ROOT, "watchlist.json"), encoding="utf-8") as fh:
                wl = json.load(fh)
            hits = wl.get("hits") or []
            rank = next((i for i, h in enumerate(hits, 1) if str(h.get("symbol", "")).upper().replace(".", "-") == sym), None)
            as_of = wl.get("as_of") or "the last saved scan"
            if rank:
                lines.append("In the last full-market scan (%s) %s was #%d of %d hits by dollars traded." % (as_of, sym, rank, len(hits)))
            else:
                lines.append("Not among the %d hits of the last full-market scan (%s)." % (len(hits), as_of))
            raw["watchlist"] = {"as_of": as_of, "rank": rank, "hits": len(hits)}
        except (OSError, ValueError):
            pass
        notes.append("The full-market ranking is a saved scan, not a fresh scan of every stock; "
                     "the numbers above for %s were fetched for this run." % sym)
    else:
        # Scan the selected pair only. Real 1h/2h/4h Binance candles are
        # fetched alongside the already-fetched 1d candles; no forming candle
        # or future bar is allowed to contribute to the trend filter.
        rows = crypto_level_rows(run, [sym], prefetched={sym: fast_chart})
        run.data["peer_rows"] = rows
        try:
            multiple = mtf.combine_rows(now_ms, fast_frames, fast_errors)
        except Exception as ex:  # noqa: BLE001; preserve the daily scan but fail the confluence closed
            multiple = mtf.combine([], now_ms)
            for frame in multiple["frames"]:
                frame["reason"] = "Multi-timeframe analysis failed: %s" % str(ex)[:120]
        run.data["mtf"] = multiple
        facts.append(fact("Higher-timeframe bias", multiple["bias"],
                          "%d bullish, %d bearish, %d neutral · %d of 4 available"
                          % (multiple["bullish"], multiple["bearish"], multiple["neutral"], multiple["available"])))
        mtf_rows = []
        for frame in multiple["frames"]:
            if frame["status"] != "done":
                mtf_rows.append([frame["interval"], "UNAVAILABLE", "—", "—", "—", frame.get("reason")])
                continue
            last_frame = frame["last"]
            mtf_rows.append([frame["interval"], frame["trend"], money(last_frame["close"]), money(frame["ema20"]),
                             frame["slope"], stamp(parse_iso(last_frame["closed_utc"]))])
        tables.append(table("Closed higher-timeframe candles", ["Timeframe", "Trend", "Close", "EMA20", "EMA 3-bar slope", "Closed"],
                            mtf_rows, "Binance UTC candles, not independent votes. All four must be available; 3 matching trends filter the separate 5m entry."))
        lines.append("The higher-timeframe EMA20 filter is independent of the bundled skills and has not been backtested by the 5-minute Time Machine.")
        if multiple["status"] != "complete":
            notes.append("At least one higher timeframe is unavailable or stale: the final crypto direction will be NO DATA until all four can be checked.")
        lines.append("The hourly breakout levels below are computed for the selected coin only.")
        body = []
        for r in rows:
            if "error" in r:
                body.append([r["symbol"], r["error"], "", "", "", "", ""])
                continue
            def cell(trig, level, gap):
                if trig:
                    return "TRIGGERED %s at %s" % (hm(bar_end(trig)), money(trig["c"]))
                return "waiting, " + dist(r["last"], level, "over", "under")
            body.append([r["symbol"] + (" ◀" if r["symbol"] == sym else ""), money(r["last"]), money(r["hi"]),
                         money(r["lo"]), money(r["atr"]), cell(r["long_trig"], r["hi"], r["gap_long"]),
                         cell(r["short_trig"], r["lo"], r["gap_short"])])
        tables.append(table("Previous complete hour", ["Coin", "Last close", "1h high", "1h low", "ATR(14) 5m",
                                                         "Long: close above 1h high", "Short: close below 1h low"],
                            body, "Binance Spot/USDT candles; levels roll hourly and can be stale or interrupted."))
        raw["levels"] = [clean({k: v for k, v in r.items() if k not in ("long_trig", "short_trig")}) for r in rows]
        notes.append("Binance Spot prices and candles are quoted in USDT, not USD; USDT can deviate from USD.")
        if quote_note:
            notes.append(quote_note)
    return report("done", head, facts=facts, lines=lines, tables=tables, notes=notes, raw=raw)


# ------------------------------------------------------------------ worker 2: news

def w_news(run):
    if run.dead:
        return report("skipped", "Skipped: %s" % run.dead)
    sym = run.symbol
    if run.kind == "crypto":
        return report("skipped", "Crypto news is not configured for Binance Spot pairs.",
                      notes=["The stock-oriented Yahoo news/quote tool is not substituted for USDT data; "
                             "no verified pair-specific news source is configured."])
    ua = (run.settings.get("sec_user_agent") or "").strip()
    args = ["--tickers", sym, "--hours", "24", "--dry-run", "--json", "--state", "trader/state/news.json"]
    use_sec = bool(ua) and run.kind == "stock"
    if not use_sec:
        args.append("--no-sec")  # when enabled, the skill reads this run's private config
    rc, doc, err = run.cli("news", args, timeout=90)
    if doc is None:
        return report("error", "The news skill did not answer: %s" % (err or "exit %d" % rc)[:200])
    items = sorted(doc.get("items") or [], key=lambda it: it.get("time") or "", reverse=True)
    moves = doc.get("moves") or []
    mv = moves[0] if moves else None
    facts, lines, notes = [], [], []
    if mv:
        facts.append(fact("Price", money(mv.get("price")), "%s vs the previous close %s" % (pct(mv.get("pct")), money(mv.get("prev_close")))))
        facts.append(fact("Quote time", stamp(parse_iso(mv.get("time"))), "Dhaka; free Yahoo data"))
    facts.append(fact("Headlines, last 24 h", str(len(items))))
    kinds = {}
    for it in items:
        kinds[it.get("kind") or "headline"] = kinds.get(it.get("kind") or "headline", 0) + 1
    if kinds:
        facts.append(fact("By kind", ", ".join("%d %s" % (v, k.replace("-", " ")) for k, v in sorted(kinds.items()))))
    head = "%d headline%s in the last 24 hours" % (len(items), "" if len(items) == 1 else "s")
    if mv and mv.get("pct") is not None:
        head += "; price %s vs the previous close." % pct(mv.get("pct"))
    else:
        head += "."
    rows = []
    for it in items[:20]:
        when = parse_iso(it.get("time"))
        rows.append([stamp(when) if when else "—", it.get("source") or "—",
                     {"text": it.get("title") or "(no title)", "url": it.get("link")},
                     ", ".join(it.get("touches") or []) or sym])
    tables = [table("Newest first", ["Time", "Source", "Headline", "Ticker"], rows)] if rows else []
    if len(items) > 20:
        notes.append("Showing the 20 newest of %d; all %d are in the raw JSON." % (len(items), len(items)))
    for n in doc.get("notes") or []:
        notes.append(n)
    if run.kind == "stock" and not use_sec:
        notes.append("SEC 8-K filings are not checked: no SEC User-Agent is set (Settings).")
    lines.append("Headlines are leads, not facts: the news skill does not judge whether a story is true or already priced in.")
    return report("done", head, facts=facts, lines=lines, tables=tables, notes=notes, raw=doc)


# ------------------------------------------------------------------ worker 3: entry

def _entry_trigger_bar(res):
    trig = res.get("trigger")
    if not trig:
        return None
    for b in res.get("_bars") or []:
        if hm(b["end"]) == trig.get("close_time"):
            return b
    return None


def _stock_recap(run, cfg):
    """The pack's rule on the previous trading day, replayed at that day's close."""
    day = run.local.date() - datetime.timedelta(days=1)
    for _ in range(12):
        if entry.trading_day(day)[0]:
            break
        day -= datetime.timedelta(days=1)
    sess = entry.session(day)
    if not sess:
        return None
    now_utc = entry.eastern_to_utc(datetime.datetime.combine(day, sess[1]))
    chart = entry.get_chart(run.symbol, "5m", day, None, run.local.date())
    res = entry.evaluate(chart, now_utc, setup="orb", or_minutes=15, interval="5m", cfg=cfg)
    label = day.strftime("%a %Y-%m-%d")
    if res["status"] == "triggered":
        orr = res["opening_range"]
        try:
            c = exit_mod.compute(res["trigger"]["price"], "or_mid", None, "r", TARGET_R, orr["high"], orr["low"])
            stop, target = float(c["stop"]), float(c["target"])
        except exit_mod.PlanError as e:
            return "%s (replay): triggered at %s, but the exit rule refused the plan: %s" % (label, res["trigger"]["time"], e)
        bar = _entry_trigger_bar(res)
        out = outcome_after(res.get("_bars") or [], bar, "long", res["trigger"]["price"], stop, target) if bar else {"hit": None}
        if out["hit"] == "stop":
            tail = "the stop %s was hit at %s" % (money(stop), out["time"])
        elif out["hit"] == "target":
            tail = "the target %s was reached at %s" % (money(target), out["time"])
        else:
            tail = "neither stop nor target was hit; it closed at %s" % money(res["last"]["close"] if res.get("last") else None)
        return ("%s (replay, not live): the 9:30-9:45 range was %s / %s. The %s bar closed above it at %s. "
                "Stop %s, target %s: %s." % (label, money(orr["high"]), money(orr["low"]), res["trigger"]["time"],
                                             money(res["trigger"]["price"]), money(stop), money(target), tail))
    orr = res.get("opening_range")
    if orr:
        return "%s (replay, not live): the 9:30-9:45 range was %s / %s and no 5-minute bar closed above it by the %s ET cutoff." % (
            label, money(orr["high"]), money(orr["low"]), res.get("no_entries_after") or "15:30")
    return "%s (replay, not live): %s" % (label, res.get("reason") or res["status"])


def entry_stock(run):
    sym = run.symbol
    cfg = entry.read_config(os.path.join(run.trader, "config.json"))
    day = run.local.date()
    today = entry.to_eastern(entry.utc_now()).date() if run.pinned else day
    try:
        chart = entry.get_chart(sym, "5m", day, None, today)
    except Exception as e:  # noqa: BLE001
        return report("error", "Yahoo has no 5-minute bars for %s: %s" % (sym, str(e)[:160]))
    res = entry.evaluate(chart, run.now, setup="orb", or_minutes=15, interval="5m", cfg=cfg)
    run.data["entry"] = res
    entry.write_json(os.path.join(run.trader, "entry.json"), entry.entry_doc(res, run.now))
    status, phase = res["status"], res.get("phase")
    orr = res.get("opening_range")
    trig = res.get("trigger")
    last = res.get("last")
    facts = [fact("Now, New York", run.local.strftime("%a %Y-%m-%d %H:%M"),
                  "range 09:30-09:45, entry cutoff %s ET" % (res.get("no_entries_after") or "15:30"))]
    if orr:
        facts.append(fact("Opening range", "%s / %s" % (money(orr["high"]), money(orr["low"])),
                          "%d of %d bars" % (orr.get("bars", 0), orr.get("of", 3))))
    if res.get("level") is not None:
        facts.append(fact("Level to beat", money(res["level"]), "a 5-minute close above it"))
    if trig:
        facts.append(fact("Trigger", "%s at %s" % (trig["time"], money(trig["price"])),
                          "%s over the level%s" % (pct(trig.get("pct_over")), ", volume %.2fx the range" % trig["volume_x"] if trig.get("volume_x") else "")))
    if last:
        facts.append(fact("Last closed bar", "%s at %s" % (money(last["close"]), clock12(last["bar_start"]) + " bar"),
                          "%s vs the level" % pct(last.get("vs_level_pct"))))
    if res.get("forming"):
        facts.append(fact("Forming bar", money(res["forming"]["price"]), "closes %s" % res["forming"]["closes"]))
    lines = [res.get("reason") or ""]
    for k in ("lag_note", "data_note"):
        if res.get(k):
            lines.append(res[k])
    notes = []
    if status == "triggered":
        head = "TRIGGERED: the %s bar closed above the range high %s at %s." % (trig["time"], money(res["level"]), money(trig["price"]))
    elif status == "waiting" and phase == "open":
        head = "WAITING: the last closed bar is %s, %s the range high %s." % (
            money(last["close"]), dist(last["close"], res["level"], "over", "under"), money(res["level"]))
    elif status == "waiting" and phase == "forming":
        head = "RANGE FORMING: %d of 3 bars closed; the range is set at 9:45 AM ET." % (orr or {}).get("bars", 0)
    elif status == "waiting" and phase == "pre-open":
        head = "NOT OPEN YET: the NYSE opens at 9:30 AM ET and the 15-minute range is set at 9:45 AM."
    elif status == "expired":
        head = "EXPIRED: no close above the range high by the %s ET cutoff." % (res.get("no_entries_after") or "15:30")
    else:
        head = "%s: %s" % (status.upper(), res.get("reason") or "no bars")
    if phase in ("pre-open", "closed") and status != "triggered":
        try:
            recap = _stock_recap(run, cfg)
        except Exception as e:  # noqa: BLE001
            recap = "The previous session could not be replayed: %s" % str(e)[:120]
        if recap:
            lines.append(recap)
            run.data["recap"] = recap
        if res.get("next_open"):
            facts.append(fact("Next open", res["next_open"] + " ET", "the range is set 15 minutes later"))
    elif not run.clock.get("open") and run.clock.get("next_open"):
        facts.append(fact("Next open", run.clock["next_open"] + " ET", "the range is set 15 minutes later"))
    if phase == "after-close" and status in ("triggered", "expired"):
        lines.append("This is the finished session of %s, not a live setup: the market has closed." % res["date"])
    return report("done" if status in ("triggered", "waiting", "expired") else "blocked", head, facts=facts, lines=lines,
                  notes=notes, raw=entry.public(res))


def entry_crypto(run):
    d = run.data.get("crypto")
    if not d:
        rows = run.data.get("peer_rows") or []
        reason = rows[0].get("error") if rows else "the level scan could not read it"
        return report("error", "No usable intraday bars for %s: %s." % (run.symbol, reason))
    sym = run.symbol
    hour_start, prev_start = d["hour_start"], d["prev_start"]
    hs_ts = d["hour_start_ts"]
    chart_hour = dict(d["chart"], bars=[b for b in d["bars"] if b["t"] >= hs_ts])
    res = entry.evaluate(chart_hour, run.now, setup="level", interval="5m", level=d["hi"], cfg=CRYPTO_CFG)
    res_orb = entry.evaluate(dict(d["chart"], bars=d["bars"]), run.now, setup="orb", or_minutes=15, interval="5m", cfg=CRYPTO_CFG)
    run.data["entry"] = res
    run.data["orb"] = res_orb
    long_bar = _entry_trigger_bar(res)
    hour_bars = res.get("_bars") or []
    # The synthetic short mirror observes the same configured entry window as
    # the installed long-side skill; do not create a new signal after cutoff.
    short_bar = next((b for b in hour_bars if b["c"] < d["lo"]
                      and datetime.time(0, 15) <= b["end"].time() <= datetime.time(23, 30)), None)
    d["long_trig"], d["short_trig"] = long_bar, short_bar
    last = d["last"]
    facts = [
        fact("Rule", "Long: first 5-minute close above the last hour's high", "short is the mirror; levels roll hourly"),
        fact("Last completed hour", "%s-%s ET" % (prev_start.strftime("%H:%M"), hour_start.strftime("%H:%M")), "%d bars" % len(d["prev"])),
        fact("1h high / 1h low", "%s / %s" % (money(d["hi"]), money(d["lo"]))),
        fact("Last closed bar", "%s at %s ET" % (money(last["c"]), hm(bar_end(last))), stamp(entry.utc_of(last["t"] + INTERVAL))),
        fact("ATR(14), 5-minute", money(d["atr"]), "%d bars" % d["atr_n"]),
    ]
    if long_bar:
        facts.append(fact("Long trigger", "TRIGGERED %s ET at %s" % (hm(bar_end(long_bar)), money(long_bar["c"]))))
    else:
        facts.append(fact("Long trigger", "waiting", dist(last["c"], d["hi"], "over", "under") + " the 1h high"))
    if short_bar:
        facts.append(fact("Short trigger", "TRIGGERED %s ET at %s" % (hm(bar_end(short_bar)), money(short_bar["c"]))))
    else:
        facts.append(fact("Short trigger", "waiting", dist(last["c"], d["lo"], "over", "under") + " the 1h low"))
    orr = res_orb.get("opening_range")
    orb_bars = [b for b in (res_orb.get("_bars") or []) if b.get("slot", 99) < 3]
    if orr and orb_bars:
        # The stock tool's public opening range rounds to cents. Preserve the
        # actual Binance candle precision for crypto display and comparison.
        facts.append(fact("Pack's opening-range rule, today", "%s: range %s / %s" % (res_orb["status"].upper(),
                          money(max(b["h"] for b in orb_bars)), money(min(b["l"] for b in orb_bars))),
                          "first 15 minutes of the New York day"))
    if long_bar and short_bar:
        head = "Both sides triggered this hour: long at %s, short at %s (a whipsaw)." % (hm(bar_end(long_bar)), hm(bar_end(short_bar)))
    elif long_bar:
        head = "LONG TRIGGERED: the %s ET bar closed above the 1h high %s at %s." % (hm(bar_end(long_bar)), money(d["hi"]), money(long_bar["c"]))
    elif short_bar:
        head = "SHORT TRIGGERED (mirror): the %s ET bar closed below the 1h low %s at %s." % (hm(bar_end(short_bar)), money(d["lo"]), money(short_bar["c"]))
    else:
        head = "WAITING: last close %s, %s the 1h high %s and %s the 1h low %s." % (
            money(last["c"]), dist(last["c"], d["hi"], "over", "under"), money(d["hi"]),
            dist(last["c"], d["lo"], "over", "under"), money(d["lo"]))
    lines = ["The long trigger is evaluated on unrounded Binance Spot/USDT five-minute closes; the short is a separate mirror.",
             "A 5m trigger here is only one condition. The final crypto signal also needs the matching higher-timeframe filter."]
    notes = ["The entry skill's long-level status is %s. Its stock-formatted, cent-rounded reason is omitted; "
             "the facts above use the original USDT candle prices." % res["status"].upper()]
    public = entry.public(res)
    for key in ("reason", "lag_note", "data_note", "forming", "calendar_known"):
        public.pop(key, None)
    public["currency"] = "USDT"
    public["level"] = d["hi"]
    if public.get("last"):
        public["last"] = dict(public["last"], close=last["c"])
    if public.get("trigger") and long_bar:
        public["trigger"] = dict(public["trigger"], price=long_bar["c"], close=long_bar["c"])
    public["display_note"] = "Price fields reconstructed at original Binance precision; stock-format reason omitted."
    return report("done", head, facts=facts, lines=lines, notes=notes, raw=public)


def w_entry(run):
    if run.dead:
        return report("skipped", "Skipped: %s" % run.dead)
    if run.kind == "crypto":
        return entry_crypto(run)
    return entry_stock(run)


# ------------------------------------------------------------------ worker 4: exit

def _ns(**kw):
    base = dict(symbol=None, side="buy", entry=None, or_high=None, or_low=None, date=None, time=None, entry_bar=None,
                interval=None, setup=None, or_minutes=15, stop="or-mid", target="2R", config=None, offline=None,
                now=None, flat_by=None, from_path=None)
    base.update(kw)
    return types.SimpleNamespace(**base)


def manual_plan(sym, side, entry_price, stop_price, day, close_time, now):
    """The pack's rule (1.5 x ATR stop, 2R target) at full precision, for prices its cent rounding cannot hold."""
    long = side == "long"
    e, s = round(float(entry_price), 14), round(float(stop_price), 14)
    risk = (e - s) if long else (s - e)
    t = round(e + TARGET_R * risk, 14) if long else round(e - TARGET_R * risk, 14)
    if min(e, s, t, risk) <= 0:
        raise ValueError("entry, stop, target and risk must be positive at available precision")
    return {"created_by": "trader-exit rule (arithmetic only)", "symbol": sym, "side": "buy" if long else "sell",
            "date": day, "setup": "level", "entry": e, "entry_time": close_time, "entry_bar": None, "interval": "5m",
            "opening_range": None, "stop": s, "stop_rule": "price",
            "stop_label": "1.5 x ATR(14) %s the entry" % ("under" if long else "above"),
            "target": t, "target_r": TARGET_R, "target_label": "2R (two times the risk)",
            "risk_per_share": round(risk, 14), "reward_risk": TARGET_R, "flat_by": "23:55", "stop_detail": "",
            "created_at": entry.iso(now), "note": exit_mod.NOTE}


def exit_stock(run):
    res = run.data.get("entry")
    if not res:
        return report("skipped", "Skipped: the entry worker had no bars to work with.")
    sym = run.symbol
    cfg_path = os.path.join(run.trader, "config.json")
    status, phase = res["status"], res.get("phase")
    plan, mode, warns = None, None, []
    try:
        if status == "triggered":
            a = _ns(from_path=os.path.join(run.trader, "entry.json"), config=cfg_path)
            plan, warns = exit_mod.build_plan(a, run.now)
            mode = "triggered"
        elif status == "waiting" and phase == "open" and res.get("opening_range"):
            orr = res["opening_range"]
            a = _ns(symbol=sym, entry=res["level"], or_high=orr["high"], or_low=orr["low"], date=res["date"],
                    interval="5m", setup="orb", or_minutes=orr.get("minutes", 15), config=cfg_path)
            plan, warns = exit_mod.build_plan(a, run.now)
            mode = "conditional"
    except exit_mod.PlanError as e:
        return report("blocked", "The exit skill refused the plan: %s" % e, raw={"error": str(e)})
    if not plan:
        why = {"forming": "the opening range is not set yet (9:45 AM ET)", "pre-open": "the market has not opened",
               "closed": "the market is closed", "after-cutoff": "the %s ET entry cutoff has passed" % (res.get("no_entries_after") or "15:30"),
               "after-close": "the session is over"}.get(phase, res.get("reason") or status)
        return report("skipped", "No plan yet: %s." % why,
                      lines=["The exit skill plans from a triggered entry or from a finished opening range."],
                      raw=entry.public(res))
    with open(os.path.join(run.trader, "plan.json"), "w", encoding="utf-8") as fh:
        json.dump(clean(plan), fh, indent=2)
    out = None
    if mode == "triggered":
        bar = _entry_trigger_bar(res)
        if bar:
            out = outcome_after(res.get("_bars") or [], bar, "long", plan["entry"], plan["stop"], plan["target"])
    run.data.update(plan=plan, plan_mode=mode, plan_warnings=warns, plan_outcome=out)
    risk_pct = 100.0 * plan["risk_per_share"] / plan["entry"]
    facts = [
        fact("Entry", money(plan["entry"]), plan.get("entry_time") or "only if the level breaks"),
        fact("Stop", money(plan["stop"]), plan.get("stop_label")),
        fact("Target (the close)", money(plan["target"]), plan.get("target_label")),
        fact("Risk a share", money(plan["risk_per_share"]), "%.2f%% of the entry" % risk_pct),
        fact("Reward : risk", "%.2f" % plan["reward_risk"]),
        fact("Flat by", plan["flat_by"] + " ET", "win or lose: no overnight hold"),
    ]
    lines = []
    if mode == "triggered":
        head = "Long %s at %s: stop %s (%s), target %s (%s)." % (
            money(plan["entry"]), plan.get("entry_time") or "", money(plan["stop"]), plan.get("stop_label"),
            money(plan["target"]), plan.get("target_label"))
        if out and out["hit"] == "stop":
            lines.append("Since the trigger, the %s ET bar has already hit the stop %s." % (out["time"], money(plan["stop"])))
        elif out and out["hit"] == "target":
            lines.append("Since the trigger, the %s ET bar has already reached the target %s." % (out["time"], money(plan["target"])))
        elif out:
            lines.append("In available bars, neither level was touched: last close %s at %s ET (%+.2fR); hypothetical only." % (money(out["last_close"]), out["last_time"], out["open_r"]))
    else:
        head = "If a 5-minute bar closes above %s: stop %s (range midpoint), target %s (2R)." % (
            money(plan["entry"]), money(plan["stop"]), money(plan["target"]))
        lines.append("This is a plan ahead, not an order: the entry is the trigger bar's close, which will be at or above %s." % money(plan["entry"]))
    for w in warns:
        lines.append(w)
    return report("done", head, facts=facts, lines=lines, raw=clean(plan))


def exit_crypto(run):
    d = run.data.get("crypto")
    if not d:
        return report("skipped", "Skipped: no intraday bars for %s." % run.symbol)
    sym, day = run.symbol, run.local.date().isoformat()
    last, atr = d["last"], d["atr"]
    close_hm = hm(bar_end(last))
    close_time = clock12(close_hm)
    plans = []

    def add(key, side, state, label, entry_price, trig_bar=None):
        # For an already-triggered signal, use only bars available at the
        # trigger. Using today's latest ATR would rewrite its stop afterwards.
        plan_atr = atr
        if trig_bar is not None:
            through_trigger = [b for b in d["bars"] if b["t"] <= trig_bar["t"]]
            plan_atr, _ = exit_mod.atr_of(through_trigger[-15:])
        risk = K_ATR * plan_atr
        note = ""
        ct = clock12(hm(bar_end(trig_bar))) if trig_bar is not None else close_time
        if side == "long":
            stop_raw = entry_price - risk
            rounded_stop = tm.cents_away(stop_raw, True)
            cent_safe = (entry_price >= 1 and risk > 0 and abs(round(entry_price, 2) - entry_price) < 1e-9
                         and abs(rounded_stop - stop_raw) <= risk * 0.01)
            if cent_safe:
                plan, err = _long_via_exit(sym, entry_price, rounded_stop, day, ct, run.now)
                note = "Built by the exit skill (it rounds to the cent)."
                if plan is None:
                    plans.append({"key": key, "side": side, "state": state, "label": label, "entry": entry_price,
                                  "refused": err})
                    return None
            else:
                try:
                    plan = manual_plan(sym, "long", entry_price, stop_raw, day, ct, run.now)
                except ValueError as ex:
                    plans.append({"key": key, "side": side, "state": state, "label": label,
                                  "entry": entry_price, "refused": str(ex)})
                    return None
                note = ("The stock exit tool rounds to cents; Binance pair precision needs more, so the same "
                        "1.5 x ATR(14) stop and 2R rule is applied independently at higher precision.")
        else:
            try:
                plan = manual_plan(sym, "short", entry_price, entry_price + risk, day, ct, run.now)
            except ValueError as ex:
                plans.append({"key": key, "side": side, "state": state, "label": label,
                              "entry": entry_price, "refused": str(ex)})
                return None
            note = "The pack plans longs only: this short is the mirror (stop 1.5 x ATR(14) above, target 2R below)."
        plan = dict(plan, entry_time=ct, quote_currency="USDT", price_source="Binance Spot")
        out = None
        if trig_bar is not None:
            out = outcome_after(d["bars"], trig_bar, side, plan["entry"], plan["stop"], plan["target"])
        p = {"key": key, "side": side, "state": state, "label": label, "plan": plan, "entry": plan["entry"],
             "stop": plan["stop"], "target": plan["target"], "risk": plan["risk_per_share"], "atr_at_plan": plan_atr,
             "risk_pct": 100.0 * plan["risk_per_share"] / plan["entry"], "via": note, "outcome": out,
             "entry_min": tm.parse_clock(ct, "entry_time"), "refused": None}
        plans.append(p)
        return p

    lt, st = d.get("long_trig"), d.get("short_trig")
    if lt:
        add("long_trig", "long", "triggered", "LONG triggered at %s ET" % hm(bar_end(lt)), lt["c"], lt)
    else:
        add("long_level", "long", "conditional", "LONG only if a 5-minute bar closes above %s" % money(d["hi"]), d["hi"])
    if st:
        add("short_trig", "short", "triggered", "SHORT triggered at %s ET (mirror)" % hm(bar_end(st)), st["c"], st)
    else:
        add("short_level", "short", "conditional", "SHORT only if a 5-minute bar closes below %s" % money(d["lo"]), d["lo"])
    if not lt:
        add("long_now", "long", "whatif", "LONG at the current price (what-if)", last["c"])
    if not st:
        add("short_now", "short", "whatif", "SHORT at the current price (what-if, mirror)", last["c"])
    run.data["plans"] = plans
    ok = [p for p in plans if p.get("plan")]
    rows = []
    for p in plans:
        if p.get("refused"):
            rows.append([p["label"], money(p["entry"]), "—", "—", "refused: " + p["refused"][:80]])
            continue
        rows.append([p["label"], money(p["entry"]), money(p["stop"]), money(p["target"]),
                     "%s (%.2f%%)" % (money(p["risk"]), p["risk_pct"])])
    facts = [fact("Stop rule", "1.5 x ATR(14) of 5-minute bars", "current ATR %s; triggered plans use ATR at trigger" % money(atr)),
             fact("Target rule", "2R (two times the risk)"),
             fact("Flat by", "23:55 ET", "the pack holds no position overnight")]
    lines = ["These are 5m candidate plans, not necessarily confirmed higher-timeframe signals."]
    for p in ok:
        if p["state"] == "triggered":
            o = p["outcome"] or {}
            if o.get("hit") == "stop":
                lines.append("%s: the stop was already hit at %s ET." % (p["label"], o["time"]))
            elif o.get("hit") == "target":
                lines.append("%s: the target was already reached at %s ET." % (p["label"], o["time"]))
            else:
                lines.append("%s: neither level was touched in available bars; last close %s at %s ET (%+.2fR). Hypothetical only." % (p["label"], money(o.get("last_close")), o.get("last_time"), o.get("open_r", 0)))
    for side_word, via in (("Long plans", next((p["via"] for p in ok if p["side"] == "long"), None)),
                           ("Short plans", next((p["via"] for p in ok if p["side"] == "short"), None))):
        if via:
            lines.append("%s: %s" % (side_word, via))
    if not ok:
        return report("blocked", "The exit skill refused every plan for %s." % sym, tables=[table("Plans", ["Plan", "Entry", "Stop", "Target", "Risk"], rows)], raw=clean(plans))
    head = "%d plan%s: stop 1.5 x ATR(14), target 2R, flat by 23:55 ET (current ATR %s)." % (len(ok), "" if len(ok) == 1 else "s", money(atr))
    return report("done", head, facts=facts, lines=lines,
                  tables=[table("Plans", ["Plan", "Entry", "Stop", "Target (close)", "Risk a unit"], rows)],
                  raw=clean([{k: v for k, v in p.items() if k != "plan"} | {"plan": p.get("plan")} for p in plans]))


def _long_via_exit(sym, entry_price, stop_price, day, close_time, now):
    """The pack's own exit planner checks the stop and target and builds the plan."""
    a = _ns(symbol=sym, entry=entry_price, date=day, time=close_time, setup="level", interval="5m",
            stop="price:%.2f" % stop_price, target="2R", flat_by="23:55")
    try:
        plan, _warns = exit_mod.build_plan(a, now)
    except exit_mod.PlanError as e:
        return None, str(e)
    return plan, None


def w_exit(run):
    if run.dead:
        return report("skipped", "Skipped: %s" % run.dead)
    if run.kind == "crypto":
        return exit_crypto(run)
    return exit_stock(run)


# ------------------------------------------------------------------ worker 5: time machine

def tm_call(text, sym, side, e, stop, target, day, close_time, until, now, setup="level", orng=None, stop_rule=None, data_source="yahoo"):
    """One Time Machine run. Sub-cent plans are replayed x10..x10^9 so the pack's cent rounding cannot zero the risk."""
    risk = abs(e - stop)
    k = 1.0
    if risk < 0.005:
        for kk in (10, 100, 1000, 10 ** 4, 10 ** 6, 10 ** 9, 10 ** 12):
            k = float(kk)
            if risk * kk >= 0.5:
                break
    raw = {"symbol": sym, "side": side, "date": day, "entry": e * k, "stop": stop * k, "target": target * k,
           "entry_time": close_time, "setup": setup, "interval": "5m"}
    if orng:
        raw["opening_range"] = orng
    if stop_rule:
        raw["stop_rule"] = stop_rule
    plan = tm.normalize_plan(raw, "site")
    doc = tm.time_machine(text, plan, now, replays=10000, seed=19, window=2, until=until, source=data_source)
    mc = doc["mc"]
    hist = doc.get("history") or {}
    return {"side": side, "entry": e, "stop": stop, "target": target, "risk": risk, "risk_pct": 100.0 * risk / e,
            "until": until, "until24": clock24_min(tm.parse_clock(until, "until")),
            "entry_time": close_time, "p_target": mc["p_target"], "p_stop": mc["p_stop"],
            "p_neither": mc["p_neither"], "p_green": mc["p_green"], "median": mc["median_close"] / k,
            "p5": mc["p5_close"] / k, "p95": mc["p95_close"] / k, "avg_R": mc["avg_R"], "r_at_target": mc["r_at_target"],
            "verdict": doc["verdict"], "notes": doc["verdict_notes"], "warnings": doc["warnings"],
            "pool": "%d sessions %s..%s" % (mc["pool_sessions"], mc["pool_from"], mc["pool_to"]),
            "pool_sessions": mc["pool_sessions"], "replays": mc["replays"], "seed": mc["seed"], "window": mc["window"],
            "bars_left": mc["bars_left"], "last_bar": doc["data"]["last_bar"], "scale": k,
            "history": {kk: hist.get(kk) for kk in ("sessions", "triggered", "target", "stop", "close", "green", "avg_R")}
            if hist.get("trades") is not None else None}


def tm_safe(text, sym, side, e, stop, target, day, entry_min, until_min, now, backoff=False, **kw):
    """If the stand-in entry bar has not reached Yahoo yet, step back a few bars."""
    last_err = None
    for back in ((0, 5, 10, 15, 20) if backoff else (0,)):
        ct = clock12_min(entry_min - back)
        try:
            return tm_call(text, sym, side, e, stop, target, day, ct, clock12_min(until_min), now, **kw)
        except tm.TMError as ex:
            last_err = str(ex)
            if "not in the data" not in last_err and "leaves nothing" not in last_err:
                break
    return {"error": last_err or "the time machine refused the plan"}


def _odds_row(label, r):
    if r.get("error"):
        return [label, r["error"][:110], "", "", "", "", ""]
    return [label, clock12(r["until24"]), "%.1f%%" % (100 * r["p_target"]), "%.1f%%" % (100 * r["p_stop"]),
            "%.1f%%" % (100 * r["p_neither"]), "%+.3f" % r["avg_R"],
            "%s (%s-%s)" % (money(r["median"]), money(r["p5"]), money(r["p95"]))]


def w_timemachine(run):
    if run.dead:
        return report("skipped", "Skipped: %s" % run.dead)
    sym = run.symbol
    jobs = []
    if run.kind == "crypto":
        for p in run.data.get("plans") or []:
            if not p.get("plan"):
                continue
            em = p["entry_min"]
            until6 = min(em + 360, 23 * 60 + 55)
            horizons = []
            if until6 - em >= 30:
                horizons.append(("6 hours" if until6 == em + 360 else "to 23:55 ET", until6))
            if not horizons or horizons[-1][1] != 23 * 60 + 55:
                horizons.append(("to 23:55 ET", 23 * 60 + 55))
            if p["state"] == "whatif":
                horizons = horizons[:1]
            jobs.append((p, horizons, True))
    else:
        plan = run.data.get("plan")
        if not plan:
            return report("skipped", "Skipped: there is no plan to replay yet.",
                          lines=["The Time Machine replays a plan from the exit worker. With no finished opening range "
                                 "there is no entry, no stop and no target to replay."])
        day = datetime.date.fromisoformat(plan["date"])
        sess = entry.session(day)
        close_min = sess[1].hour * 60 + sess[1].minute
        if plan.get("flat_by"):
            close_min = min(close_min, tm.parse_clock(plan["flat_by"], "flat_by"))
        if run.data.get("plan_mode") == "triggered":
            em = tm.parse_clock(plan["entry_time"], "entry_time")
        else:
            last = (run.data["entry"].get("_bars") or [])
            if not last:
                return report("skipped", "Skipped: no closed bar to stand in for the entry.")
            em = last[-1]["end"].hour * 60 + last[-1]["end"].minute
        horizons = [("to flat-by", close_min)]
        mid = em + 180
        if mid <= close_min - 30:
            horizons.insert(0, ("3 hours", mid))
        jobs.append(({"key": "stock", "side": "long", "state": run.data.get("plan_mode"), "label": "LONG plan",
                      "plan": plan, "entry": plan["entry"], "stop": plan["stop"], "target": plan["target"],
                      "risk": plan["risk_per_share"], "risk_pct": 100.0 * plan["risk_per_share"] / plan["entry"],
                      "entry_min": em}, horizons, run.data.get("plan_mode") != "triggered"))
    # The original skill accepts only a 10-character stock-like symbol. For
    # longer or digit-leading pairs, use a private in-memory alias after the
    # adapter has validated and fetched the actual Binance pair. Never fetch
    # Yahoo under this alias, and keep the public report's real pair name.
    internal_sym = sym if run.kind != "crypto" or re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,9}", sym) else "BINANCE"
    try:
        check_cancel(run)
        if run.kind == "crypto":
            text = binance.history_chart(sym, entry.ts_of(run.now) * 1000, internal_symbol=internal_sym,
                                         check_cancel=lambda: check_cancel(run))
        else:
            text = tm.fetch_chart(sym)
        check_cancel(run)
    except RunCancelled:
        raise
    except Exception as e:  # noqa: BLE001
        return report("error", "The Time Machine could not load 60 days of 5-minute bars: %s" % str(e)[:160])
    rows, notes, done = [], [], 0
    for p, horizons, backoff in jobs:
        check_cancel(run)
        plan = p["plan"]
        results = []
        for hlabel, until_min in horizons:
            check_cancel(run)
            r = tm_safe(text, internal_sym, "buy" if p["side"] == "long" else "sell", p["entry"], p["stop"], p["target"],
                        plan["date"], p["entry_min"], until_min, run.now, backoff=backoff,
                        setup=plan.get("setup") or "level", orng=plan.get("opening_range"), stop_rule=plan.get("stop_rule"),
                        data_source="binance_spot" if run.kind == "crypto" else "yahoo")
            r["horizon"] = hlabel
            results.append(r)
            rows.append(_odds_row("%s · %s" % (p["label"], hlabel), r))
            if not r.get("error"):
                done += 1
        p["tm"] = results
    if run.kind == "stock" and jobs:
        run.data["tm_stock"] = jobs[0][0].get("tm") or []
    facts = [fact("Replays", "10,000 per row", "same seed (19) for repeatable draws"),
             fact("2R reference", "33% target-first", "among replays that hit target or stop; excludes costs and neither-hit outcomes")]
    good = [r for p, _, _ in jobs for r in (p.get("tm") or []) if not r.get("error")]
    if good:
        facts.append(fact("Pool", good[0]["pool"], "full sessions before the plan's day"))
        facts.append(fact("Data up to", good[0]["last_bar"], "last complete 5-minute bar from " + ("Binance Spot/USDT" if run.kind == "crypto" else "Yahoo")))
    for r in good[:1]:
        for n in r.get("notes") or []:
            notes.append(n)
    if any(r.get("scale", 1) != 1 for r in good):
        notes.append("Sub-cent plans are replayed at x%s so the pack's cent rounding cannot zero the risk." % num(max(r["scale"] for r in good), 0))
    expected = 0
    for p, _, _ in jobs:
        for r in p.get("tm") or []:
            for w in r.get("warnings") or []:
                if "outside that bar's range" in w and r.get("scale", 1) != 1:
                    # The skill's comparison is unscaled, while its simulation
                    # uses price ratios. The scaling is disclosed separately.
                    continue
                if "outside that bar's range" in w and p.get("state") == "conditional":
                    expected += 1
                    continue
                notes.append("%s: %s." % (p["label"], w))
    if expected:
        notes.append("A level that has not been crossed yet is replayed as if the trigger came on the last closed bar; "
                     "the Time Machine flags it as outside that bar's range, which is expected here.")
    if not good:
        return report("error", "The Time Machine refused every replay: %s" % (rows[0][1] if rows else "no plan"), tables=[
            table("Replays", ["Plan", "Until", "Target first", "Stop first", "Neither", "Avg R", "Price at the end"], rows)], raw=clean(jobs))
    first = good[0]
    head = "%d replay%s: %s" % (done, "" if done == 1 else "s", first["verdict"])
    lines = ["A simulation built from %s's own past sessions. It is not a prediction: market conditions can differ from the past." % sym]
    if run.kind == "crypto":
        lines.append("These replays use only 5-minute candles. They do not backtest or validate the 1h/2h/4h/daily trend filter.")
    hist = first.get("history")
    if hist and hist.get("triggered"):
        lines.append("Rule replay on the pool: the opening-range rule triggered on %d of %d sessions; target first %d, "
                     "stop first %d, neither %d; average %+.2fR." % (hist["triggered"], hist["sessions"], hist["target"], hist["stop"], hist["close"], hist["avg_R"] or 0))
    return report("done", head, facts=facts, lines=lines,
                  tables=[table("Replays", ["Plan", "Until (ET)", "Target first", "Stop first", "Neither", "Avg R", "Median (90%)"], rows)],
                  notes=notes, raw=clean([{k: v for k, v in p.items() if k != "plan"} for p, _, _ in jobs]))


# ------------------------------------------------------------------ worker 6: budget

def _primary_long(run):
    """Use the triggered long, otherwise the conditional level (not a different current-price plan)."""
    for key in ("long_trig", "long_level", "long_now"):
        for p in run.data.get("plans") or []:
            if p["key"] == key and p.get("plan"):
                return p
    return None


def _fractional_price_estimate(plan, cfg):
    """Independent full-precision, whole-unit sizing illustration.

    This is NOT the budget skill's output, an approved order, a short/margin
    calculation, or an account-aware risk check. It mirrors only the example
    per-trade cash, position, order, and loss caps using full precision.
    """
    D = lambda x: decimal.Decimal(str(x))  # noqa: E731
    e, stop, target = (D(plan[k]) for k in ("entry", "stop", "target"))
    risk = e - stop
    budget = D(cfg["budget"])
    if min(e, stop, target, risk, budget) <= 0 or target <= e:
        raise ValueError("the illustrative long plan has invalid prices")
    buffer_pct = D(cfg.get("cash_buffer_pct", 0))
    cash_buffer = budget * buffer_pct / D(100)
    cash = budget - cash_buffer
    limits = []
    for name, cap, per in (
        ("max loss", D(cfg["max_loss_per_trade_usd"]), risk),
        ("position cap", budget * D(cfg.get("max_position_pct", 75)) / D(100), e),
        ("max order", D(cfg.get("max_order_usd", budget)), e),
        ("cash", cash, e),
    ):
        if cap <= 0:
            raise ValueError("the illustrative %s limit must be positive" % name)
        shares = int(cap // per)
        limits.append({"name": name, "amount_quote_currency": float(cap), "per": float(per), "shares": shares,
                       "how": "%s / %s per unit" % (money(float(cap)), money(float(per)))})
    qty = min(x["shares"] for x in limits)
    bound = next(x["name"] for x in limits if x["shares"] == qty)
    for x in limits:
        x["binds"] = x["name"] == bound
    cost, loss = D(qty) * e, D(qty) * risk
    refusal = None
    if qty <= 0:
        refusal = "No whole unit fits the %s limit." % bound
    elif cost < D(cfg.get("min_order_usd", 0)):
        refusal = "The estimated order value is below the configured minimum."
    elif (target - e) / risk < D(cfg.get("min_reward_risk", 0)):
        refusal = "The example reward-to-risk minimum is not met."
    return {"symbol": plan["symbol"], "side": "buy", "entry": float(e), "stop": float(stop),
            "target": float(target), "risk_per_share": float(risk), "reward_risk": float((target-e)/risk),
            "budget": float(budget), "cash_buffer_pct": float(buffer_pct), "cash_buffer": float(cash_buffer),
            "cash_available": float(cash), "max_loss_per_trade_quote": float(D(cfg["max_loss_per_trade_usd"])),
            "quote_currency": plan.get("quote_currency") or ("USDT" if str(plan.get("symbol", "")).endswith("-USDT") else "USD"),
            "limits": limits, "qty": qty, "bound_by": bound, "cost": float(cost), "max_loss": float(loss),
            "refusal": refusal, "illustration_only": True, "method": "independent arithmetic, not the budget skill"}


def w_budget(run):
    if run.dead:
        return report("skipped", "Skipped: %s" % run.dead)
    if run.kind == "crypto":
        p = _primary_long(run)
        if not p:
            return report("skipped", "No long plan to size: the exit skill refused every long for %s." % run.symbol)
        if p["state"] == "triggered" and (p.get("outcome") or {}).get("hit"):
            return report("skipped", "The hypothetical long already reached its stop or target; no new order is sized.")
        plan = dict(p["plan"], side="buy")
        state = p["state"]
        run.data["size_plan_key"] = p["key"]
        with open(os.path.join(run.trader, "plan.json"), "w", encoding="utf-8") as fh:
            json.dump(clean(plan), fh, indent=2)
        # The upstream stock budget tool is USD- and cent-oriented. Run it for
        # transparency but never treat its stock ticket as a USDT order. The
        # separate illustration interprets the same numeric limits as USDT;
        # there is no exchange-rate assumption or conversion.
        rc, skill_doc, skill_err = run.cli("budget", ["--plan", "trader/plan.json", "--config", "trader/config.json",
                                                       "--write", "trader/orders.json", "--json"])
        try:
            os.remove(os.path.join(run.trader, "orders.json"))
        except FileNotFoundError:
            pass
        try:
            with open(os.path.join(run.trader, "config.json"), encoding="utf-8") as fh:
                cfg = json.load(fh)
            sz = _fractional_price_estimate(plan, cfg)
            run.data["sizing"] = sz
            run.data["size_state"] = state
            illustration = (sz["refusal"] or "%s whole units, %s cost, %s estimated loss at the stop; bound by %s."
                            % (num(sz["qty"], 0), money(sz["cost"]), money(sz["max_loss"]), sz["bound_by"]))
            return report("blocked", "Stock-only budget skill is not a USDT approval. Separate illustration: " + illustration,
                          facts=[fact("Long-plan estimate", num(sz["qty"], 0) + " whole units", "independent; not the skill's output"),
                                 fact("Estimated loss at stop", money(sz["max_loss"]), "not a guaranteed maximum")],
                          lines=["The same numeric settings are interpreted as USDT for this illustration (USD for stocks); no currency conversion is made.",
                                 "The upstream budget output in raw JSON is stock/USD-oriented and is not an approved crypto order.",
                                 "No exchange order is sent; the stock ticket file is discarded. Fees, slippage, fractional units and short/margin costs are excluded."],
                          raw={"stock_budget_output": skill_doc, "stock_budget_error": (skill_err or "")[:300], "illustration": sz})
        except (OSError, ValueError, decimal.DecimalException, KeyError) as ex:
            return report("blocked", "Stock-only budget skill cannot approve a Binance crypto order.",
                          lines=["A separate USDT sizing illustration was unavailable: %s" % str(ex)[:140]],
                          raw={"stock_budget_output": skill_doc, "stock_budget_error": (skill_err or "")[:300]})
    else:
        plan = run.data.get("plan")
        if run.clock.get("open") is not True:
            return report("skipped", "No new stock sizing: the US market is closed or its clock is unavailable.")
        if not plan:
            return report("skipped", "Skipped: there is no plan to size yet.",
                          lines=["The budget skill sizes a plan from the exit worker."])
        if run.data.get("plan_mode") == "triggered" and (run.data.get("plan_outcome") or {}).get("hit"):
            return report("skipped", "The hypothetical setup already reached its stop or target; no new order is sized.")
        state = run.data.get("plan_mode")
    run.data["size_state"] = state
    rc, doc, err = run.cli("budget", ["--plan", "trader/plan.json", "--config", "trader/config.json",
                                      "--write", "trader/orders.json", "--json"])
    if doc is None:
        msg = (err or "exit %d" % rc).replace("size.py: ", "")[:220]
        return report("blocked", "The budget skill refused this plan: %s" % msg)
    sz = doc.get("sizing") or {}
    run.data["sizing"] = sz
    cond = state != "triggered"
    prefix = {"conditional": "If it triggers, ", "whatif": "At the current price, "}.get(state, "")
    facts = [fact("Budget", money0(sz.get("budget")), "the pack's example rules unless changed in Settings"),
             fact("Max loss per trade", money0(sz.get("max_loss_per_trade_usd"))),
             fact("Cash buffer", pct(sz.get("cash_buffer_pct"), 0, sign=False), money0(sz.get("cash_buffer")))]
    for lim in sz.get("limits") or []:
        facts.append(fact(lim["name"].capitalize(), "%s shares" % num(lim["shares"], 0), lim.get("how")))
    lines, notes = [], []
    if sz.get("refusal"):
        head = prefix + "the budget skill refused: " + sz["refusal"]
        status = "blocked"
    else:
        head = "%s%d share%s at %s = %s; max loss %s at the stop (bound by the %s)." % (
            prefix, sz["qty"], "" if sz["qty"] == 1 else "s", money(sz["entry"]), money0(sz["cost"]),
            money(sz["max_loss"]), sz.get("bound_by") or "rules")
        status = "done"
        facts.insert(0, fact("Size", "%d shares" % sz["qty"], money0(sz["cost"])))
        facts.insert(1, fact("Max loss at the stop", money(sz["max_loss"])))
    if cond:
        lines.append("This sizing is a what-if: the setup has not triggered, so no order is treated as live.")
    for n in doc.get("notes") or []:
        lines.append(n)
    return report(status, head, facts=facts, lines=lines, notes=notes, raw=doc)


# ------------------------------------------------------------------ worker 7: risk

def crypto_risk_illustration(run):
    """Independent plan arithmetic; NOT the stock risk tool or trade approval."""
    data = run.data.get("crypto") or {}
    last = data.get("last") or {}
    plans = run.data.get("plans") or []
    if not isinstance(last.get("t"), (int, float)) or not plans:
        return report("blocked", "Crypto risk illustration unavailable: no complete candle or plan.",
                      lines=["The stock-only risk skill cannot approve a Binance crypto trade."])
    checked_at = run.now if getattr(run, "pinned", None) else entry.utc_now()
    age_min = (entry.ts_of(checked_at) - (last["t"] + INTERVAL)) / 60.0
    if age_min < -2.5 or age_min > 15:
        return report("blocked", "Crypto risk illustration unavailable: the last complete candle is stale or in the future.",
                      facts=[fact("Candle age", "%.1f minutes" % age_min)],
                      lines=["Run the analysis again with fresh data; no crypto trade has been approved."])
    scenarios, rows = [], []
    for side in ("long", "short"):
        p = next((x for key in (side + "_trig", side + "_level") for x in plans if x.get("key") == key), None)
        if not p:
            continue
        if not p.get("plan"):
            rows.append([side.upper(), "unavailable", "—", "—", "—", "—", "Plan refused"])
            scenarios.append({"side": side, "valid": False, "reason": "plan refused"})
            continue
        try:
            e, stop, target = (float(p[k]) for k in ("entry", "stop", "target"))
            valid = all(math.isfinite(x) and x > 0 for x in (e, stop, target)) and (
                stop < e < target if side == "long" else target < e < stop)
        except (KeyError, TypeError, ValueError):
            valid = False
        if not valid:
            rows.append([side.upper(), "invalid", "—", "—", "—", "—", "Invalid entry/stop/target order"])
            scenarios.append({"side": side, "valid": False, "reason": "invalid prices"})
            continue
        risk = abs(e - stop)
        reward_risk = abs(target - e) / risk
        out = p.get("outcome") or {}
        if out.get("hit"):
            state = "finished: " + str(out["hit"]) + " hit"
        else:
            state = "triggered" if p.get("state") == "triggered" else "conditional"
        note = "Plan arithmetic only" if side == "long" else "Hypothetical mirror; not a Spot short order"
        rows.append([side.upper(), state, money(e), money(stop), money(target),
                     "%s (%.2f%%)" % (money(risk), 100 * risk / e), note])
        scenarios.append({"side": side, "state": state, "entry": e, "stop": stop, "target": target,
                          "risk_per_unit": risk, "reward_risk": reward_risk, "valid": True})
    if not scenarios or not any(s.get("valid") for s in scenarios):
        return report("blocked", "Crypto risk illustration unavailable: no valid directional plan could be checked.",
                      tables=[table("Plan checks", ["Side", "State", "Entry", "Stop", "Target", "Risk per unit", "Limit"], rows)] if rows else [],
                      notes=["No crypto trade has been approved."], raw={"approved": False, "scenarios": scenarios})
    settings = run.settings or {}
    facts = [fact("Complete candle age", "%.1f minutes" % max(0.0, age_min)),
             fact("Example budget", money(settings.get("budget", DEFAULT_SETTINGS["budget"])), "interpreted as USDT for crypto"),
             fact("Example max loss", money(settings.get("max_loss", DEFAULT_SETTINGS["max_loss"])), "setting only; not checked against a real order"),
             fact("Account and order checks", "Not connected", "positions, balance, fills and exchange filters are unknown")]
    sizing = run.data.get("sizing") or {}
    if sizing:
        label = sizing.get("refusal") or "%s whole units; %s at the stop" % (
            num(sizing.get("qty"), 0), money(sizing.get("max_loss")))
        facts.append(fact("Long example size", label, "hypothetical only; no short/margin sizing"))
    result = {"source": "independent illustration, not trader-risk", "quote_currency": "USDT",
              "approved": False, "checked_at_utc": entry.iso(checked_at), "bar_age_minutes": age_min,
              "scenarios": scenarios}
    run.data["crypto_risk"] = result
    return report("limited", "Limited crypto risk illustration; no trade is approved.", facts=facts,
                  lines=["Checks the direction and distance of the displayed stops and targets using example settings; it is not the stock-only risk skill's output.",
                         "A 5m triggered row is only a candidate; this illustration does not confirm the higher-timeframe filter or approve a trade.",
                         "No real account, current positions, daily loss, fills or Binance order filters were checked.",
                         "Shorts are theoretical; Spot borrowing, margin, liquidation and funding risks are not modeled."],
                  tables=[table("Long and short plan arithmetic", ["Side", "State", "Entry", "Stop", "Target", "Risk per unit", "Limit"], rows,
                                "Not an approval. Conditional entries and their stops/targets can change after a breakout.")],
                  notes=["Fees, slippage, gaps and volatility can increase losses beyond a displayed stop."], raw=result)


def w_risk(run):
    if run.dead:
        return report("skipped", "Skipped: %s" % run.dead)
    if run.kind == "crypto":
        return crypto_risk_illustration(run)
    if not os.path.exists(os.path.join(run.trader, "orders.json")):
        lines = ["The risk skill checks orders from the budget worker."]
        return report("skipped", "No order to check: the budget worker produced no order.", lines=lines)
    rc, doc, err = run.cli("risk", ["--json"])
    if doc is None:
        return report("error", "The risk skill did not answer: %s" % (err or "exit %d" % rc)[:200])
    run.data["risk"] = doc
    results = doc.get("results") or []
    cond = run.data.get("size_state") != "triggered"
    rows = []
    for r in results:
        rows.append([r.get("symbol"), r.get("verdict"), "; ".join(r.get("reasons") or []) or "; ".join(r.get("info") or [])[:160]])
    facts = [fact("Paper account", "yes" if doc.get("paper") else "no"),
             fact("Passed", str(doc.get("pass", 0)), "orders"), fact("Blocked", str(doc.get("block", 0)), "orders"),
             fact("Cash after", money0(doc.get("cash_after")))]
    today = doc.get("today") or {}
    if today:
        facts.append(fact("Example local state", "%d entries, %s at risk" % (today.get("entries_placed", 0), money0(today.get("loss_at_risk", 0))),
                          "fresh analysis workspace; not your real account"))
    lines = []
    if not results:
        head = "No orders in the file to check."
        status = "skipped"
    else:
        blocked = [r for r in results if r.get("verdict") == "BLOCK"]
        passed = [r for r in results if r.get("verdict") == "PASS"]
        status = "blocked" if blocked else "done"
        if blocked:
            head = ("If it triggered, the risk skill would BLOCK: " if cond else "BLOCK: ") + (blocked[0].get("reasons") or ["no reason given"])[0]
        else:
            head = ("If it triggered, the risk skill would PASS %d order(s)." % len(passed)) if cond else "PASS: %d order(s) cleared the rules." % len(passed)
        for r in results:
            for i in r.get("info") or []:
                lines.append(i)
            for w in r.get("warnings") or []:
                lines.append("Warning: " + w)
    lines.append("This check uses a fresh example workspace, not your actual account, positions, cash or fills.")
    return report(status, head, facts=facts, lines=lines, tables=[table("Orders", ["Symbol", "Verdict", "Reasons / notes"], rows)], raw=doc)


# ------------------------------------------------------------------ worker 8: broker

def w_broker(run):
    if run.dead:
        return report("skipped", "Skipped: %s" % run.dead)
    if run.kind == "crypto":
        return report("skipped", "No crypto ticket: the broker skill is for US stocks and ETFs only.",
                      lines=["No Binance account or broker is connected and nothing is sent."])
    if not os.path.exists(os.path.join(run.trader, "orders.json")):
        lines = ["The broker skill prints a ticket from the budget worker's order."]
        return report("skipped", "No ticket: the budget worker produced no order.", lines=lines)
    rc, doc, err = run.cli("broker", ["show", "--json"])
    if doc is None:
        return report("error", "The broker skill did not answer: %s" % (err or "exit %d" % rc)[:200])
    run.data["ticket"] = doc
    tickets = doc if isinstance(doc, list) else []
    cond = run.data.get("size_state") != "triggered"
    if not tickets:
        return report("skipped", "No ticket to show.", raw=doc)
    t = tickets[0]
    ready = bool(t.get("ready"))
    if ready:
        head = ("If it triggered, the example ticket would be locally READY (not sent): " if cond else "Example ticket locally READY (not sent): ") + t.get("plain", "")
        status = "done"
    else:
        head = "NOT READY: " + (t.get("status") or "the risk check did not pass")
        status = "blocked"
    facts = [fact("Paper", "yes" if t.get("paper") else "no"), fact("Broker", t.get("broker") or "—"),
             fact("Tool it would call", t.get("tool") or "—"),
             fact("Order", "%s %s %s" % (t.get("tool_input", {}).get("side", "").upper(), t.get("tool_input", {}).get("qty"), t.get("tool_input", {}).get("symbol"))),
             fact("Stop / take profit", "%s / %s" % (t.get("tool_input", {}).get("stop_loss_stop_price"), t.get("tool_input", {}).get("take_profit_limit_price")))]
    lines = [t.get("why") or "", "No broker or real account is connected. This site never places an order; "
             "the skill only prints a hypothetical ticket based on the local example state."]
    return report(status, head, facts=facts, lines=[x for x in lines if x], raw=doc)


# ------------------------------------------------------------------ worker 9: alerts

def w_alerts(run):
    if run.dead:
        return report("skipped", "Skipped: %s" % run.dead)
    sym = run.symbol
    if run.kind == "crypto":
        q, qerrors, qerr = {}, [], ""
        if run.pinned:
            qerr = "A current quote is not used in a historical replay."
        else:
            try:
                q = binance.quote(sym)
            except binance.BinanceError as exc:
                qerr = str(exc)
    else:
        rc, qdoc, qerr = run.cli("alerts", ["quote", sym, "--json"], timeout=60, clock=True)
        q = ((qdoc or {}).get("quotes") or {}).get(sym) or {}
        qerrors = (qdoc or {}).get("errors") or []
    run.data["quote"] = q
    clock = run.clock
    facts, lines, notes = [], [], []
    if q:
        if run.kind == "crypto":
            facts.append(fact("Quote (REST snapshot)", money(q["price"]), "%s over rolling 24h (stats snapshot)" % pct(q.get("change_pct"))))
            facts.append(fact("24h open / high / low", "%s / %s / %s" % (money(q.get("open24h")), money(q.get("high")), money(q.get("low")))))
        else:
            change = 100.0 * (q["price"] / q["prev_close"] - 1) if q.get("prev_close") else None
            facts.append(fact("Quote", money(q["price"]), "%s vs the previous close %s" % (pct(change), money(q.get("prev_close")))))
            if q.get("open") is not None:
                facts.append(fact("Day open / high / low", "%s / %s / %s" % (money(q.get("open")), money(q.get("high")), money(q.get("low")))))
        facts.append(fact("Last trade time", stamp(parse_iso(q.get("time"))), "Dhaka; source: %s" % q.get("source")))
    else:
        notes.append("No quote: %s" % (qerrors[0] if qerrors else qerr or "the quote skill returned nothing")[:160])
    if clock:
        facts.append(fact("New York clock", clock.get("now_new_york", "—"), clock.get("reason") or ""))
        if clock.get("next_open"):
            facts.append(fact("Next open", clock.get("next_open") + " ET"))
    rules = []
    trig_plan = None
    if run.kind == "crypto":
        # The installed alert tool assumes the NYSE calendar, formats prices
        # in cents and reverses stop/target directions for shorts. Never save
        # crypto rules that might be mistaken for functioning 24/7 alerts.
        notes.append("No crypto alert rules were saved: the alert skill uses the stock-market clock, "
                     "cent-formatted prices and long-only stop/target directions.")
    elif run.data.get("plan_mode") == "triggered" and not (run.data.get("plan_outcome") or {}).get("hit"):
        trig_plan = run.data.get("plan")
    if trig_plan:
        with open(os.path.join(run.trader, "alert-plan.json"), "w", encoding="utf-8") as fh:
            json.dump(clean(trig_plan), fh, indent=2)
        rc2, _doc2, err2 = run.cli("alerts", ["add", "--from-plan", "--plan", "trader/alert-plan.json", "--config", "trader/config.json",
                                              "--rules", "trader/alerts.json", "--state", "trader/state/alerts.json"])
        try:
            with open(os.path.join(run.trader, "alerts.json"), encoding="utf-8") as fh:
                rules = json.load(fh).get("rules") or []
        except (OSError, ValueError):
            notes.append("The alert rules were not saved: %s" % (err2 or "no rules file")[:140])
    rows = []
    for r in rules:
        rows.append([r.get("type"), money(r.get("price")) if r.get("price") is not None else r.get("at") or "—", r.get("note") or r.get("label") or ""])
    if rules:
        lines.append("Three alert rules were saved for this run: stop, target and flat-by time. "
                     "They are not actively monitored and this site does not send notifications.")
    elif run.kind == "stock" and run.data.get("plan"):
        p = run.data["plan"]
        rows = [["level to watch", money(p["entry"]), "the trigger"], ["stop", money(p["stop"]), p.get("stop_label") or ""],
                ["target", money(p["target"]), p.get("target_label") or ""]]
    elif run.kind == "crypto":
        for p in run.data.get("plans") or []:
            if p.get("plan") and p["state"] in ("triggered", "conditional"):
                rows.append(["%s level" % p["side"], money(p["entry"]), "stop %s, target %s" % (money(p["stop"]), money(p["target"]))])
    if q:
        if run.kind == "crypto":
            head = "%s %s, Binance REST snapshot of trade at %s; 24h change %s (separate stats snapshot)." % (
                sym, money(q["price"]), stamp(parse_iso(q.get("time"))), pct(q.get("change_pct")))
        else:
            head = "%s %s (%s vs the previous close), quoted %s." % (sym, money(q["price"]), pct(100.0 * (q["price"] / q["prev_close"] - 1)) if q.get("prev_close") else "—",
                                                                   stamp(parse_iso(q.get("time"))))
    else:
        head = "No quote for %s." % sym
    notes.append("Binance REST is a snapshot; the page's live trade stream may disconnect or lag. No alerts are monitored." if run.kind == "crypto" else
                 "Free quotes are delayed and unofficial: for alerts only. Your broker's price is the one that fills.")
    return report("done" if q else "error", head, facts=facts, lines=lines,
                  tables=[table("Levels and rules", ["Type", "Price / time", "Note"], rows)] if rows else [], notes=notes,
                  raw={"quote": q, "clock": clock, "rules": rules})


# ------------------------------------------------------------------ worker 10: analyst

def w_analyst(run):
    if run.dead:
        return report("skipped", "Skipped: %s" % run.dead)
    if run.kind == "crypto":
        daily = run.data.get("daily") or {}
        q = run.data.get("quote") or run.data.get("initial_quote") or {}
        if not daily:
            return report("blocked", "Binance market context is unavailable; SEC company analysis does not cover this pair.")
        nums = daily.get("nums") or {}
        facts = [fact("Last settled close", money(daily.get("last_close")), daily.get("last_date", "") + " · UTC day"),
                 fact("Daily RSI(14)", "%.1f" % nums["rsi"] if nums.get("rsi") is not None else "—"),
                 fact("Daily ATR(14)", money(daily.get("atr")))]
        if q:
            facts.extend([fact("Binance last trade", money(q.get("price")), stamp(parse_iso(q.get("time"))) + " · REST snapshot"),
                          fact("Rolling 24h change", pct(q.get("change_pct")), "separate statistics snapshot"),
                          fact("24h high / low", "%s / %s" % (money(q.get("high")), money(q.get("low"))))])
        multiple = run.data.get("mtf") or {}
        if multiple:
            facts.append(fact("Higher-timeframe bias", multiple.get("bias", "UNAVAILABLE"),
                              "%d bullish · %d bearish · %d neutral · %d/4 available"
                              % (multiple.get("bullish", 0), multiple.get("bearish", 0), multiple.get("neutral", 0), multiple.get("available", 0))))
        return report("limited", "Crypto market context only; SEC company earnings do not cover this Binance pair.",
                      facts=facts, lines=["These are Binance market statistics, not the stock analyst skill's earnings or fundamental analysis.",
                                         "The higher-timeframe context is shared with the scanner, not an independent vote or company analysis.",
                                         "Crypto project fundamentals, token supply, governance and on-chain data were not analyzed."],
                      notes=["A Binance REST quote is a snapshot. The independently displayed trade stream may have moved."],
                      raw=clean({"source": "Binance Spot", "quote": q, "daily": daily, "sec_analysis": "not applicable"}))
    ua = (run.settings.get("sec_user_agent") or "").strip()
    if not ua:
        return report("blocked", "SEC needs a User-Agent with your name and email before it will answer.",
                      lines=["Add it under Settings (it is sent to the SEC, so it has to be a real name and email), then run again.",
                             "Until then the analyst worker and the SEC filing check in the news worker stay off."])
    rc, doc, err = run.cli("analyst", [run.symbol, "--json"], timeout=120)
    if doc is None:
        return report("error", "The analyst skill did not answer: %s" % (err or "exit %d" % rc)[:220])
    item = doc[0] if isinstance(doc, list) and doc else (doc if isinstance(doc, dict) else {})
    res = item.get("result") or {}
    rows_in = res.get("rows") or []
    if not rows_in:
        return report("blocked", "The SEC has no company facts for %s." % run.symbol, raw=doc)
    ttm = res.get("ttm") or {}
    facts = [fact("Company", res.get("entity") or "—", "CIK %s" % res.get("cik") if res.get("cik") else None),
             fact("Revenue, last 12 months", big(ttm.get("revenue"))),
             fact("Net income, last 12 months", big(ttm.get("net_income"))),
             fact("Diluted EPS, last 12 months", money(ttm.get("eps_diluted")) if ttm.get("eps_diluted") is not None else "—")]
    rows = []
    for r in rows_in[:6]:
        rows.append([r.get("fiscal") or r.get("end"), r.get("end"), big(r.get("revenue")), big(r.get("net_income")),
                     money(r.get("eps_diluted")) if r.get("eps_diluted") is not None else "—",
                     pct(r.get("net_margin"), 1, sign=False) if r.get("net_margin") is not None else "—",
                     pct(r.get("revenue_yoy"), 1) if r.get("revenue_yoy") is not None else "—"])
    links = []
    fil = item.get("filings") or {}
    for key, label in (("report", "Latest report"), ("earnings_8k", "Latest earnings 8-K")):
        f = fil.get(key) or {}
        if f.get("url"):
            links.append(link("%s: %s filed %s" % (label, f.get("form"), f.get("filed")), f["url"]))
    lines = list(item.get("changes") or [])
    if item.get("note"):
        lines.append(item["note"])
    last = rows_in[0]
    head = "%s: revenue %s, net income %s, EPS %s in the quarter to %s." % (
        res.get("entity") or run.symbol, big(last.get("revenue")), big(last.get("net_income")),
        money(last.get("eps_diluted")) if last.get("eps_diluted") is not None else "—", last.get("end"))
    return report("done", head, facts=facts, lines=lines, links=links,
                  tables=[table("Last quarters", ["Quarter", "Ended", "Revenue", "Net income", "EPS", "Net margin", "Revenue YoY"], rows)],
                  notes=["Figures come straight from the SEC's company-facts API; they are history, not a forecast."], raw=doc)


# ------------------------------------------------------------------ worker 11: pelosi

def _ptr_index(year):
    os.makedirs(os.path.join(CACHE, "ptr"), exist_ok=True)
    path = os.path.join(CACHE, "ptr", "index-%d.json" % year)
    try:
        with open(path, encoding="utf-8") as fh:
            doc = json.load(fh)
        if time.time() - doc.get("fetched", 0) < 6 * 3600 and doc.get("filings"):
            return doc["filings"]
    except (OSError, ValueError):
        pass
    p = subprocess.run([PY, os.path.join(SKILLS, "trader-pelosi", "ptr.py"), "index", "--year", str(year), "--limit", "400", "--json"],
                       capture_output=True, text=True, timeout=20, cwd=CACHE)
    try:
        filings = json.loads(p.stdout)
    except ValueError:
        raise RuntimeError((p.stderr or p.stdout or "the House index did not answer")[:200])
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({"fetched": time.time(), "filings": filings}, fh)
    return filings


def _ptr_doc(filing, year):
    path = os.path.join(CACHE, "ptr", "%d-%s.json" % (year, filing["doc_id"]))
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        pass
    p = subprocess.run([PY, os.path.join(SKILLS, "trader-pelosi", "ptr.py"), "fetch", filing["doc_id"], "--year", str(year),
                        "--pdf-dir", os.path.join(CACHE, "ptr", "pdfs"), "--json"], capture_output=True, text=True, timeout=12, cwd=CACHE)
    try:
        doc = json.loads(p.stdout)
    except ValueError:
        raise RuntimeError((p.stderr or p.stdout or "the filing could not be read")[:200])
    if "rows" not in doc:
        raise RuntimeError(doc.get("error") or "the filing has no parsed rows")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(doc, fh)
    return doc


def _crypto_ptr_match(row, pair):
    """Conservative candidate matching, never proof of complete disclosures.

    House [CT] means a crypto asset. Avoid mistaking stock ETFs (including
    stock tickers that collide with a Binance symbol) for the underlying coin.
    Even a candidate requires checking the original filing.
    """
    if str(row.get("asset_type") or "").upper() != "CT":
        return False
    base = pair.removesuffix("-USDT").upper()
    asset = " ".join(str(row.get("asset") or "").split())
    ticker = str(row.get("ticker") or "").upper().strip()
    names = {base.casefold()}
    known = CRYPTO.get(base + "-USD")
    if known:
        names.add(known.casefold())
    if base == "ETH":
        names.add("ether")
    if asset.casefold() in names or ticker == base:
        return True
    # The upstream parser leaves '(CRYPTO:BTC)' inside asset rather than
    # extracting the ticker; match the explicit label, not a loose substring.
    return bool(re.search(r"(?<![A-Z0-9])CRYPTO\s*:\s*" + re.escape(base) + r"(?![A-Z0-9])", asset.upper()))


def _crypto_ptr_report(run, filings, found, unreadable, first_err, span):
    read_count = len(filings) - unreadable
    coin = run.symbol.removesuffix("-USDT")
    facts = [fact("Filings read", "%d of %d sampled PTRs" % (read_count, len(filings)), "filed %s" % span),
             fact("Possible %s matches" % coin, str(len(found)), "verify each original filing")]
    notes = ["Only the %d newest House PTRs indexed in %d were sampled (%s); older filings, amendments, annual reports and Senate filings were not checked."
             % (len(filings), run.local.year, span),
             "Candidate search is limited to [CT] crypto rows and exact symbols or known names; it can miss differently named assets. Zero matches does not mean no congressional trades.",
             "A disclosure does not establish the trade happened on Binance, and may be filed weeks after the transaction. It is not a live trading signal."]
    if unreadable:
        notes.append("%d filing(s) could not be read: %s" % (unreadable, first_err))
        if not read_count:
            return report("blocked", "No sampled House PTR PDFs could be read: %s" % first_err,
                          facts=facts, notes=notes, raw={"filings": filings})
    found = sorted(found, key=lambda x: x.get("date") or "", reverse=True)
    rows = [[r.get("asset"), r.get("member"), r.get("type_name") or r.get("type"), r.get("date"),
             r.get("amount"), r.get("owner_name") or "self", r.get("filed"), r.get("doc_id")] for r in found]
    links, seen = [], set()
    for row in found:
        url = row.get("url")
        if url and row.get("doc_id") not in seen:
            links.append(link("Verify House filing %s (%s)" % (row["doc_id"], row.get("filed") or "date unknown"), url))
            seen.add(row["doc_id"])
    if found:
        head = "%d possible %s match%s in %d sampled House PTRs; verify the original filing%s." % (
            len(found), coin, "" if len(found) == 1 else "es", read_count, "" if len(found) == 1 else "s")
    else:
        head = "No possible %s matches in %d readable sampled House PTRs; the search is limited." % (coin, read_count)
    if unreadable:
        head = "PARTIAL: " + head
    return report("blocked" if unreadable else "limited", head, facts=facts,
                  lines=["House filers may disclose cryptocurrency; this best-effort search looks for candidate coin matches, not live trades.",
                         "Candidate identity, owner, date and amount must be verified in the linked original PDFs."],
                  tables=[table("Possible crypto disclosures", ["Asset as filed", "Member", "Type", "Trade date", "Amount range", "Owner", "Filed", "Document"], rows,
                                "Possible matches only; no claim about completeness or Binance trading.")] if rows else [],
                  links=links[:12], notes=notes, raw={"filings": filings, "candidates": found, "matching": "CT + exact name/symbol"})


def w_pelosi(run):
    if run.dead:
        return report("skipped", "Skipped: %s" % run.dead)
    sym = run.symbol
    year = run.local.year
    try:
        # When replaying, don't inject filings from later calendar dates. The
        # source has filing dates, not publication times, so same-day reports
        # still cannot be guaranteed to have been public at the replay time.
        asof = run.local.date().isoformat() if getattr(run, "pinned", None) else None
        filings = [f for f in _ptr_index(year) if f.get("type") == "P"
                   and (not asof or (f.get("filed") and f["filed"] <= asof))][:PTR_SCAN]
    except Exception as e:  # noqa: BLE001
        return report("error", "The House filing index could not be read: %s" % str(e)[:200])
    if not filings:
        return report("blocked", "No eligible Periodic Transaction Reports were available in the indexed %d sample%s."
                      % (year, " by " + asof if asof else ""))
    found, unreadable, first_err = [], 0, ""
    has_converter = bool(shutil.which("pdftotext"))
    deadline = time.monotonic() + PTR_TIME_BUDGET
    for f in filings:
        check_cancel(run)
        cached = os.path.join(CACHE, "ptr", "%d-%s.json" % (year, f["doc_id"]))
        is_cached = os.path.isfile(cached)
        if not has_converter and not is_cached:
            unreadable += 1
            first_err = first_err or "pdftotext is not installed; uncached PDFs cannot be parsed"
            continue
        if not is_cached and time.monotonic() >= deadline:
            unreadable += 1
            first_err = first_err or "the filing fetch time limit was reached"
            continue
        try:
            doc = _ptr_doc(f, year)
            if not isinstance(doc, dict) or not isinstance(doc.get("rows"), list):
                raise ValueError("the cached filing has no parsed transaction rows")
        except Exception as e:  # noqa: BLE001
            unreadable += 1
            first_err = first_err or str(e)[:160]
            continue
        for r in doc.get("rows") or []:
            tk = str(r.get("ticker") or "").upper().replace(".", "-")
            match = _crypto_ptr_match(r, sym) if run.kind == "crypto" else tk == sym
            if match:
                found.append(dict(r, member=doc.get("name") or f.get("name"), filed=doc.get("filed") or f.get("filed"),
                                  doc_id=f["doc_id"], url=f.get("url")))
    span = "%s to %s" % (filings[-1].get("filed"), filings[0].get("filed"))
    if run.kind == "crypto":
        return _crypto_ptr_report(run, filings, found, unreadable, first_err, span)
    read_count = len(filings) - unreadable
    facts = [fact("Filings read", "%d of %d sampled PTRs" % (read_count, len(filings)), "filed %s" % span),
             fact("Trades in %s" % sym, str(len(found)))]
    notes = ["Only the %d newest House PTRs indexed in %d were sampled (%s); older and Senate filings were not checked."
             % (len(filings), year, span)]
    if unreadable:
        notes.append("%d filing(s) could not be read: %s" % (unreadable, first_err))
        if not read_count:
            return report("blocked", "No sampled PTR PDFs could be read: %s" % first_err,
                          facts=facts, notes=notes, raw={"filings": filings})
    rows = []
    for r in sorted(found, key=lambda x: x.get("date") or "", reverse=True):
        rows.append([r.get("member"), r.get("type_name") or r.get("type"), r.get("date"), r.get("amount"),
                     r.get("owner_name") or "self", r.get("filed"), str(r.get("days_to_disclose") if r.get("days_to_disclose") is not None else "—"),
                     "late" if r.get("late") else ""])
    lines = []
    if found:
        buys = sum(1 for r in found if str(r.get("type", "")).upper().startswith("P"))
        sells = len(found) - buys
        head = "%d congressional trade%s in %s among %d readable %d House PTRs: %d purchase%s, %d sale%s." % (
            len(found), "" if len(found) == 1 else "s", sym, read_count, year, buys, "" if buys == 1 else "s", sells, "" if sells == 1 else "s")
        lines.append("A PTR is filed up to 45 days after the trade, so these are dated disclosures, not live flows.")
    else:
        head = "No congressional trades in %s among %d readable %d House PTRs (filed %s)." % (sym, read_count, year, span)
    if unreadable:
        head = "PARTIAL: " + head
    return report("blocked" if unreadable else "done", head, facts=facts, lines=lines,
                  tables=[table("Trades", ["Member", "Type", "Trade date", "Amount", "Owner", "Filed", "Days to disclose", "Late"], rows)] if rows else [],
                  notes=notes, raw={"filings": filings, "trades": found})


# ------------------------------------------------------------------ the final result

def _odds_block(r, label):
    if not r or r.get("error"):
        return None
    return {"label": label, "p_target": r["p_target"], "p_stop": r["p_stop"], "p_neither": r["p_neither"],
            "breakeven": BREAKEVEN_2R, "avg_R": r["avg_R"], "verdict": r["verdict"], "median": r["median"],
            "p5": r["p5"], "p95": r["p95"], "until": r["until"], "pool": r["pool"], "replays": r["replays"],
            "seed": r["seed"], "entry_time": r["entry_time"]}


def _alt_rows(plans):
    out = []
    for p in plans or []:
        for r in p.get("tm") or []:
            if r.get("error"):
                continue
            out.append({"label": "%s · %s" % (p["label"], r["horizon"]), "entry": p["entry"], "stop": p["stop"],
                        "target": p["target"], "p_target": r["p_target"], "p_stop": r["p_stop"], "p_neither": r["p_neither"],
                        "avg_R": r["avg_R"], "verdict": r["verdict"], "until": r["until"]})
    return out


def _levels(entry_label, p, flat_by, hint=None):
    return [{"label": entry_label, "value": money(p["entry"]), "price": p["entry"], "hint": hint, "tone": "entry"},
            {"label": "Stop", "value": money(p["stop"]), "price": p["stop"], "hint": "%.2f%% of the entry" % p["risk_pct"], "tone": "stop"},
            {"label": "Target (close)", "value": money(p["target"]), "price": p["target"], "hint": "2R", "tone": "target"},
            {"label": "Flat by", "value": flat_by, "hint": "no overnight hold", "tone": "flat"}]


def _sources(run):
    out = []
    q = run.data.get("quote") or {}
    if q.get("time"):
        out.append({"label": "Quote", "value": "%s at %s" % (money(q["price"]), stamp(parse_iso(q["time"])))})
    d = run.data.get("daily") or {}
    if d.get("last_date"):
        out.append({"label": "Daily closes through", "value": d["last_date"]})
    if run.kind == "crypto" and run.data.get("crypto"):
        last = run.data["crypto"]["last"]
        out.append({"label": "Last closed 5-minute bar", "value": "%s ET (%s)" % (hm(bar_end(last)), stamp(entry.utc_of(last["t"] + INTERVAL)))})
    elif (run.data.get("entry") or {}).get("last"):
        out.append({"label": "Last closed 5-minute bar", "value": "%s at %s ET" % (money(run.data["entry"]["last"]["close"]), run.data["entry"]["last"]["bar_start"])})
    return out


def _common_limits(run):
    lim = ["Binance Spot aggregate trades stream when connected; REST snapshots, candles or the stream can lag, become stale or be unavailable. Crypto prices are in USDT, not USD." if run.kind == "crypto" else
           "Yahoo stock data may be delayed, stale, missing or rate-limited. Polling is not a real-time exchange feed.",
           "This is hypothetical analysis, not financial advice. Past-session replays are not forecasts.",
           "Levels update only when the analysis is rerun. Nothing is placed or actively monitored here.",
           "Risk checks use an example local state, not your real account, positions or fills; no broker is connected.",
           "A stop may fill worse than its price; fees, slippage and gaps can make losses exceed estimates.",
           "If stop and target are both touched within one 5-minute bar, the replay conservatively counts the stop first."]
    if run.kind == "crypto":
        lim.append("The pack's risk and broker skills trade US stocks and ETFs only, so crypto stops at analysis.")
        lim.append("The same numeric budget settings are interpreted as USDT for crypto and USD for stocks; no USD/USDT conversion is made.")
        lim.append("Illustrative prices and quantities are not rounded to Binance's tick size, step size, minimum notional or other order filters.")
        lim.append("The short side is the mirror of the pack's long-only rule; it is not a Binance Spot short order.")
        lim.append("The 1h/2h/4h/1d trend filter uses overlapping, correlated Binance candles, not independent votes; the existing 5m replay does not backtest this filter.")
    else:
        lim.append("The budget rules are the pack's example rules unless you changed them in Settings.")
        if not (run.settings.get("sec_user_agent") or "").strip():
            lim.append("SEC data (analyst facts, 8-K filings) is off until you add a SEC User-Agent in Settings.")
    return lim


def _why(run, extra):
    why = list(extra)
    sc = run.reports.get("scanner") or {}
    if sc.get("headline") and not run.dead:
        why.append("Scanner: " + sc["headline"])
    nw = run.reports.get("news") or {}
    if nw.get("headline"):
        why.append("News: " + nw["headline"])
    rk = run.reports.get("risk") or {}
    if rk.get("headline") and rk.get("status") != "skipped":
        why.append("Risk: " + rk["headline"])
    return why


def crypto_direction(run, action, unconfirmed=None):
    """Describe both breakout conditions without inventing an active trade."""
    d = run.data.get("crypto") or {}
    last = d.get("last") or {}
    if action in ("NO DATA", "DATA STALE") or not all(isinstance(d.get(k), (int, float)) and d[k] > 0 for k in ("hi", "lo")):
        return None
    if not isinstance(last.get("t"), (int, float)) or not isinstance(last.get("c"), (int, float)):
        return None
    by = {p.get("key"): p for p in run.data.get("plans") or []}
    sides = []
    for side, threshold, verb in (("long", d["hi"], "above"), ("short", d["lo"], "below")):
        triggered = d.get(side + "_trig")
        plan = by.get(side + ("_trig" if triggered else "_level")) or {}
        hit = (plan.get("outcome") or {}).get("hit")
        if action == "STAND ASIDE":
            status, detail = "STAND ASIDE", "No new entry under this strategy's current rules."
        elif not plan.get("plan"):
            status, detail = "PLAN UNAVAILABLE", "The exit plan was unavailable; this level is not a trade."
        elif hit in ("stop", "target") and unconfirmed == side:
            status = "5M ONLY · STOP HIT" if hit == "stop" else "5M ONLY · TARGET HIT"
            detail = "The hypothetical 5m-only scenario ended; higher timeframes did not confirm it."
        elif hit in ("stop", "target"):
            status, detail = ("STOP HIT" if hit == "stop" else "TARGET HIT"), "The hypothetical trigger has already finished."
        elif triggered and action == side.upper() + " SIGNAL":
            status, detail = "SIGNAL", "The rule triggered on a completed 5-minute candle; this is not an approved order."
        elif triggered and unconfirmed == side:
            status, detail = "NOT CONFIRMED", "The 5-minute breakout did not agree with the higher-timeframe filter."
        elif triggered:
            status, detail = "EARLIER TRIGGER", "An earlier trigger occurred; it is not the selected current signal."
        else:
            status, detail = "WATCHING", "Not triggered; a live price crossing alone does not count."
        trigger_time = stamp(entry.utc_of(triggered["t"] + INTERVAL)) if triggered and isinstance(triggered.get("t"), (int, float)) else None
        sides.append({"side": side.upper(), "status": status, "detail": detail, "comparison": verb,
                      "level": money(threshold), "level_price": threshold, "trigger_time": trigger_time})
    return {"last_close": money(last["c"]), "last_close_time": stamp(entry.utc_of(last["t"] + INTERVAL)),
            "sides": sides}


def final_crypto(run, base, preliminary=False):
    """5m breakout filtered by the independent closed 1h/2h/4h/1d trends."""
    d = run.data.get("crypto") or {}
    plans = run.data.get("plans") or []
    by = {p["key"]: p for p in plans}
    last = d.get("last")
    multiple = run.data.get("mtf") or mtf.combine([], entry.ts_of(run.now) * 1000)
    bias = multiple.get("bias", "UNAVAILABLE")
    full_mtf = multiple.get("status") == "complete" and bias in ("LONG", "SHORT", "MIXED")
    counts = "%d bullish, %d bearish, %d neutral" % (
        multiple.get("bullish", 0), multiple.get("bearish", 0), multiple.get("neutral", 0))
    mtf_reason = "1h/2h/4h/1d: %s; bias %s (3 of 4 needed)." % (counts, bias)
    next_hour = d["hour_start"] + datetime.timedelta(hours=1) if d.get("hour_start") else None
    watch = []
    if next_hour:
        watch.append("5m entry levels roll at the top of the hour: %s ET (%s)."
                     % (next_hour.strftime("%H:%M"), stamp(entry.eastern_to_utc(next_hour))))
    sizing = run.data.get("sizing") or {}
    size = None
    if sizing:
        method = ("Independent high-precision USDT illustration; not the stock budget skill's output. "
                  if sizing.get("illustration_only") else "Budget skill's example rules. ")
        size = {"qty": sizing.get("qty"), "cost": sizing.get("cost"), "max_loss": sizing.get("max_loss"),
                "bound_by": sizing.get("bound_by"), "refusal": sizing.get("refusal"),
                "note": method + "Long plan only, hypothetical; excludes fees and slippage."}
    selected_key = None
    unconfirmed = None
    lt, st = d.get("long_trig"), d.get("short_trig")
    trig_side = None
    if lt and st:
        trig_side = "long" if lt["t"] > st["t"] else "short"
        watch.append("Both 5m sides triggered this hour (a whipsaw): long at %s ET, short at %s ET."
                     % (hm(bar_end(lt)), hm(bar_end(st))))
    elif lt:
        trig_side = "long"
    elif st:
        trig_side = "short"
    res = dict(base, multi_timeframe=multiple)
    extra = ["Entry: " + (run.reports.get("entry") or {}).get("headline", ""), mtf_reason]
    if d:
        extra.append("Exit: stop 1.5 x ATR(14) of 5m candles (%s), target 2R." % money(d.get("atr")))
    res["why"] = _why(run, extra)
    entry_status = (run.reports.get("entry") or {}).get("status")
    if not d or not last or entry_status in ("error", "blocked", "skipped"):
        res.update(action="NO DATA", tone="flat", title="No usable 5-minute entry data for %s" % run.symbol,
                   summary=(run.reports.get("entry") or {}).get("headline", "Complete 5-minute candles could not be read."),
                   levels=[], odds=None)
        watch.append("Check the Binance Spot/USDT pair and its candle history, then retry.")
    elif not full_mtf:
        unavailable = [f.get("interval", "?") for f in multiple.get("frames", []) if f.get("status") != "done"]
        res.update(action="NO DATA", tone="caution", title="Higher-timeframe candles are incomplete",
                   summary="Cannot confirm a direction: %s unavailable or stale. All 1h, 2h, 4h and daily candles must be usable; no 5m trigger is promoted to a signal."
                   % (", ".join(unavailable) or "required timeframe data is"), levels=[], odds=None)
        size = None
    elif trig_side:
        p = by.get(trig_side + "_trig") or {}
        if not p.get("plan"):
            res.update(action="NO DATA", tone="caution", title="5-minute breakout, but no usable exit plan",
                       summary="The %s plan is unavailable: %s." % (trig_side, p.get("refused") or "exit data missing"),
                       levels=[], odds=None)
        elif not isinstance(p.get("outcome"), dict) or "hit" not in p["outcome"]:
            res.update(action="NO DATA", tone="caution", title="Cannot verify the 5m trigger's outcome",
                       summary="The post-trigger stop/target check is unavailable; no current signal is shown.",
                       levels=[], odds=None)
            size = None
        elif (p.get("outcome") or {}).get("hit") in ("stop", "target"):
            out = p["outcome"]
            hit = out["hit"]
            selected_key = p["key"]
            confirmed = bias == trig_side.upper()
            if not confirmed:
                unconfirmed = trig_side
            prefix = "This hour's hypothetical %s signal" % trig_side if confirmed else "Unconfirmed 5m-only %s scenario" % trig_side
            evidence = ("Higher-timeframe bias agreed with the trigger." if confirmed else
                        "Higher-timeframe bias was %s, so this breakout was not a full strategy signal." % bias)
            res.update(action="WAIT", tone="stop" if hit == "stop" else "wait",
                       title="%s reached its %s" % (prefix, hit),
                       summary="The 5m breakout was at %s ET; the %s was touched in the bar ending %s ET. %s No trade was executed. %s"
                       % (hm(bar_end(lt if trig_side == "long" else st)), hit, out.get("time"), evidence, mtf_reason),
                       levels=_levels("Entry (historical trigger)" if confirmed else "5m-only entry (not confirmed)",
                                      p, "23:55 ET", "the trigger bar's close"), odds=None)
            size = None
        elif bias != trig_side.upper():
            unconfirmed = trig_side
            res.update(action="WAIT", tone="wait", title="5m %s breakout: higher timeframes do not confirm" % trig_side,
                       summary="The %s breakout occurred, but the higher-timeframe bias is %s (%s). At least 3 of 4 must agree; no new entry signal is shown."
                       % (trig_side, bias, counts), levels=[], odds=None)
            size = None
        else:
            selected_key = p["key"]
            out = p.get("outcome") or {}
            odds = _odds_block((p.get("tm") or [None])[-1], "to 23:55 ET") or _odds_block((p.get("tm") or [None])[0], "6 hours")
            if not odds:
                watch.append(("The 5m replay is still processing." if preliminary else "The 5m replay was unavailable.")
                             + " A candle-rule signal does not establish a profitable edge or trade approval.")
            elif odds.get("avg_R", 0) <= 0 or "toward the stop" in odds.get("verdict", ""):
                watch.append("The 5m-only replay is unfavorable. The candle-rule signal is not a recommendation or trade approval.")
            word = "Long" if trig_side == "long" else "Short (mirror)"
            res.update(action="LONG SIGNAL" if trig_side == "long" else "SHORT SIGNAL", tone="caution",
                       title="%s signal at %s ET at %s" % (word, hm(bar_end(lt if trig_side == "long" else st)), money(p["entry"])),
                       summary="5m breakout plus matching higher-timeframe bias (%s). Hypothetical, not a risk-approved order. Last available close %s at %s ET; stop %s, target %s, flat by 23:55 ET."
                       % (counts, money(out.get("last_close")), out.get("last_time"), money(p["stop"]), money(p["target"])),
                       levels=_levels("Entry (triggered)", p, "23:55 ET", "the trigger bar's close"), odds=odds)
    elif bias == "MIXED":
        res.update(action="WAIT", tone="wait", title="Higher timeframes disagree: wait for alignment",
                   summary="%s. Neither side has the required 3-of-4 trend alignment. A 5-minute breakout would also be required."
                   % counts.capitalize(), levels=[], odds=None)
        size = None
    else:
        side = bias.lower()
        p = by.get(side + "_level") or {}
        replay_rows = [r for r in (p.get("tm") or []) if not r.get("error")]
        prim = replay_rows[-1] if replay_rows else None
        if not p.get("plan"):
            res.update(action="NO DATA", tone="caution", title="No usable %s-side plan" % side,
                       summary="Higher timeframes favor %s, but the corresponding 5m exit plan is unavailable. Check the reports and retry."
                       % side, levels=[], odds=None)
        elif not prim and preliminary:
            res.update(action="WAIT", tone="wait", title="%s bias; 5-minute replay still processing" % bias,
                       summary="Preliminary candle check: %s. No 5m breakout has occurred. The replay and risk illustrations are not ready; this is not an entry signal."
                       % counts, levels=[], odds=None)
            size = None
        elif not prim:
            res.update(action="NO DATA", tone="caution", title="No usable %s-side replay" % side,
                       summary="Higher timeframes favor %s, but the corresponding 5m replay is unavailable. Check the reports and retry."
                       % side, levels=[], odds=None)
        elif prim["avg_R"] <= 0 or "toward the stop" in prim["verdict"]:
            res.update(action="STAND ASIDE", tone="flat", title="The %s-side 5m replay is unfavorable" % side,
                       summary="Higher timeframes favor %s (%s), but the corresponding 5m replay averaged %+.3fR. Replays are not forecasts and do not test the higher-timeframe filter."
                       % (side, counts, prim["avg_R"]), levels=[], odds=None)
            size = None
        else:
            selected_key = p["key"]
            side_word = "above" if side == "long" else "below"
            res.update(action="WAIT", tone="wait", title="%s bias; watch for a 5-minute close %s %s" % (bias, side_word, money(p["entry"])),
                       summary="Higher-timeframe trends: %s. No 5m breakout yet: last close %s. The stop %s and target %s are illustrative and may change at the trigger."
                       % (counts, money(last["c"]), money(p["stop"]), money(p["target"])),
                       levels=_levels("Breakout level (not an entry)", p, "23:55 ET", "actual trigger close can differ"),
                       odds=_odds_block(prim, "to 23:55 ET"))
    if size and run.data.get("size_plan_key") != selected_key:
        size = None
        if selected_key:
            watch.append("The Budget report illustrates a different long plan; it does not size the displayed scenario.")
    if (by.get(selected_key, {}).get("outcome") or {}).get("hit"):
        size = None
        res["odds"] = None
    if res.get("action") in ("NO DATA", "STAND ASIDE"):
        size = None
    if last:
        age_min = max(0.0, (entry.ts_of(run.now) - (last["t"] + INTERVAL)) / 60.0)
        res["bar_age_minutes"] = round(age_min, 1)
        if age_min > 15:
            res.update(action="DATA STALE", tone="caution", title="The latest 5-minute bar is stale",
                       summary="The last completed bar is %.0f minutes old. Do not treat these historical levels as a current signal; retry when data is fresh."
                       % age_min, reference=[dict(lv, label="Stale " + lv["label"]) for lv in res.get("levels", [])],
                       levels=[], odds=None)
            size = None
        elif run.local.time() < datetime.time(0, 15) or run.local.time() >= datetime.time(23, 55):
            res.update(action="STAND ASIDE", tone="flat", title="Outside this strategy's entry window",
                       summary="The example rule is flat by 23:55 ET and allows new entries after 00:15 ET. No new plan is shown now.",
                       levels=[], odds=None)
            size = None
        elif run.local.time() > datetime.time(23, 30):
            res.update(action="STAND ASIDE", tone="flat", title="The 23:30 ET entry cutoff has passed",
                       summary="The example rule takes no new entries after 23:30 ET and is flat by 23:55 ET. Earlier triggers are historical, not new entry signals.",
                       levels=[], odds=None)
            size = None
    res["direction"] = crypto_direction(run, res.get("action"), unconfirmed)
    # The historical replay models 5m only, not the HTF confluence filter.
    selected_hit = (by.get(selected_key, {}).get("outcome") or {}).get("hit")
    res["odds_alt"] = (_alt_rows(plans) if selected_key and not selected_hit and res.get("action") not in ("NO DATA", "DATA STALE", "STAND ASIDE") else [])
    res["size"] = None if preliminary else size
    res["watch"] = watch
    res["limits"] = _common_limits(run)
    res["sources"] = _sources(run)
    return res


def final_stock(run, base):
    res = dict(base)
    e = run.data.get("entry") or {}
    clock = run.clock or {}
    live = bool(clock.get("open"))
    status, phase = e.get("status"), e.get("phase")
    plan = run.data.get("plan")
    mode = run.data.get("plan_mode")
    out = run.data.get("plan_outcome")
    daily = run.data.get("daily") or {}
    nums = daily.get("nums") or {}
    sizing = run.data.get("sizing") or {}
    size = None
    if sizing:
        size = {"qty": sizing.get("qty"), "cost": sizing.get("cost"), "max_loss": sizing.get("max_loss"),
                "bound_by": sizing.get("bound_by"), "refusal": sizing.get("refusal"),
                "note": "The pack's example rules unless changed in Settings."}
    watch = []
    ref = []
    if nums:
        px = daily.get("live") or daily.get("last_close")
        ref = [{"label": "Last settled close", "value": money(daily.get("last_close")), "hint": daily.get("last_date")},
               {"label": "20-day high", "value": money(nums.get("high20")), "hint": "%s from the latest quote" % pct(100.0 * (px / nums["high20"] - 1)) if px else None},
               {"label": "20-day average", "value": money(nums.get("ma20")), "hint": "%s from the latest quote" % pct(100.0 * (px / nums["ma20"] - 1)) if px else None},
               {"label": "RSI(14), daily", "value": "%.1f" % nums["rsi"] if nums.get("rsi") is not None else "—", "hint": None},
               {"label": "Daily ATR(14)", "value": money(daily.get("atr")), "hint": "a typical day's range"}]
    if live and status == "triggered" and plan:
        odds_rows = [r for r in ((run.data.get("tm_stock") or [])) if not r.get("error")]
        odds = _odds_block(odds_rows[-1], "to " + (plan.get("flat_by") or "the close") + " ET") if odds_rows else None
        if out and out.get("hit") == "stop":
            res.update(action="WAIT", tone="stop", title="The hypothetical signal reached its stop",
                       summary="The signal was at %s at %s; stop %s was touched in the bar ending %s ET. No trade was placed."
                       % (plan.get("entry_time"), money(plan["entry"]), money(plan["stop"]), out["time"]))
        elif out and out.get("hit") == "target":
            res.update(action="WAIT", tone="wait", title="The hypothetical signal reached its target",
                       summary="The signal was at %s at %s; target %s was touched in the bar ending %s ET. No trade was placed."
                       % (plan.get("entry_time"), money(plan["entry"]), money(plan["target"]), out["time"]))
        else:
            res.update(action="LONG SIGNAL", tone="caution", title="Long signal at %s at %s" % (plan.get("entry_time"), money(plan["entry"])),
                       summary="Hypothetical plan, not an open order. Stop %s (%s), target %s (2R), flat by %s ET. %s" % (
                           money(plan["stop"]), plan.get("stop_label"), money(plan["target"]), plan["flat_by"],
                           ("Last available close %s at %s ET (%+.2fR)." % (money(out["last_close"]), out["last_time"], out["open_r"])) if out else ""))
        res["levels"] = _levels("Entry (triggered)", {"entry": plan["entry"], "stop": plan["stop"], "target": plan["target"],
                                                      "risk_pct": 100.0 * plan["risk_per_share"] / plan["entry"]}, plan["flat_by"] + " ET", plan.get("entry_time"))
        res["odds"] = odds
        res["why"] = _why(run, ["Entry: " + (run.reports.get("entry") or {}).get("headline", ""),
                                "Exit: stop is the %s, target 2R, risk %s a share." % (plan.get("stop_label"), money(plan["risk_per_share"]))])
    elif live and status == "waiting" and phase == "open" and plan:
        odds_rows = [r for r in ((run.data.get("tm_stock") or [])) if not r.get("error")]
        odds = _odds_block(odds_rows[-1], "to " + (plan.get("flat_by") or "the close") + " ET") if odds_rows else None
        res.update(action="WAIT", tone="wait", title="Watch for a 5-minute close above %s" % money(plan["entry"]),
                   summary="The 9:30-9:45 range is %s / %s; last available close %s. Stop %s and target %s are illustrative and may change with the actual trigger close. Flat by %s ET."
                   % (money(e["opening_range"]["high"]), money(e["opening_range"]["low"]), money((e.get("last") or {}).get("close")),
                      money(plan["stop"]), money(plan["target"]), plan["flat_by"]))
        res["levels"] = _levels("Breakout level (not an entry)", {"entry": plan["entry"], "stop": plan["stop"], "target": plan["target"],
                                                             "risk_pct": 100.0 * plan["risk_per_share"] / plan["entry"]}, plan["flat_by"] + " ET", "actual trigger close can differ")
        res["odds"] = odds
        res["why"] = _why(run, ["Entry: " + (run.reports.get("entry") or {}).get("headline", ""),
                                "Exit: if it triggers, the stop is the range midpoint and the target is 2R."])
        bs = (e.get("last") or {}).get("bar_start")
        if bs:
            watch.append("The odds above assume the trigger comes on the last closed bar (closing %s ET); a later trigger has fewer bars left."
                         % clock24_min(int(bs[:2]) * 60 + int(bs[3:]) + 5))
    elif live and phase == "forming":
        res.update(action="WAIT", tone="wait", title="The opening range is still forming",
                   summary="%d of 3 bars closed. The range is set at 9:45 AM ET (%s); run again after that for an entry, stop and target."
                   % ((e.get("opening_range") or {}).get("bars", 0), stamp(entry.eastern_to_utc(datetime.datetime.combine(run.local.date(), datetime.time(9, 45))))))
        res["reference"] = ref
        res["why"] = _why(run, ["Entry: " + (run.reports.get("entry") or {}).get("headline", "")])
    elif live and status == "expired":
        cutoff = e.get("no_entries_after") or "15:30"
        res.update(action="STAND ASIDE", tone="flat", title="No entry: the %s ET cutoff has passed" % cutoff,
                   summary="The pack takes no new entries after %s ET, and no 5-minute bar closed above the range high %s today." % (cutoff, money(e.get("level"))))
        res["reference"] = ref
        res["why"] = _why(run, ["Entry: " + (run.reports.get("entry") or {}).get("headline", "")])
    elif live:
        entry_rep = run.reports.get("entry") or {}
        exit_rep = run.reports.get("exit") or {}
        reason = (exit_rep.get("headline") if exit_rep.get("status") in ("error", "blocked") else None)
        reason = reason or entry_rep.get("headline") or "The entry or exit worker did not return a usable plan."
        res.update(action="NO DATA", tone="caution", title="No reliable intraday plan",
                   summary=reason, reference=ref,
                   why=_why(run, ["Entry: " + entry_rep.get("headline", "unavailable")]))
        watch.append("Check the entry and exit reports and retry; the market clock is open but a plan is unavailable.")
    elif clock.get("open") is False:
        nxt = clock.get("next_open") or e.get("next_open")
        when = ""
        if nxt:
            try:
                dt = datetime.datetime.strptime(nxt, "%Y-%m-%d %H:%M")
                when = " (%s)" % day_stamp(entry.eastern_to_utc(dt))
            except ValueError:
                pass
        res.update(action="MARKET CLOSED", tone="flat", title="No entry now: the NYSE is closed",
                   summary="Next open %s ET%s. The pack's rule needs the 9:30-9:45 range, so the entry, stop and target exist only after 9:45 AM ET on a trading day. Run again then."
                   % (nxt or "—", when))
        res["reference"] = ref
        if run.data.get("recap"):
            res["recap"] = run.data["recap"]
        res["why"] = _why(run, ["Entry: " + (run.reports.get("entry") or {}).get("headline", "")])
        watch.append("Before the open, the levels above are reference points from settled daily closes, not a trade plan.")
    else:
        res.update(action="NO DATA", tone="caution", title="Market clock unavailable",
                   summary="The market's open/closed status could not be checked, so the site cannot identify a current setup.",
                   reference=ref, why=_why(run, []))
        watch.append(clock.get("reason") or "Retry the market clock.")
    if not live or (out or {}).get("hit"):
        size = None
        if (out or {}).get("hit"):
            res["odds"] = None
    if live and e.get("last") and e["last"].get("bar_start"):
        try:
            bs = datetime.datetime.combine(run.local.date(), datetime.time.fromisoformat(e["last"]["bar_start"]))
            age_min = max(0.0, (run.local - bs - datetime.timedelta(minutes=5)).total_seconds() / 60.0)
            res["bar_age_minutes"] = round(age_min, 1)
            if age_min > 20:
                res.update(action="DATA STALE", tone="caution", title="The latest 5-minute bar is stale",
                           summary="The last completed bar is %.0f minutes old. Do not treat its levels as a current signal; retry when data is fresh." % age_min,
                           reference=[dict(lv, label="Stale " + lv["label"]) for lv in res.get("levels", [])] or ref,
                           levels=[], odds=None)
                size = None
        except (TypeError, ValueError):
            pass
    if live and plan and plan.get("flat_by") and run.local.time() >= datetime.time.fromisoformat(plan["flat_by"]):
        res.update(action="STAND ASIDE", tone="flat", title="The flat-by time has passed",
                   summary="The example strategy is flat by %s ET. No open plan is shown after that time." % plan["flat_by"],
                   reference=ref, levels=[], odds=None)
        size = None
    if live and res.get("action") == "LONG SIGNAL":
        risk_rep = run.reports.get("risk") or {}
        if risk_rep.get("status") != "done" or not (run.data.get("risk") or {}).get("pass"):
            res.update(action="NOT CLEARED", tone="stop", title="Long signal, but the risk check did not clear it")
            res["summary"] += " " + (risk_rep.get("headline") or "Risk check unavailable.")
            watch.append("Do not treat this hypothetical setup as an approved order.")
    res["odds_alt"] = _alt_rows([{"label": "LONG plan", "entry": plan["entry"], "stop": plan["stop"],
                                  "target": plan["target"], "tm": run.data.get("tm_stock")}]) if plan else []
    res["size"] = size
    res["watch"] = watch
    res["limits"] = _common_limits(run)
    res["sources"] = _sources(run)
    return res


def final(run, preliminary=False):
    base = {"symbol": run.symbol, "kind": run.kind, "run_id": run.id,
            "quote_currency": "USDT" if run.kind == "crypto" else "USD",
            "data_provider": "Binance Spot" if run.kind == "crypto" else "Yahoo Finance",
            "generated": {"utc": run.now.strftime("%Y-%m-%d %H:%M UTC"), "et": run.local.strftime("%a %Y-%m-%d %H:%M ET"),
                          "dhaka": run.dhaka.strftime("%a %Y-%m-%d %H:%M Dhaka")},
            "market": {"open": run.clock.get("open"), "reason": run.clock.get("reason") or "",
                       "next_open": run.clock.get("next_open") or ""},
            "replayed": bool(run.pinned)}
    if run.dead:
        base.update(action="NO DATA", tone="flat", title="No data for %s" % run.symbol, summary=run.dead,
                    levels=[], reference=[], odds=None, odds_alt=[], size=None, why=[], watch=["Check the ticker. Binance crypto pairs end in -USDT (for example BTC-USDT)."],
                    limits=_common_limits(run), sources=[])
        return clean(base)
    if run.kind == "crypto":
        return clean(final_crypto(run, base, preliminary=preliminary))
    return clean(final_stock(run, base))


# ------------------------------------------------------------------ the pipeline

STEPS = [w_scanner, w_news, w_entry, w_exit, w_timemachine, w_budget, w_risk, w_broker, w_alerts, w_analyst, w_pelosi]


def run_pipeline(symbol, settings=None, emit=None, run_id=None, pinned=None, kind=None, cancel_event=None):
    """Run all eleven workers on one symbol and return the Run (reports + result)."""
    if kind not in (None, "stock", "crypto"):
        raise ValueError("asset type must be stock or crypto")
    symbol = normalize_symbol(symbol, kind)
    if not valid_symbol(symbol) or (kind == "crypto" and not symbol.endswith("-USDT")):
        raise ValueError("%r is not a supported ticker symbol" % symbol)
    run_id = run_id or time.strftime("%Y%m%d-%H%M%S") + "-" + os.urandom(2).hex()
    run = Run(run_id, symbol, settings, emit, pinned, kind)
    run.cancel_event = cancel_event
    check_cancel(run)
    run.say("start", id=run.id, symbol=symbol, kind=run.kind,
            generated={"utc": run.now.strftime("%Y-%m-%d %H:%M UTC"), "et": run.local.strftime("%a %Y-%m-%d %H:%M ET"),
                       "dhaka": run.dhaka.strftime("%a %Y-%m-%d %H:%M Dhaka")},
            workers=[{"id": w[0], "name": w[1], "skill": w[2], "role": w[3]} for w in WORKERS])
    try:
        if run.kind == "crypto":
            run.clock = {"open": True, "reason": "crypto trades 24/7", "now_new_york": run.local.strftime("%Y-%m-%d %H:%M")}
        else:
            rc, doc, err = run.cli("alerts", ["clock", "--json"], timeout=60, clock=True)
            run.clock = doc if isinstance(doc, dict) else {"open": None, "reason": err or "the clock did not answer"}
            if run.clock.get("calendar_known") is False:
                run.clock = dict(run.clock, open=None, reason="NYSE holiday calendar is unavailable for this year")
    except Exception as e:  # noqa: BLE001
        run.clock = {"open": None, "reason": str(e)[:120]}
    previous_currency = getattr(_FMT, "currency", "USD")
    _FMT.currency = "USDT" if run.kind == "crypto" else "USD"
    if run.kind == "crypto":
        use_24_7()
    try:
        for fn in STEPS:
            check_cancel(run)
            wid = fn.__name__[2:]
            run.begin(wid)
            try:
                rep = fn(run)
            except RunCancelled:
                raise
            except Exception as e:  # noqa: BLE001
                rep = report("error", "%s failed: %s" % (WORKER_NAME[wid], str(e)[:200]),
                             raw={"traceback": traceback.format_exc()[-1800:]})
            check_cancel(run)
            run.finish(wid, rep)
            if wid == "exit" and run.kind == "crypto":
                # Show validated closed-candle direction immediately; never
                # wait 10,000 historical replays or optional filings first.
                quick = final(run, preliminary=True)
                quick["preliminary"] = True
                quick["reports_pending"] = [w[0] for w in WORKERS if w[0] not in run.reports]
                run.say("result", result=quick)
            if wid == "alerts":
                # Technical/risk inputs are complete; do not make the user
                # wait for optional SEC/House scans to see the strategy state.
                # The final result is emitted again once all reports finish.
                early = final(run)
                early["reports_pending"] = ["analyst", "pelosi"]
                run.say("result", result=early)
        check_cancel(run)
        result = final(run)
        run.result = result
        run.say("result", result=result)
    finally:
        if run.kind == "crypto":
            restore_nyse()
        _FMT.currency = previous_currency
    return run


def _cli():
    import argparse
    ap = argparse.ArgumentParser(description="Run the 11 workers on one symbol.")
    ap.add_argument("symbol")
    ap.add_argument("--json", metavar="FILE", help="write the whole run (reports + result) to this file")
    ap.add_argument("--now", help='replay a past New York time, e.g. "2026-12-04 10:15" (testing)')
    a = ap.parse_args()
    pinned = None
    if a.now:
        pinned = entry.parse_now(a.now)
    events = []

    def emit(ev):
        events.append(ev)
        if ev["t"] == "start":
            print("%s  %s  (%s)" % (ev["generated"]["dhaka"], ev["symbol"], ev["kind"]))
        elif ev["t"] == "worker" and "report" in ev:
            r = ev["report"]
            print("  %-12s %-8s %5.1fs  %s" % (r["id"], r["status"], r["seconds"], r["headline"][:150]))
        elif ev["t"] == "result":
            r = ev["result"]
            label = ("PRELIMINARY (replay and other reports pending)" if r.get("preliminary") else
                     "TECHNICAL (analyst and Pelosi pending)" if r.get("reports_pending") else "FINAL")
            print("\n%s  %s  %s\n  %s\n  %s" % (label, r["action"], r["title"], r.get("summary", ""), " | ".join(
                "%s %s" % (lv["label"], lv["value"]) for lv in r.get("levels") or [])))
            if r.get("recap"):
                print("  recap: " + r["recap"])
            if r.get("multi_timeframe"):
                for frame in r["multi_timeframe"].get("frames") or []:
                    if frame.get("status") == "done":
                        print("  %s: %s · close %s · EMA20 %s · closed %s" % (
                            frame["interval"], frame["trend"], money(frame["last"]["close"]),
                            money(frame["ema20"]), frame["last"]["closed_utc"]))
                    else:
                        print("  %s: UNAVAILABLE · %s" % (frame.get("interval", "?"), frame.get("reason", "no candle data")))
                print("  note: Time Machine replays 5m only; the higher-timeframe filter is not backtested.")
            for lv in r.get("reference") or []:
                print("  ref: %s %s (%s)" % (lv["label"], lv["value"], lv.get("hint") or ""))
            for w in r.get("why") or []:
                print("  why: " + w)
            for w in r.get("watch") or []:
                print("  watch: " + w)

    t0 = time.time()
    run = run_pipeline(a.symbol, emit=emit, pinned=pinned)
    print("\n%.1fs total" % (time.time() - t0))
    if a.json:
        with open(a.json, "w", encoding="utf-8") as fh:
            json.dump(clean({"reports": run.reports, "result": run.result}), fh, indent=1)
        print("wrote", a.json)


if __name__ == "__main__":
    _cli()
