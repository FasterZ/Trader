#!/usr/bin/env python3
"""Closed Binance crypto candles and a transparent multi-timeframe trend filter.

This independent example is not a bundled skill, an investment forecast or an
account-aware risk check. Only completed, current, contiguous UTC candles can
contribute to a decision. The 5m entry and its replay remain separate.
"""
import concurrent.futures
import datetime
import math

import binance_market as binance

INTERVALS = ("1h", "2h", "4h", "1d")
FETCH_LIMIT = 121             # enough warm-up + the current forming candle
MIN_CLOSED = 60               # allow at least 40 recursive EMA updates
CHART_CANDLES = 24


def _iso_ms(ms):
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).isoformat().replace("+00:00", "Z")


def _ema_series(values, period=20):
    """An EMA seeded with the first period's simple mean; full precision."""
    if len(values) < period:
        return []
    ema = sum(values[:period]) / period
    result = [ema]
    alpha = 2.0 / (period + 1.0)
    for x in values[period:]:
        ema += alpha * (x - ema)
        result.append(ema)
    return result


def _bad(interval, message):
    return {"interval": interval, "status": "unavailable", "trend": None, "reason": str(message)[:180]}


def evaluate_interval(interval, rows, asof_ms):
    """Compute one interval, excluding the forming candle and future bars.

    Require the most recent expected closed UTC candle and at least 60
    consecutive completed candles. An old/missing/gappy feed must not vote.
    A bias is based on the latest close vs EMA20 plus its 3-candle slope.
    The separate previous-candle breakout is descriptive, not the entry rule.
    """
    if interval not in INTERVALS:
        return _bad(interval, "Unsupported analysis timeframe.")
    step = binance.INTERVAL_MS[interval]
    try:
        asof_ms = int(asof_ms)
        if not isinstance(rows, list):
            return _bad(interval, "Candle data was not available.")
        closed = []
        prior = None
        for row in rows:
            if not isinstance(row, (tuple, list)) or len(row) < 7:
                return _bad(interval, "A candle was malformed.")
            t, end = int(row[0]), int(row[6])
            if t < 0 or t % step or end != t + step - 1:
                return _bad(interval, "A candle has an invalid UTC time grid.")
            if prior is not None and t <= prior:
                return _bad(interval, "Candle times were duplicated or out of order.")
            prior = t
            # An already-open bar can appear in the API response, but it is
            # never used before the precise end of its own interval.
            if end >= asof_ms:
                continue
            o, h, low, close, vol = (float(x) for x in row[1:6])
            if (not all(math.isfinite(v) for v in (o, h, low, close, vol)) or
                    min(o, h, low, close) <= 0 or vol < 0 or
                    h < max(o, close, low) or low > min(o, close, h)):
                return _bad(interval, "A candle has invalid prices or volume.")
            closed.append([t, o, h, low, close, vol, end])
    except (TypeError, ValueError, OverflowError):
        return _bad(interval, "Candle values or timestamps were invalid.")
    expected_last_open = (asof_ms // step - 1) * step
    if not closed or closed[-1][0] != expected_last_open:
        return _bad(interval, "The latest expected closed candle is missing or stale.")
    # A contiguous suffix is sufficient; older gaps do not contaminate EMA.
    contiguous = [closed[-1]]
    for row in reversed(closed[:-1]):
        if row[0] != contiguous[-1][0] - step:
            break
        contiguous.append(row)
    contiguous.reverse()
    if len(contiguous) < MIN_CLOSED:
        return _bad(interval, "Only %d consecutive closed candles; at least %d required." % (len(contiguous), MIN_CLOSED))
    closes = [r[4] for r in contiguous]
    emas = _ema_series(closes, 20)
    ema, ema_3ago = emas[-1], emas[-4]
    close = contiguous[-1][4]
    if close > ema and ema > ema_3ago:
        trend = "BULLISH"
    elif close < ema and ema < ema_3ago:
        trend = "BEARISH"
    else:
        trend = "NEUTRAL"
    slope = "rising" if ema > ema_3ago else ("falling" if ema < ema_3ago else "flat")
    last, prev = contiguous[-1], contiguous[-2]
    breakout = "UP" if close > prev[2] else ("DOWN" if close < prev[3] else "NONE")
    return {"interval": interval, "status": "done", "trend": trend, "ema20": ema,
            "ema20_three_bars_ago": ema_3ago, "slope": slope, "breakout": breakout,
            "previous_high": prev[2], "previous_low": prev[3],
            "last": {"open": last[1], "high": last[2], "low": last[3], "close": last[4], "volume": last[5],
                     "open_utc": _iso_ms(last[0]), "closed_utc": _iso_ms(last[0] + step)},
            "bars_used": len(contiguous),
            "candles": [{"t": r[0], "o": r[1], "h": r[2], "l": r[3], "c": r[4]} for r in contiguous[-CHART_CANDLES:]]}


def combine(frames, asof_ms):
    """Three agreeing trends out of all four; incomplete is never a vote."""
    by_interval = {f.get("interval"): f for f in frames}
    ordered = [by_interval.get(k) or _bad(k, "No result for this timeframe.") for k in INTERVALS]
    done = [f for f in ordered if f.get("status") == "done" and f.get("trend") in ("BULLISH", "BEARISH", "NEUTRAL")]
    bulls = sum(f["trend"] == "BULLISH" for f in done)
    bears = sum(f["trend"] == "BEARISH" for f in done)
    neutral = sum(f["trend"] == "NEUTRAL" for f in done)
    complete = len(done) == len(INTERVALS)
    if not complete:
        bias = "UNAVAILABLE"
    elif bulls >= 3:
        bias = "LONG"
    elif bears >= 3:
        bias = "SHORT"
    else:
        bias = "MIXED"
    return {"status": "complete" if complete else "incomplete", "bias": bias,
            "bullish": bulls, "bearish": bears, "neutral": neutral, "available": len(done),
            "required": len(INTERVALS), "agreement_needed": 3, "frames": ordered,
            "source": "Binance Spot / USDT", "asof_utc": _iso_ms(asof_ms),
            "method": "Bullish: close above EMA20 and EMA20 above its value 3 candles ago. Bearish: both below. Otherwise neutral.",
            "rule": "All 4 timeframes must be available. At least 3 trends must agree with the separate 5-minute breakout.",
            "limits": "Correlated timeframes are not independent votes or a forecast. The existing replay uses 5-minute data only and does not backtest this filter."}


def combine_rows(asof_ms, raw, errors=None):
    """Analyze pre-fetched native interval rows, preserving partial failures."""
    errors = errors or {}
    frames = [_bad(iv, errors[iv]) if iv in errors else evaluate_interval(iv, raw.get(iv), asof_ms)
              for iv in INTERVALS]
    return combine(frames, asof_ms)


def analyze_crypto(pair, asof_ms, daily_rows=None):
    """Fetch real 1h/2h/4h bars concurrently and reuse scanner's daily rows."""
    raw, errors = {}, {}
    if daily_rows is not None:
        raw["1d"] = daily_rows
    fetch = [iv for iv in INTERVALS if iv not in raw]
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(fetch) or 1) as pool:
        futures = {iv: pool.submit(binance.klines, pair, iv, limit=FETCH_LIMIT, end_ms=asof_ms) for iv in fetch}
        for iv in fetch:
            try:
                raw[iv] = futures[iv].result()
            except Exception as exc:  # independent intervals can fail separately
                errors[iv] = str(exc)[:180] or "Binance candles were unavailable."
    return combine_rows(asof_ms, raw, errors)
