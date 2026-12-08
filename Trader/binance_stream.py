#!/usr/bin/env python3
"""Bounded server-side Binance public aggregate-trade relay.

One WebSocket per browser subscriber; the HTTP layer caps subscribers. The
relay coalesces fast trades to at most ten UI updates per second. It never
accesses authenticated, order, wallet, or trading endpoints.
"""
import datetime as dt
import json
import math
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))
import websocket  # vendored websocket-client 1.9.2, Apache-2.0
import binance_market as market

PUSH_INTERVAL = 0.1
HEARTBEAT_SECONDS = 10
MAX_CONNECTION_SECONDS = 30 * 60


def _iso(milliseconds):
    return dt.datetime.fromtimestamp(milliseconds / 1000, dt.timezone.utc).isoformat().replace("+00:00", "Z")


def parse_trade(message, pair, received_ms=None):
    """Accept only a correctly identified, numeric aggregate-trade event."""
    try:
        doc = json.loads(message) if isinstance(message, (str, bytes)) else message
        if not isinstance(doc, dict) or doc.get("e") != "aggTrade" or doc.get("s") != market.exchange_symbol(pair):
            return None
        p, qty = float(doc["p"]), float(doc["q"])
        if not math.isfinite(p) or p <= 0 or not math.isfinite(qty) or qty <= 0:
            return None
        trade_ms, event_ms, trade_id = int(doc["T"]), int(doc["E"]), int(doc["a"])
        now_ms = int(time.time() * 1000) if received_ms is None else int(received_ms)
        # Allow modest clock skew, but never label a far-future/malformed tick live.
        if min(trade_ms, event_ms) < 946684800000 or max(trade_ms, event_ms) > now_ms + 150_000:
            return None
        if trade_ms > event_ms + 5_000 or trade_id < 0:
            return None
        return {"symbol": market.normalize_pair(pair), "exchange_symbol": market.exchange_symbol(pair),
                "price": p, "currency": "USDT", "time": _iso(trade_ms), "trade_time_ms": trade_ms,
                "event_time": _iso(event_ms), "event_time_ms": event_ms, "aggregate_trade_id": trade_id,
                "source": "Binance Spot aggregate trades", "streaming": True}
    except (KeyError, TypeError, ValueError, OverflowError, OSError):
        return None


def relay(pair, send, duration=MAX_CONNECTION_SECONDS):
    """Send status/trade events until the client disconnects or duration expires.

    `send(event_name, data)` must raise if the browser has disconnected.
    WebSocket failures are surfaced, followed by exponential reconnection; the
    browser independently uses a clearly labeled REST fallback while offline.
    """
    pair = market.normalize_pair(pair)
    until = time.monotonic() + max(1, min(duration, MAX_CONNECTION_SECONDS))
    validated = False
    attempt, last_id = 0, -1
    send("status", {"state": "connecting", "message": "Connecting to Binance Spot."})
    while time.monotonic() < until:
        sock = None
        connected_at = None
        try:
            if not validated:
                try:
                    market.validate_pair(pair)
                except market.InvalidPair as exc:
                    send("status", {"state": "invalid", "message": str(exc)})
                    return
                validated = True
            url = market.WS_BASE + market.exchange_symbol(pair).lower() + "@aggTrade"
            sock = websocket.create_connection(url, timeout=10, header=["User-Agent: ArenaMarketDashboard/1.0"])
            # Do not leave a pending last trade sitting for half a second on
            # a quieter pair; coalescing caps update rate, not freshness.
            sock.settimeout(PUSH_INTERVAL)
            connected_at = time.monotonic()
            send("status", {"state": "connected", "message": "Binance connected; waiting for trades."})
            pending, last_push, next_heartbeat = None, 0.0, time.monotonic() + HEARTBEAT_SECONDS
            while time.monotonic() < until:
                try:
                    raw = sock.recv()  # websocket-client automatically responds to ping frames
                    if not raw:
                        raise websocket.WebSocketConnectionClosedException("Binance closed the connection")
                    tick = parse_trade(raw, pair)
                    if tick and tick["aggregate_trade_id"] > last_id:
                        last_id = tick["aggregate_trade_id"]
                        pending = tick
                except websocket.WebSocketTimeoutException:
                    pass
                now = time.monotonic()
                if pending and now - last_push >= PUSH_INTERVAL:
                    send("trade", pending)
                    pending, last_push = None, now
                if now >= next_heartbeat:
                    send("status", {"state": "connected", "heartbeat": True})
                    next_heartbeat = now + HEARTBEAT_SECONDS
            break
        except market.InvalidPair as exc:
            send("status", {"state": "invalid", "message": str(exc)})
            return
        except (market.BinanceError, websocket.WebSocketException, OSError, TimeoutError) as exc:
            # The caller's send must raise ClientGone, not OSError, on a broken
            # HTTP connection, so a lost browser doesn't cause reconnect loops.
            if connected_at is not None and time.monotonic() - connected_at >= 30:
                attempt = 0
            delay = min(2 ** min(attempt, 5), 30)
            attempt += 1
            send("status", {"state": "reconnecting", "retry_seconds": delay,
                            "message": "Binance stream unavailable; reconnecting. REST snapshots may still be available."})
            time.sleep(min(delay, max(0, until - time.monotonic())))
        finally:
            if sock is not None:
                try:
                    sock.close(timeout=1)
                except (OSError, websocket.WebSocketException):
                    pass
    send("status", {"state": "restart", "message": "Refreshing the stream connection."})
