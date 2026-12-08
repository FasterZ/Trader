#!/usr/bin/env python3
"""The website: pick a symbol, the eleven workers run, one result.

  python3 server.py            # http://0.0.0.0:8000

Routes
  GET  /                      the page
  GET  /api/symbols           crypto and stock symbols, quick picks
  GET  /api/clock             New York / Dhaka clocks and the market status
  GET  /api/quote?symbol=X    one labeled market-data snapshot
  GET  /api/stream?symbol=X   Binance Spot real-time trade relay (SSE)
  POST /api/run               {"symbol": "BTC-USDT"} -> {"id": "..."}
  GET  /api/job/<id>?since=N  the worker's reports as they finish, then the result
  GET  /api/runs              earlier runs (saved on disk)
  GET  /api/runs/<id>         one saved run
  GET  /api/settings          budget, max loss, whether a SEC User-Agent is set
  POST /api/settings          save them

Nothing here places an order. A run only reads market data and writes files
under site/runs and site/work.
"""
import hmac
import http.server
import json
import os
import re
import secrets
import shutil
import socketserver
import subprocess
import sys
import threading
import time
import urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import workers  # noqa: E402
import binance_market as binance  # noqa: E402
import binance_stream  # noqa: E402

SITE = workers.SITE
RUNS = os.path.join(SITE, "runs")
WORK = os.path.join(SITE, "work")
SCRATCH = os.path.join(WORK, "_scratch")
SETTINGS_PATH = os.path.join(SITE, "settings.json")
HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8000"))
MAX_ACTIVE = 3
KEEP_RUNS = 200
KEEP_WORK = 40

for d in (RUNS, WORK, SCRATCH):
    os.makedirs(d, exist_ok=True)

JOBS = {}
LOCK = threading.Lock()
RUN_LOCK = threading.Lock()        # serialize shared session mutations and provider requests
STREAM_SLOTS = threading.BoundedSemaphore(12)
_quote_cache = {}
_quote_lock = threading.Lock()
_clock_cache = [0.0, None]
UA_RE = re.compile(r"^[^@\s][^@]{1,60}\s+[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}$")


# ------------------------------------------------------------------ settings

def load_settings():
    out = dict(workers.DEFAULT_SETTINGS)
    try:
        with open(SETTINGS_PATH, encoding="utf-8") as fh:
            s = json.load(fh)
    except (OSError, ValueError):
        s = {}
    for k in ("budget", "max_loss"):
        try:
            out[k] = float(s.get(k, out[k]))
        except (TypeError, ValueError):
            pass
    out["sec_user_agent"] = str(s.get("sec_user_agent") or "").strip()
    return out


def clean_settings(d, old):
    """Keep what is valid; anything invalid keeps its old value and is reported."""
    out, bad = dict(old), []
    for k, lo, hi in (("budget", 100.0, 10_000_000.0), ("max_loss", 1.0, 10_000_000.0)):
        if k in d:
            try:
                v = float(d[k])
                if lo <= v <= hi:
                    out[k] = v
                else:
                    bad.append("%s must be between %s and %s" % (k, lo, hi))
            except (TypeError, ValueError):
                bad.append("%s must be a number" % k)
    if out["max_loss"] > out["budget"]:
        out["max_loss"] = out["budget"]
        bad.append("max loss was capped at the budget")
    if "sec_user_agent" in d:
        ua = str(d.get("sec_user_agent") or "").strip()
        if not ua:
            out["sec_user_agent"] = ""
        elif "\n" in ua or "\r" in ua or not UA_RE.match(ua):
            bad.append("the SEC User-Agent must be a name and an email, like 'Rahim Uddin rahim@example.com'")
        else:
            out["sec_user_agent"] = ua
    return out, bad


def public_settings(s):
    ua = s.get("sec_user_agent") or ""
    domain = ua.split("@")[-1] if "@" in ua else ""
    return {"budget": s["budget"], "max_loss": s["max_loss"], "sec_user_agent_set": bool(ua),
            "sec_user_agent_masked": ("*@%s" % domain) if ua else ""}


def save_settings(s):
    with open(SETTINGS_PATH, "w", encoding="utf-8") as fh:
        json.dump(s, fh, indent=2)
    try:
        os.chmod(SETTINGS_PATH, 0o600)
    except OSError:
        pass


# ------------------------------------------------------------------ jobs

def _housekeep():
    try:
        runs = sorted((f for f in os.listdir(RUNS) if f.endswith(".json") and not f.startswith("_")), reverse=True)
        for f in runs[KEEP_RUNS:]:
            os.remove(os.path.join(RUNS, f))
        dirs = sorted((d for d in os.listdir(WORK) if d != "_scratch"), reverse=True)
        for d in dirs[KEEP_WORK:]:
            shutil.rmtree(os.path.join(WORK, d), ignore_errors=True)
    except OSError:
        pass


def start_job(symbol, settings, kind=None, supersede=None):
    if kind not in (None, "crypto", "stock"):
        return None, "Choose Crypto or Stock."
    try:
        sym = workers.normalize_symbol(symbol, kind)
    except binance.BinanceError as exc:
        return None, str(exc)
    if not workers.valid_symbol(sym):
        return None, "That is not a ticker symbol. Try BTC-USDT, ETH-USDT, AAPL or TSLA."
    if kind == "crypto" and not sym.endswith("-USDT"):
        return None, "Crypto must be a Binance Spot/USDT pair, for example BTC-USDT."
    with LOCK:
        active_states = ("queued", "running", "cancelling")
        if len(JOBS) > 250:
            finished = sorted((j for j in JOBS.values() if j["status"] not in active_states),
                              key=lambda j: j["created"])
            for old in finished[:max(0, len(JOBS) - 200)]:
                JOBS.pop(old["id"], None)
        old = None
        if isinstance(supersede, dict) and isinstance(supersede.get("id"), str) and isinstance(supersede.get("token"), str):
            candidate = JOBS.get(supersede["id"])
            # Only a holder of this per-run secret can supersede the job;
            # IDs alone are not a cancellation grant. A duplicated browser
            # tab may inherit its opener's session storage and token.
            if candidate and candidate.get("cancel_token") and hmac.compare_digest(candidate["cancel_token"].encode(), supersede["token"].encode()):
                old = candidate
        replaceable = old is not None and old["status"] in ("queued", "running")
        active = sum(1 for j in JOBS.values() if j["status"] in active_states)
        if active - int(replaceable) >= MAX_ACTIVE:
            return None, "%d runs are already in progress. Wait for one to finish." % MAX_ACTIVE
        if replaceable:
            old["cancel_event"].set()
            old["status"] = "cancelled" if old["status"] == "queued" else "cancelling"
        jid = time.strftime("%Y%m%d-%H%M%S") + "-" + secrets.token_hex(8)
        job = {"id": jid, "symbol": sym, "kind": kind or ("crypto" if workers.is_crypto(sym) else "stock"),
               "status": "queued", "created": time.time(), "events": [], "reports": {}, "result": None, "error": None,
               "cancel_token": secrets.token_urlsafe(24), "cancel_event": threading.Event()}
        JOBS[jid] = job
    threading.Thread(target=_run_job, args=(jid, settings), daemon=True).start()
    return job, None


def _run_job(jid, settings):
    with RUN_LOCK:
        with LOCK:
            job = JOBS.get(jid)
            if not job:
                return
            if job["cancel_event"].is_set():
                job["status"] = "cancelled"
                return
            job["status"] = "running"

        def emit(ev):
            with LOCK:
                job["events"].append(ev)
                if ev.get("t") == "worker" and "report" in ev:
                    job["reports"][ev["id"]] = ev["report"]
                elif ev.get("t") == "result":
                    job["result"] = ev["result"]

        try:
            _housekeep()
            workers.run_pipeline(job["symbol"], settings=settings, emit=emit, run_id=jid, kind=job["kind"],
                                 cancel_event=job["cancel_event"])
            # Commit under the same lock as supersession so a cancelled partial
            # analysis is never stored as a finished historical run.
            with LOCK:
                if job["cancel_event"].is_set():
                    raise workers.RunCancelled("Analysis superseded.")
                saved = {"id": jid, "symbol": job["symbol"], "kind": job["kind"], "created": job["created"],
                         "reports": job["reports"], "result": job["result"]}
                path = os.path.join(RUNS, jid + ".json")
                with open(path + ".tmp", "w", encoding="utf-8") as fh:
                    json.dump(saved, fh)
                os.replace(path + ".tmp", path)
                job["status"] = "done"
        except workers.RunCancelled:
            with LOCK:
                job["status"] = "cancelled"
                job["events"].append({"t": "cancelled", "message": "Superseded by a newer analysis."})
            # A cancelled run is not history; remove its transient per-run
            # config (which may contain the user's private SEC contact).
            shutil.rmtree(os.path.join(WORK, jid), ignore_errors=True)
        except Exception as e:  # noqa: BLE001
            with LOCK:
                job["status"] = "error"
                job["error"] = str(e)[:300]
                job["events"].append({"t": "error", "message": job["error"]})


def _job_view(job, since):
    with LOCK:
        evs = job["events"][since:]
        return {"id": job["id"], "symbol": job["symbol"], "kind": job["kind"], "status": job["status"],
                "events": evs, "next": since + len(evs), "result": job["result"], "error": job["error"]}


def _runs_list():
    out = []
    try:
        names = sorted((f for f in os.listdir(RUNS) if f.endswith(".json") and not f.startswith("_")), reverse=True)
    except OSError:
        names = []
    for f in names[:40]:
        try:
            with open(os.path.join(RUNS, f), encoding="utf-8") as fh:
                doc = json.load(fh)
        except (OSError, ValueError):
            continue
        r = doc.get("result") or {}
        out.append({"id": doc.get("id") or f[:-5], "symbol": doc.get("symbol"), "kind": doc.get("kind"),
                    "created": doc.get("created"), "action": r.get("action"), "tone": r.get("tone"),
                    "title": r.get("title"), "generated": r.get("generated", {}).get("dhaka")})
    return out


# ------------------------------------------------------------------ helpers for the page

def _skill(args, timeout=30):
    p = subprocess.run([workers.PY, os.path.join(workers.SKILLS, "trader-alerts", "alerts.py")] + args,
                       cwd=SCRATCH, capture_output=True, text=True, timeout=timeout)
    try:
        return json.loads(p.stdout)
    except ValueError:
        return None


def _symbols_payload():
    picks = ["TSLA", "LLY", "PLTR", "COST", "PANW"]
    as_of = ""
    try:
        with open(os.path.join(workers.STOCK_ROOT, "watchlist.json"), encoding="utf-8") as fh:
            wl = json.load(fh)
        hits = wl.get("hits") or []
        as_of = wl.get("as_of") or ""
        ranked = sorted(hits, key=lambda h: -(float(h.get("price") or 0) * float(h.get("volume") or 0)))
        for h in ranked:
            s = str(h.get("symbol") or "").upper().replace(".", "-")
            if s and s not in picks and len(picks) < 14:
                picks.append(s)
    except (OSError, ValueError):
        pass
    markets, market_source = binance.markets()
    active = set(markets)
    known_names = {binance.normalize_pair(s): n for s, n in workers.CRYPTO.items()}
    favorites = ["BTC-USDT", "ETH-USDT", "BNB-USDT", "SOL-USDT", "XRP-USDT", "DOGE-USDT"] + workers.top_crypto(30)
    top = list(dict.fromkeys(s for s in favorites if s in active))[:15]
    return {"crypto": [{"symbol": s, "name": known_names.get(s, s[:-5])} for s in markets],
            "crypto_top": [{"symbol": s, "name": known_names.get(s, s[:-5])} for s in top],
            "crypto_source": market_source, "stocks": workers.STOCKS, "stock_picks": picks, "watchlist_as_of": as_of,
            "counts": {"crypto": len(markets), "stocks": len(workers.STOCKS)}}


_SYMBOLS = [0.0, None]
_SYMBOLS_LOCK = threading.Lock()


def symbols_payload():
    with _SYMBOLS_LOCK:
        if _SYMBOLS[1] is None or time.time() - _SYMBOLS[0] > 6 * 3600:
            _SYMBOLS[0], _SYMBOLS[1] = time.time(), _symbols_payload()
        return _SYMBOLS[1]


def clock_payload():
    now = time.time()
    if now - _clock_cache[0] < 15 and _clock_cache[1]:
        # This timestamp must not be cached: the browser uses it to estimate
        # device/server clock offset and incoming trade delivery delay.
        return dict(_clock_cache[1], server_time_ms=int(time.time() * 1000))
    import datetime
    utc = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None, second=0, microsecond=0)
    doc = _skill(["clock", "--json"]) or {}
    market_open = doc.get("open") if isinstance(doc.get("open"), bool) and doc.get("calendar_known") is not False else None
    out = {"utc": utc.strftime("%Y-%m-%d %H:%M UTC"), "dhaka": workers.dhaka(utc).strftime("%a %d %b %H:%M"),
            "new_york": doc.get("now_new_york"), "open": market_open, "reason": doc.get("reason") or "",
            "next_open": doc.get("next_open") or "", "opens": doc.get("opens"), "closes": doc.get("closes")}
    _clock_cache[0], _clock_cache[1] = now, out
    return dict(out, server_time_ms=int(time.time() * 1000))


def quote_payload(symbol, kind=None):
    if kind not in (None, "crypto", "stock"):
        return None, "Choose crypto or stock."
    try:
        sym = workers.normalize_symbol(symbol, kind)
    except binance.BinanceError as exc:
        return None, str(exc)
    if not workers.valid_symbol(sym):
        return None, "not a ticker symbol"
    effective_kind = kind or ("crypto" if workers.is_crypto(sym) else "stock")
    key = (sym, effective_kind)
    with _quote_lock:
        hit = _quote_cache.get(key)
    # During a stream outage the clearly labelled crypto REST fallback
    # refreshes more frequently; stocks keep their existing snapshot cache.
    if hit and time.time() - hit[0] < (2 if effective_kind == "crypto" else 8):
        return hit[1], None
    if effective_kind == "crypto":
        try:
            binance.validate_pair(sym)
            out = binance.quote(sym)
        except binance.BinanceError as exc:
            return None, str(exc)
    else:
        doc = _skill(["quote", sym, "--json"]) or {}
        q = (doc.get("quotes") or {}).get(sym)
        if not q:
            errs = doc.get("errors") or []
            return None, (errs[0] if errs else "no quote for %s" % sym)
        if q.get("currency") and q["currency"].upper() != "USD":
            return None, "quote currency is %s, not USD" % q["currency"]
        change = 100.0 * (q["price"] / q["prev_close"] - 1) if q.get("prev_close") else None
        out = {"symbol": sym, "price": q["price"], "prev_close": q.get("prev_close"), "change_pct": change,
               "currency": q.get("currency") or "USD", "time": q.get("time"), "source": q.get("source"),
               "open": q.get("open"), "high": q.get("high"), "low": q.get("low"), "streaming": False}
    with _quote_lock:
        if len(_quote_cache) >= 256 and key not in _quote_cache:
            oldest = min(_quote_cache, key=lambda k: _quote_cache[k][0])
            _quote_cache.pop(oldest, None)
        _quote_cache[key] = (time.time(), out)
    return out, None


class ClientGone(Exception):
    """The browser or its proxy closed an SSE connection."""


# ------------------------------------------------------------------ HTTP

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "TraderWorkers/1.0"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8"):
        if isinstance(body, (dict, list)):
            body = json.dumps(body)
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        if self.close_connection:
            self.send_header("Connection", "close")
        self.send_header("Content-Security-Policy",
                         "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; "
                         "img-src 'self' data:; connect-src 'self' wss://data-stream.binance.vision; base-uri 'none'; form-action 'self'")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _stream(self, raw_symbol):
        if self.command == "HEAD":
            return self._send(405, {"error": "stream requires GET"})
        origin = self.headers.get("Origin")
        host = self.headers.get("X-Forwarded-Host") or self.headers.get("Host", "")
        if origin and urllib.parse.urlparse(origin).netloc.lower() != host.lower():
            return self._send(403, {"error": "cross-origin stream rejected"})
        try:
            sym = binance.normalize_pair(raw_symbol)
        except binance.BinanceError as exc:
            return self._send(400, {"error": str(exc)})
        if not STREAM_SLOTS.acquire(blocking=False):
            return self._send(503, {"error": "stream capacity reached; retry later"})
        self.close_connection = True
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, no-store, no-transform")
            self.send_header("X-Accel-Buffering", "no")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Connection", "close")
            self.end_headers()
            self.connection.settimeout(12)

            def send(name, data):
                chunk = ("event: " + name + "\ndata: " + json.dumps(data, separators=(",", ":")) + "\n\n").encode("utf-8")
                try:
                    self.wfile.write(chunk)
                    self.wfile.flush()
                except (OSError, ValueError) as exc:
                    raise ClientGone() from exc

            try:
                self.wfile.write(b"retry: 5000\n\n")
                self.wfile.flush()
                binance_stream.relay(sym, send)
            except ClientGone:
                pass
            except (BrokenPipeError, ConnectionResetError, TimeoutError):
                pass
            except Exception:  # no traceback or internal details to the browser
                try:
                    send("status", {"state": "reconnecting", "message": "Stream relay failed; REST snapshots may still be available."})
                except ClientGone:
                    pass
        finally:
            STREAM_SLOTS.release()

    def _body(self):
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return {}
        if n <= 0 or n > 20000:
            return {}
        try:
            return json.loads(self.rfile.read(n).decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return {}

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        path, q = u.path, urllib.parse.parse_qs(u.query)
        try:
            if path in ("/", "/index.html"):
                with open(os.path.join(SITE, "index.html"), "rb") as fh:
                    return self._send(200, fh.read(), "text/html; charset=utf-8")
            if path == "/healthz":
                return self._send(200, {"ok": True})
            if path == "/api/symbols":
                return self._send(200, symbols_payload())
            if path == "/api/clock":
                return self._send(200, clock_payload())
            if path == "/api/quote":
                sym = (q.get("symbol") or [""])[0]
                kind = (q.get("kind") or [None])[0]
                doc, err = quote_payload(sym, kind)
                return self._send(200 if doc else 404, doc or {"error": err})
            if path == "/api/stream":
                return self._stream((q.get("symbol") or [""])[0])
            if path.startswith("/api/job/"):
                jid = path[len("/api/job/"):]
                job = JOBS.get(jid)
                if not job:
                    return self._send(404, {"error": "no such run"})
                try:
                    since = max(0, int((q.get("since") or ["0"])[0]))
                except ValueError:
                    since = 0
                return self._send(200, _job_view(job, since))
            if path == "/api/runs":
                return self._send(200, {"runs": _runs_list()})
            if path.startswith("/api/runs/"):
                jid = os.path.basename(path[len("/api/runs/"):])
                if not re.match(r"^[0-9\-a-f]+$", jid):
                    return self._send(404, {"error": "no such run"})
                try:
                    with open(os.path.join(RUNS, jid + ".json"), encoding="utf-8") as fh:
                        return self._send(200, json.load(fh))
                except (OSError, ValueError):
                    return self._send(404, {"error": "no such run"})
            if path == "/api/settings":
                return self._send(200, public_settings(load_settings()))
            return self._send(404, {"error": "not found"})
        except (ConnectionError, TimeoutError):
            # The browser can close or replace a pending request normally.
            self.close_connection = True
            return
        except Exception as e:  # noqa: BLE001
            try:
                return self._send(500, {"error": str(e)[:300]})
            except (ConnectionError, TimeoutError):
                self.close_connection = True
                return

    def do_HEAD(self):
        self.do_GET()

    def do_POST(self):
        # Rejected POSTs can have unread bodies; close the connection so those
        # bytes cannot be interpreted as a second HTTP/1.1 request.
        self.close_connection = True
        u = urllib.parse.urlparse(self.path)
        path = u.path
        try:
            if not self.headers.get("Content-Type", "").lower().startswith("application/json"):
                return self._send(415, {"error": "send application/json"})
            origin = self.headers.get("Origin")
            host = self.headers.get("X-Forwarded-Host") or self.headers.get("Host", "")
            if origin and urllib.parse.urlparse(origin).netloc.lower() != host.lower():
                return self._send(403, {"error": "cross-origin request rejected"})
            if path == "/api/run":
                body = self._body()
                if not isinstance(body, dict):
                    return self._send(400, {"error": "expected a JSON object"})
                job, err = start_job(body.get("symbol"), load_settings(), body.get("kind"), body.get("supersede"))
                if err:
                    return self._send(400, {"error": err})
                return self._send(200, {"id": job["id"], "symbol": job["symbol"], "kind": job["kind"],
                                        "status": job["status"], "cancel_token": job["cancel_token"]})
            if path == "/api/settings":
                body = self._body()
                if not isinstance(body, dict):
                    return self._send(400, {"error": "expected a JSON object"})
                new, bad = clean_settings(body, load_settings())
                save_settings(new)
                return self._send(200, dict(public_settings(new), problems=bad))
            return self._send(404, {"error": "not found"})
        except (ConnectionError, TimeoutError):
            # The browser can close or replace a pending request normally.
            self.close_connection = True
            return
        except Exception as e:  # noqa: BLE001
            try:
                return self._send(500, {"error": str(e)[:300]})
            except (ConnectionError, TimeoutError):
                self.close_connection = True
                return


class Server(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    srv = Server((HOST, PORT), Handler)
    print("Eleven workers, one result: http://%s:%d" % (HOST, PORT), flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
