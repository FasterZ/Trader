#!/usr/bin/env python3
"""Offline tests of Binance Spot/USDT adapters, clock and streaming safety."""
import datetime
import json
import math
import os
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import binance_market as market
import binance_stream as stream
import workers


class BinanceSymbols(unittest.TestCase):
    def test_normalization_and_currency_are_explicit(self):
        for text in ('btc', 'BTCUSDT', 'BTC-USDT', 'BTC/USDT', 'BTC-USD'):
            self.assertEqual(market.normalize_pair(text), 'BTC-USDT')
        self.assertEqual(market.normalize_pair('TUSD'), 'TUSD-USDT')
        self.assertEqual(market.normalize_pair('FDUSD'), 'FDUSD-USDT')
        self.assertEqual(market.normalize_pair('1000SATS-USDT'), '1000SATS-USDT')
        self.assertTrue(workers.valid_symbol('1000SATS-USDT'))
        for text in ('BTC-EUR', '../BTC', '<BTC>', '', 'USDT'):
            with self.assertRaises(market.BinanceError, msg=text):
                market.normalize_pair(text)

    def test_active_pair_requires_current_spot_status(self):
        row = {'symbol': 'BTCUSDT', 'baseAsset': 'BTC', 'quoteAsset': 'USDT',
               'status': 'TRADING', 'isSpotTradingAllowed': True}
        with patch.object(market, '_get', return_value={'symbols': [row]}):
            self.assertEqual(market.validate_pair('BTC-USDT'), 'BTC-USDT')
        with patch.object(market, '_get', return_value={'symbols': [dict(row, status='BREAK')]}):
            with self.assertRaises(market.InvalidPair):
                market.validate_pair('BTC-USDT')
        with patch.object(market, '_get', return_value={'symbols': [dict(row, quoteAsset='USD')]}):
            with self.assertRaises(market.InvalidPair):
                market.validate_pair('BTC-USDT')

    def test_price_formatter_never_labels_usdt_as_usd(self):
        before = getattr(workers._FMT, 'currency', 'USD')
        try:
            workers._FMT.currency = 'USDT'
            self.assertEqual(workers.money(0.050179), '0.050179 USDT')
            self.assertEqual(workers.money(48509.69), '48,509.69 USDT')
            self.assertEqual(workers.money0(5000), '5,000 USDT')
        finally:
            workers._FMT.currency = before
        self.assertEqual(workers.money(0.050179), '$0.050179')


class BinanceData(unittest.TestCase):
    def test_snapshot_uses_real_trade_time_and_separate_24h_stats(self):
        t = int(time.time() * 1000)
        stats = {'symbol': 'BTCUSDT', 'priceChangePercent': '1.5', 'openPrice': '100',
                 'highPrice': '105', 'lowPrice': '98', 'closeTime': t - 4000}
        trade = {'price': '102.75', 'time': t - 1000}
        with patch.object(market, '_get', side_effect=[stats, [trade]]):
            q = market.quote('BTC-USDT')
        self.assertEqual(q['currency'], 'USDT')
        self.assertEqual(q['price'], 102.75)
        self.assertEqual(q['trade_time_ms'], t - 1000)
        self.assertNotEqual(q['time'], q['stats_time'])
        self.assertFalse(q['streaming'])
        self.assertEqual(q['change_basis'], 'rolling 24h')
        self.assertNotIn('prev_close', q)

    def test_candle_grid_and_chart_schema(self):
        start = (int(time.time() * 1000) // market.CANDLE_MS) * market.CANDLE_MS
        row = [start, '100', '102', '99', '101', '1.25', start + market.CANDLE_MS - 1]
        with patch.object(market, '_get', return_value=[row]):
            candles = market.klines('BTC-USDT', '5m')
        chart = json.loads(market.chart_text('BTC-USDT', '5m', candles, now_ms=start + market.CANDLE_MS,
                                            internal_symbol='BINANCE'))['chart']['result'][0]
        self.assertEqual(chart['meta']['currency'], 'USDT')
        self.assertEqual(chart['meta']['source'], 'Binance Spot')
        self.assertEqual(chart['meta']['symbol'], 'BINANCE')
        self.assertEqual(chart['meta']['exchangeSymbol'], 'BTCUSDT')
        self.assertEqual(chart['indicators']['quote'][0]['close'], [101])
        with patch.object(market, '_get', return_value=[row[:6] + [row[6] + 1]]):
            with self.assertRaises(market.BinanceError):
                market.klines('BTC-USDT', '5m')
        bad = list(row); bad[2] = '90'
        with patch.object(market, '_get', return_value=[bad]):
            with self.assertRaises(market.BinanceError):
                market.klines('BTC-USDT', '5m')

    def test_pagination_cache_refreshes_newest_candle(self):
        now = (int(time.time() * 1000) // market.CANDLE_MS) * market.CANDLE_MS
        rows = [[t, 100., 101., 99., 100., 1., t + market.CANDLE_MS - 1]
                for t in range(now - 4 * 86400000, now + 1, market.CANDLE_MS)]
        calls = []
        def fake(pair, interval, limit=500, end_ms=None, start_ms=None):
            calls.append((end_ms, start_ms))
            vals = [r for r in rows if (start_ms is None or r[0] >= start_ms) and (end_ms is None or r[0] <= end_ms)]
            return vals[:limit] if start_ms is not None else vals[-limit:]
        with tempfile.TemporaryDirectory() as tmp, patch.object(market, 'CACHE', tmp), \
                patch.object(market, 'HISTORY_DAYS', 4), patch.object(market, 'klines', side_effect=fake):
            first = json.loads(market.history_chart('BTC-USDT', now, 'BINANCE'))
            self.assertGreaterEqual(len(calls), 2)
            count = len(calls)
            second = json.loads(market.history_chart('BTC-USDT', now, 'BINANCE'))
            self.assertEqual(len(calls), count + 1)
            self.assertIsNotNone(calls[-1][1])  # refresh the latest candle rather than a frozen cache
            result = second['chart']['result'][0]
            self.assertEqual(result['meta']['currency'], 'USDT')
            self.assertEqual(result['meta']['symbol'], 'BINANCE')
            self.assertEqual(result['timestamp'][-1], now // 1000)
            self.assertEqual(len(first['chart']['result'][0]['timestamp']), len(result['timestamp']))

    def test_history_download_can_stop_between_pages(self):
        now = (int(time.time() * 1000) // market.CANDLE_MS) * market.CANDLE_MS
        calls, checks = [], []
        def cancelled():
            checks.append(1)
            if len(checks) == 3: raise workers.RunCancelled()
        def fetch(*args, **kwargs):
            calls.append(1)
            return [[now - i * market.CANDLE_MS, 100., 101., 99., 100., 1.,
                     now - i * market.CANDLE_MS + market.CANDLE_MS - 1] for i in range(999, -1, -1)]
        with tempfile.TemporaryDirectory() as tmp, patch.object(market, 'CACHE', tmp), \
             patch.object(market, 'klines', side_effect=fetch):
            with self.assertRaises(workers.RunCancelled):
                market.history_chart('BTC-USDT', now, check_cancel=cancelled)
        self.assertEqual(len(calls), 1)

    def test_bad_exchange_clock_blocks_analysis(self):
        with patch.object(market, 'server_time_ms', return_value=1000000):
            with self.assertRaises(market.BinanceError):
                market.check_exchange_clock(now_ms=0)
            self.assertEqual(market.check_exchange_clock(now_ms=999000), 1000000)

    def test_crypto_scanner_uses_binance_not_yahoo(self):
        now = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None, second=0, microsecond=0)
        ms = workers.entry.ts_of(now) * 1000
        day_start = ms // 86400000 * 86400000
        candles = []
        for i in range(60, -1, -1):
            t = day_start - i * 86400000
            c = 100 + math.sin(i / 3) * 2 + (60 - i) * .01
            candles.append([t, c, c + 1, c - 1, c, 10, t + 86400000 - 1])
        end = workers.entry.ts_of(now)
        grid = end // 300 * 300
        bars = [{'t': t, 'o': 100, 'h': 101, 'l': 99, 'c': 100, 'v': 1}
                for t in range(grid - 100 * 300, grid + 1, 300)]
        run = type('R', (), {})()
        run.symbol = 'BTC-USDT'; run.kind = 'crypto'; run.now = now; run.pinned = None
        run.data = {}; run.dead = None
        fake_q = {'price': 100, 'trade_time_ms': ms, 'currency': 'USDT', 'open24h': 99}
        with patch.object(market, 'check_exchange_clock'), patch.object(market, 'validate_pair'), \
                patch.object(market, 'quote', return_value=fake_q), patch.object(market, 'klines', return_value=candles), \
                patch.object(workers, 'chart_5m', return_value={'bars': bars, 'data_time': end}), \
                patch.object(workers.scanner, 'yahoo_get', side_effect=AssertionError('Yahoo called for crypto')):
            r = workers.w_scanner(run)
        self.assertEqual(r['status'], 'done')
        self.assertIsNone(run.dead)
        self.assertIn('crypto', run.data)
        self.assertTrue(any('USDT, not USD' in n for n in r['notes']))


    def test_entry_report_uses_unrounded_crypto_prices(self):
        now = datetime.datetime(2026, 12, 2, 17, 32)  # 12:32 New York
        now_ts = workers.entry.ts_of(now)
        start_ts = workers.entry.ts_of(datetime.datetime(2026, 12, 2, 5, 0))
        bars = [{'t': t, 'o': .05042, 'h': .05055, 'l': .05020, 'c': .05042, 'v': 10}
                for t in range(start_ts, now_ts // 300 * 300, 300)]
        hour_start_ts = now_ts // 3600 * 3600
        last = bars[-1]
        d = {'chart': {'symbol': 'DOGE-USDT', 'bars': bars, 'data_time': now_ts},
             'bars': bars, 'prev': [b for b in bars if hour_start_ts - 3600 <= b['t'] < hour_start_ts],
             'hi': .05055, 'lo': .05020, 'atr': .00017, 'atr_n': 14, 'last': last,
             'hour_start': workers.entry.to_eastern(workers.entry.utc_of(hour_start_ts)),
             'prev_start': workers.entry.to_eastern(workers.entry.utc_of(hour_start_ts - 3600)),
             'hour_start_ts': hour_start_ts}
        run = type('R', (), {})()
        run.symbol = 'DOGE-USDT'; run.now = now; run.data = {'crypto': d}
        previous = getattr(workers._FMT, 'currency', 'USD')
        try:
            workers._FMT.currency = 'USDT'; workers.use_24_7()
            rep = workers.entry_crypto(run)
        finally:
            workers.restore_nyse(); workers._FMT.currency = previous
        self.assertIn('0.05055 USDT', rep['headline'])
        self.assertTrue(any('0.05055 USDT' in f['value'] and '0.0502 USDT' in f['value']
                            for f in rep['facts'] if f['label'].startswith("Pack's opening")))
        self.assertEqual(rep['raw']['level'], .05055)
        self.assertEqual(rep['raw']['last']['close'], .05042)
        self.assertNotIn('$', json.dumps(rep))

    def test_superseded_replay_stops_before_its_next_horizon(self):
        now = datetime.datetime(2026, 12, 2, 17, 32)
        cancel = threading.Event()
        p = {'key': 'long_level', 'side': 'long', 'state': 'conditional', 'label': 'Long',
             'plan': {'symbol': 'BTC-USDT', 'date': '2026-12-02', 'setup': 'level'},
             'entry': 100., 'stop': 99., 'target': 102., 'entry_min': 12 * 60 + 30}
        run = type('R', (), {})()
        run.symbol = 'BTC-USDT'; run.kind = 'crypto'; run.now = now; run.dead = None
        run.data = {'plans': [p]}; run.cancel_event = cancel
        def fake_tm(*args, **kwargs):
            cancel.set(); return {'error': 'cancelled after one horizon'}
        with patch.object(market, 'history_chart', return_value='{}'), \
             patch.object(workers, 'tm_safe', side_effect=fake_tm) as replay:
            with self.assertRaises(workers.RunCancelled): workers.w_timemachine(run)
        self.assertEqual(replay.call_count, 1)

    def test_long_or_digit_pair_uses_private_replay_alias_only(self):
        now = datetime.datetime(2026, 12, 2, 17, 32)
        plan = {'symbol': '1000SATS-USDT', 'date': '2026-12-02', 'setup': 'level'}
        scenario = {'key': 'long_level', 'side': 'long', 'state': 'conditional', 'label': 'Long',
                    'plan': plan, 'entry': .001, 'stop': .0009, 'target': .0012,
                    'risk': .0001, 'risk_pct': 10, 'entry_min': 12 * 60 + 30}
        run = type('R', (), {})()
        run.symbol = '1000SATS-USDT'; run.kind = 'crypto'; run.now = now; run.dead = None; run.data = {'plans': [scenario]}
        seen = []
        def fake_tm(*args, **kwargs):
            seen.append((args, kwargs))
            return {'error': 'test only'}
        with patch.object(market, 'history_chart', return_value='{}') as history, \
                patch.object(workers, 'tm_safe', side_effect=fake_tm):
            workers.w_timemachine(run)
        self.assertEqual(history.call_args.args[0], '1000SATS-USDT')
        self.assertEqual(history.call_args.kwargs['internal_symbol'], 'BINANCE')
        self.assertEqual(seen[0][0][1], 'BINANCE')
        self.assertEqual(seen[0][1]['data_source'], 'binance_spot')


class BinanceStreaming(unittest.TestCase):
    def event(self):
        now = int(time.time() * 1000)
        return {'e': 'aggTrade', 's': 'BTCUSDT', 'p': '50000.12', 'q': '0.01',
                'T': now - 4, 'E': now, 'a': 123}

    def test_only_valid_identified_trades_pass(self):
        event = self.event()
        tick = stream.parse_trade(json.dumps(event), 'BTC-USDT')
        self.assertTrue(tick['streaming'])
        self.assertEqual(tick['currency'], 'USDT')
        self.assertEqual(tick['aggregate_trade_id'], 123)
        self.assertEqual(tick['trade_time_ms'], event['T'])
        for change in ({'s': 'ETHUSDT'}, {'p': 'nan'}, {'p': '-1'}, {'q': '0'},
                       {'E': event['E'] + 180000}, {'a': -1}, {'e': 'other'}):
            self.assertIsNone(stream.parse_trade(dict(event, **change), 'BTC-USDT'), msg=change)
        self.assertIsNone(stream.parse_trade('{bad json', 'BTC-USDT'))

    def test_stream_reports_disconnect_and_reconnects(self):
        event = json.dumps(self.event())
        class Done(Exception):
            pass
        class Socket:
            def settimeout(self, n): self.timeout = n
            def recv(self): return event
            def close(self, timeout=1): self.closed = True
        sock = Socket(); seen = []
        def send(name, data):
            seen.append((name, data))
            if name == 'trade': raise Done()
        with patch.object(market, 'validate_pair', return_value='BTC-USDT'), \
                patch.object(stream.websocket, 'create_connection', side_effect=[stream.websocket.WebSocketException('offline'), sock]) as connect, \
                patch.object(stream.time, 'sleep', return_value=None):
            with self.assertRaises(Done): stream.relay('BTC-USDT', send, duration=5)
        self.assertEqual(connect.call_count, 2)
        states = [data['state'] for name, data in seen if name == 'status']
        self.assertEqual(states[:3], ['connecting', 'reconnecting', 'connected'])
        self.assertEqual(seen[-1][1]['symbol'], 'BTC-USDT')
        self.assertLessEqual(sock.timeout, 0.1)
        self.assertTrue(sock.closed)

    def test_invalid_pair_is_not_reconnected_forever(self):
        seen = []
        with patch.object(market, 'validate_pair', side_effect=market.InvalidPair('pair not active')), \
                patch.object(stream.websocket, 'create_connection') as connect:
            stream.relay('BTC-USDT', lambda event, data: seen.append((event, data)), duration=3)
        connect.assert_not_called()
        self.assertEqual(seen[-1][1]['state'], 'invalid')


if __name__ == '__main__':
    unittest.main()
