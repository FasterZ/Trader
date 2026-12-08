#!/usr/bin/env python3
"""Local HTTP protocol and same-origin safeguards (no outside calls)."""
import http.client
import os
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import server


class HTTPBoundary(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.httpd = server.Server(('127.0.0.1', 0), server.Handler)
        cls.port = cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        cls.thread.join(timeout=2)

    def call(self, method, path, headers=None, body=None):
        con = http.client.HTTPConnection('127.0.0.1', self.port, timeout=4)
        try:
            con.request(method, path, body=body, headers=headers or {})
            res = con.getresponse()
            return res.status, res.read(), res.getheaders()
        finally:
            con.close()

    def test_post_foreign_origin_is_rejected(self):
        status, _, _ = self.call('POST', '/api/run',
                                 {'Origin': 'https://untrusted.example', 'Content-Type': 'application/json'},
                                 '{"symbol":"BTC-USDT", "kind":"crypto"}')
        self.assertEqual(status, 403)

    def test_stream_foreign_origin_is_rejected(self):
        status, _, _ = self.call('GET', '/api/stream?symbol=BTC-USDT', {'Origin': 'https://untrusted.example'})
        self.assertEqual(status, 403)

    def test_stream_head_does_not_open_a_permanent_connection(self):
        status, _, _ = self.call('HEAD', '/api/stream?symbol=BTC-USDT')
        self.assertEqual(status, 405)

    def test_stream_capacity_is_bounded(self):
        with patch.object(server, 'STREAM_SLOTS', threading.BoundedSemaphore(0)):
            status, _, _ = self.call('GET', '/api/stream?symbol=BTC-USDT')
        self.assertEqual(status, 503)

    def test_precise_server_clock_is_fresh_even_while_market_clock_is_cached(self):
        with patch.object(server, '_clock_cache', [0.0, None]), patch.object(server, '_skill', return_value={}) as clock:
            a = server.clock_payload()
            time.sleep(.01)
            b = server.clock_payload()
        self.assertGreater(b['server_time_ms'], a['server_time_ms'])
        self.assertEqual(a['utc'], b['utc'])
        self.assertEqual(clock.call_count, 1)

    def test_csp_allows_only_the_official_direct_websocket_host(self):
        status, _, headers = self.call('GET', '/')
        csp = dict(headers)['Content-Security-Policy']
        self.assertEqual(status, 200)
        self.assertIn("connect-src 'self' wss://data-stream.binance.vision", csp)
        self.assertNotIn('wss://*', csp)

    def test_only_a_valid_tab_token_can_supersede_its_unfinished_job(self):
        with patch.object(server, 'JOBS', {}), patch.object(server, 'MAX_ACTIVE', 1), \
             patch.object(server.threading, 'Thread'):
            first, error = server.start_job('BTC-USDT', {}, 'crypto')
            self.assertIsNone(error)
            attempt, error = server.start_job('ETH-USDT', {}, 'crypto', {'id': first['id'], 'token': 'wrong'})
            self.assertIsNone(attempt)
            self.assertIsNotNone(error)
            self.assertFalse(first['cancel_event'].is_set())
            bad, error = server.start_job('BTC-EUR', {}, 'crypto', {'id': first['id'], 'token': first['cancel_token']})
            self.assertIsNone(bad)
            self.assertIsNotNone(error)
            self.assertFalse(first['cancel_event'].is_set())  # invalid new pair cannot kill the old run
            new, error = server.start_job('ETH-USDT', {}, 'crypto', {'id': first['id'], 'token': first['cancel_token']})
            self.assertIsNone(error)
            self.assertEqual(new['symbol'], 'ETH-USDT')
            self.assertEqual(first['status'], 'cancelled')
            self.assertTrue(first['cancel_event'].is_set())
            self.assertNotIn('cancel_token', server._job_view(new, 0))
            self.assertNotIn('cancel_event', server._job_view(new, 0))

    def test_superseded_running_job_is_not_saved_as_a_complete_run(self):
        entered = threading.Event()
        def pipeline(symbol, settings, emit, run_id, kind, cancel_event):
            if symbol == 'BTC-USDT':
                entered.set()
                if cancel_event.wait(3): raise server.workers.RunCancelled()
                raise AssertionError('job was not cancelled')
            emit({'t': 'result', 'result': {'action': 'WAIT'}})
        with tempfile.TemporaryDirectory() as tmp, patch.object(server, 'JOBS', {}), \
             patch.object(server, 'MAX_ACTIVE', 1), patch.object(server, 'RUNS', tmp), \
             patch.object(server, 'WORK', tmp), patch.object(server, '_housekeep'), \
             patch.object(server.workers, 'run_pipeline', side_effect=pipeline):
            old, error = server.start_job('BTC-USDT', {}, 'crypto')
            self.assertIsNone(error); self.assertTrue(entered.wait(3))
            new, error = server.start_job('ETH-USDT', {}, 'crypto', {'id': old['id'], 'token': old['cancel_token']})
            self.assertIsNone(error)
            until = time.monotonic() + 4
            while new['status'] not in ('done', 'error') and time.monotonic() < until: time.sleep(.01)
            self.assertEqual(old['status'], 'cancelled')
            self.assertEqual(new['status'], 'done')
            self.assertFalse(os.path.exists(os.path.join(tmp, old['id'] + '.json')))
            self.assertTrue(os.path.exists(os.path.join(tmp, new['id'] + '.json')))

    def test_crypto_quote_dispatch_never_uses_stock_tool(self):
        fake = {'symbol': 'BTC-USDT', 'currency': 'USDT', 'price': 100, 'time': '2026-01-01T00:00:00Z'}
        with patch.object(server.binance, 'validate_pair'), patch.object(server.binance, 'quote', return_value=fake), \
                patch.object(server, '_skill', side_effect=AssertionError('stock quote used')):
            with server._quote_lock:
                server._quote_cache.clear()
            q, error = server.quote_payload('BTC-USD', 'crypto')
        self.assertIsNone(error)
        self.assertEqual(q['symbol'], 'BTC-USDT')
        self.assertEqual(q['currency'], 'USDT')


if __name__ == '__main__':
    unittest.main()
