#!/usr/bin/env python3
"""Offline regression checks for the dashboard's handling of trade scenarios."""
import datetime
import os
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import workers
import server
import binance_market as binance


class SymbolsAndSizing(unittest.TestCase):
    def test_explicit_type_and_input_validation(self):
        self.assertEqual(workers.normalize_symbol('btc', 'crypto'), 'BTC-USDT')
        self.assertEqual(workers.normalize_symbol('BTCUSD', 'crypto'), 'BTC-USDT')
        self.assertEqual(workers.normalize_symbol('UNI', 'crypto'), 'UNI-USDT')
        self.assertEqual(workers.normalize_symbol('brk.b', 'stock'), 'BRK-B')
        self.assertEqual(workers.normalize_symbol('SOL', 'stock'), 'SOL')
        with self.assertRaises(binance.BinanceError):
            workers.normalize_symbol('BTC<script>', 'crypto')
        self.assertIsNotNone(server.start_job('BTC-EUR', {}, 'crypto')[1])

    def test_cent_free_sizing_is_conservative_and_labeled(self):
        cfg = {'budget': 5000, 'cash_buffer_pct': 10, 'max_position_pct': 75,
               'max_order_usd': 4000, 'min_order_usd': 5,
               'max_loss_per_trade_usd': 50, 'min_reward_risk': 1}
        plan = {'symbol': 'DOGE-USD', 'entry': 0.05, 'stop': 0.0498, 'target': 0.0504}
        s = workers._fractional_price_estimate(plan, cfg)
        self.assertEqual(s['qty'], 75000)
        self.assertEqual(s['bound_by'], 'position cap')
        self.assertAlmostEqual(s['cost'], 3750)
        self.assertAlmostEqual(s['max_loss'], 15)
        self.assertTrue(s['illustration_only'])
        self.assertIn('not the budget skill', s['method'])

    def test_invalid_short_plan_cannot_produce_negative_target(self):
        with self.assertRaises(ValueError):
            workers.manual_plan('TINY-USD', 'short', 0.001, 0.002, '2026-12-02', '10:00 AM',
                                datetime.datetime(2026, 12, 2, 15, 0))

    def test_subdollar_prices_do_not_round_away_displayed_levels(self):
        self.assertNotEqual(workers.money(0.050179), workers.money(0.050421))
        self.assertEqual(workers.money(0.050179), '$0.050179')

    def test_crypto_does_not_inherit_nyse_half_days(self):
        before = workers.tm.NYSE_EARLY_CLOSE
        try:
            workers.use_24_7()
            self.assertEqual(workers.tm.SESSION_BARS, 288)
            self.assertNotIn('2026-12-24', workers.tm.NYSE_EARLY_CLOSE)
        finally:
            workers.restore_nyse()
        self.assertIs(workers.tm.NYSE_EARLY_CLOSE, before)
        self.assertEqual(workers.tm.SESSION_BARS, 78)

    def test_completed_bars_respect_the_data_sources_own_clock(self):
        now = datetime.datetime(2026, 12, 2, 15, 15)
        start = workers.entry.ts_of(now) - 300
        chart = {'data_time': start + 100, 'bars': [{'t': start, 'o': 1, 'h': 1, 'l': 1, 'c': 1}]}
        self.assertEqual(workers.closed_bars(chart, now), [])
        chart['data_time'] = start + 300
        self.assertEqual(len(workers.closed_bars(chart, now)), 1)

    def test_yahoo_asset_type_mismatch_is_blocked(self):
        run = SimpleNamespace(symbol='BTC-USD', kind='stock', dead=None)
        with patch.object(workers.scanner, 'yahoo_get', return_value='{}'), patch.object(
                workers.scanner, 'parse_chart', return_value={'meta': {'currency': 'USD',
                    'instrumentType': 'CRYPTOCURRENCY', 'exchangeTimezoneName': 'UTC'}}):
            r = workers.w_scanner(run)
        self.assertEqual(r['status'], 'blocked')
        self.assertIn('US-session', run.dead)

    def test_both_levels_hit_in_one_bar_is_conservative(self):
        start = int(datetime.datetime(2026, 12, 2, 15, 0, tzinfo=datetime.timezone.utc).timestamp())
        bars = [{'t': start, 'et': datetime.datetime(2026, 12, 2, 10, 0), 'h': 100, 'l': 100, 'c': 100},
                {'t': start + 300, 'et': datetime.datetime(2026, 12, 2, 10, 5), 'h': 104, 'l': 98, 'c': 101}]
        out = workers.outcome_after(bars, bars[0], 'long', 100, 99, 102)
        self.assertEqual(out['hit'], 'stop')

    def test_hour_uses_utc_at_fall_dst_change(self):
        now = datetime.datetime(2026, 11, 1, 6, 35)  # repeated 1:35am in New York
        start = int(datetime.datetime(2026, 11, 1, 4, 0, tzinfo=datetime.timezone.utc).timestamp())
        ts_end = workers.entry.ts_of(now)
        bars = [{'t': t, 'o': 100, 'h': 101, 'l': 99, 'c': 100, 'v': 1} for t in range(start, ts_end, 300)]
        run = SimpleNamespace(now=now, local=workers.entry.to_eastern(now), symbol='BTC-USD', data={})
        with patch.object(workers, 'chart_5m', return_value={'bars': bars}):
            rows = workers.crypto_level_rows(run, ['BTC-USD'])
        self.assertNotIn('error', rows[0])
        prev = run.data['crypto']['prev']
        self.assertEqual(len(prev), 12)
        self.assertEqual(prev[0]['t'], workers.entry.ts_of(datetime.datetime(2026, 11, 1, 5, 0)))
        self.assertEqual(prev[-1]['t'], workers.entry.ts_of(datetime.datetime(2026, 11, 1, 5, 55)))


def stock_run(clock_open=True, bar='10:10', risk='blocked'):
    plan = {'symbol': 'TSLA', 'entry': 100, 'stop': 98, 'target': 104, 'risk_per_share': 2,
            'stop_label': 'midpoint', 'entry_time': '10:10 AM', 'flat_by': '15:55',
            'date': '2026-12-02', 'setup': 'orb'}
    reports = {'entry': {'headline': 'Triggered'}, 'scanner': {'headline': 'No daily setup'},
               'risk': {'headline': 'Blocked by max loss' if risk == 'blocked' else 'PASS', 'status': risk}}
    return SimpleNamespace(symbol='TSLA', kind='stock', data={'entry': {'status': 'triggered', 'phase': 'open',
                'last': {'bar_start': bar, 'close': 101}}, 'plan': plan, 'plan_mode': 'triggered',
                'risk': {'pass': 0 if risk == 'blocked' else 1}}, clock={'open': clock_open}, reports=reports,
                settings={'sec_user_agent': ''}, dead=None, local=datetime.datetime(2026, 12, 2, 10, 15))


class Decisions(unittest.TestCase):
    def test_blocked_risk_overrides_long_signal(self):
        r = workers.final_stock(stock_run(), {})
        self.assertEqual(r['action'], 'NOT CLEARED')
        self.assertIn('risk', r['title'])
        self.assertTrue(r['levels'])

    def test_stale_stock_cannot_be_presented_as_live_signal(self):
        r = workers.final_stock(stock_run(bar='09:35', risk='done'), {})
        self.assertEqual(r['action'], 'DATA STALE')
        self.assertEqual(r['levels'], [])
        self.assertIsNone(r['size'])

    def test_already_exited_stock_is_not_sized_again(self):
        run = stock_run(risk='done')
        run.data['plan_outcome'] = {'hit': 'stop', 'time': '10:15'}
        report = workers.w_budget(run)
        self.assertEqual(report['status'], 'skipped')
        result = workers.final_stock(run, {})
        self.assertEqual(result['action'], 'WAIT')
        self.assertIsNone(result['size'])
        self.assertIsNone(result['odds'])

    def test_open_market_with_failed_entry_is_not_called_closed(self):
        run = stock_run()
        run.data.pop('entry')
        run.data.pop('plan')
        run.reports['entry'] = {'status': 'error', 'headline': 'Yahoo bars unavailable'}
        r = workers.final_stock(run, {})
        self.assertEqual(r['action'], 'NO DATA')
        self.assertIn('unavailable', r['summary'])

    def test_unknown_clock_is_not_reported_as_market_closed(self):
        r = workers.final_stock(stock_run(clock_open=None), {})
        self.assertEqual(r['action'], 'NO DATA')
        self.assertEqual(r['title'], 'Market clock unavailable')

    def test_short_scenario_never_inherits_long_sizing(self):
        now = datetime.datetime(2026, 12, 2, 15, 15)
        local = workers.entry.to_eastern(now)
        last = {'t': workers.entry.ts_of(now) - 300, 'et': local - datetime.timedelta(minutes=5),
                'o': 99, 'h': 100, 'l': 98, 'c': 99}
        def plan(side, avg):
            short = side == 'short'
            return {'key': side + '_level', 'side': side, 'state': 'conditional', 'label': side + ' level',
                    'plan': {'symbol': 'TEST-USD'}, 'entry': 98 if short else 100,
                    'stop': 100 if short else 98, 'target': 94 if short else 104, 'risk_pct': 2,
                    'tm': [{'avg_R': avg, 'verdict': 'Leans toward the target', 'p_target': .4,
                            'p_stop': .6, 'p_neither': 0, 'median': 99, 'p5': 90, 'p95': 110,
                            'until': '3:55 PM', 'pool': '20 sessions', 'replays': 10000, 'seed': 19,
                            'entry_time': '10:15 AM', 'horizon': 'to 23:55 ET'}]}
        data = {'crypto': {'last': last, 'hour_start': local.replace(minute=0), 'atr': 1},
                'mtf': {'status': 'complete', 'bias': 'SHORT', 'bullish': 0, 'bearish': 3, 'neutral': 1, 'frames': []},
                'plans': [plan('long', -0.1), plan('short', 0.2)],
                'sizing': {'qty': 100, 'cost': 10000, 'max_loss': 200, 'bound_by': 'cash'},
                'size_plan_key': 'long_level'}
        run = SimpleNamespace(symbol='TEST-USD', kind='crypto', data=data, now=now, local=local,
                              reports={'entry': {'headline': 'waiting'}}, settings={}, dead=None)
        r = workers.final_crypto(run, {})
        self.assertEqual(r['action'], 'WAIT')
        self.assertIn('short', r['title'].lower())
        self.assertIsNone(r['size'])
        self.assertTrue(any('different long plan' in x for x in r['watch']))

    def test_replay_horizon_is_the_plan_flat_by_not_exchange_close(self):
        run = stock_run(risk='done')
        now = datetime.datetime(2026, 12, 2, 15, 15)
        run.now = now
        run.data['plan']['interval'] = '5m'
        captured = []
        def fake_replay(*a, **kw):
            captured.append(a[8])
            return {'until24': workers.clock24_min(a[8]), 'until': workers.clock12_min(a[8]),
                    'p_target': .3, 'p_stop': .6, 'p_neither': .1, 'avg_R': 0.0,
                    'median': 100, 'p5': 90, 'p95': 110, 'verdict': 'test', 'notes': [], 'warnings': [],
                    'pool': '20 sessions', 'last_bar': '2026-12-02 10:10 ET', 'scale': 1}
        with patch.object(workers.tm, 'fetch_chart', return_value='{}'), patch.object(workers, 'tm_safe', side_effect=fake_replay):
            rep = workers.w_timemachine(run)
        self.assertEqual(rep['status'], 'done')
        self.assertEqual(max(captured), 15 * 60 + 55)


class CongressionalReport(unittest.TestCase):
    def setUp(self):
        self.run = SimpleNamespace(symbol='AAPL', kind='stock', dead=None,
                                   local=datetime.datetime(2026, 12, 3, 12, 0))
        self.filings = [
            {'doc_id': '12345', 'type': 'P', 'filed': '2026-12-02', 'name': 'Member One'},
            {'doc_id': '12344', 'type': 'P', 'filed': '2026-12-01', 'name': 'Member Two'},
        ]

    def test_missing_pdf_reader_blocks_without_downloading_uncached_documents(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(workers, 'CACHE', temp), \
             patch.object(workers, '_ptr_index', return_value=self.filings), \
             patch.object(workers.shutil, 'which', return_value=None), \
             patch.object(workers, '_ptr_doc') as fetch:
            rep = workers.w_pelosi(self.run)
        fetch.assert_not_called()
        self.assertEqual(rep['status'], 'blocked')
        self.assertIn('pdftotext', rep['headline'])
        self.assertEqual(rep['facts'][0]['value'], '0 of 2 sampled PTRs')

    def test_partial_cache_is_marked_partial_not_complete(self):
        with tempfile.TemporaryDirectory() as temp:
            os.makedirs(os.path.join(temp, 'ptr'))
            with open(os.path.join(temp, 'ptr', '2026-12345.json'), 'w', encoding='utf-8') as fh:
                fh.write('{"rows": []}')
            with patch.object(workers, 'CACHE', temp), \
                 patch.object(workers, '_ptr_index', return_value=self.filings), \
                 patch.object(workers.shutil, 'which', return_value=None), \
                 patch.object(workers, '_ptr_doc', return_value={'rows': []}) as fetch:
                rep = workers.w_pelosi(self.run)
        self.assertEqual(fetch.call_count, 1)
        self.assertEqual(rep['status'], 'blocked')
        self.assertIn('PARTIAL', rep['headline'])
        self.assertEqual(rep['facts'][0]['value'], '1 of 2 sampled PTRs')
        self.assertTrue(any('1 filing(s) could not be read' in n for n in rep['notes']))

    def test_pdf_fetch_deadline_returns_a_blocked_report(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(workers, 'CACHE', temp), \
             patch.object(workers, '_ptr_index', return_value=self.filings), \
             patch.object(workers.shutil, 'which', return_value='/usr/bin/pdftotext'), \
             patch.object(workers.time, 'monotonic', side_effect=[0, 36, 36]), \
             patch.object(workers, '_ptr_doc') as fetch:
            rep = workers.w_pelosi(self.run)
        fetch.assert_not_called()
        self.assertEqual(rep['status'], 'blocked')
        self.assertIn('time limit', rep['headline'])

    def test_malformed_cached_document_is_not_counted_as_readable(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(workers, 'CACHE', temp), \
             patch.object(workers, '_ptr_index', return_value=self.filings[:1]), \
             patch.object(workers.shutil, 'which', return_value='/usr/bin/pdftotext'), \
             patch.object(workers, '_ptr_doc', return_value={'rows': None}):
            rep = workers.w_pelosi(self.run)
        self.assertEqual(rep['status'], 'blocked')
        self.assertIn('no parsed transaction rows', rep['headline'])
        self.assertEqual(rep['facts'][0]['value'], '0 of 1 sampled PTRs')


if __name__ == '__main__':
    unittest.main()
