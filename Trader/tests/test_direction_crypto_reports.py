#!/usr/bin/env python3
"""Regression coverage for crypto disclosure, risk and decision clarity."""
import datetime
import os
import sys
import tempfile
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import workers

NOW = datetime.datetime(2026, 12, 2, 15, 15)  # UTC, 10:15 New York


def plan(side, state='conditional', hit=None):
    islong = side == 'long'
    e, stop, target = (100.0, 99.0, 102.0) if islong else (98.0, 99.0, 96.0)
    key = side + ('_trig' if state == 'triggered' else '_level')
    outcome = {'hit': hit, 'time': '10:15', 'last_close': e, 'last_time': '10:15', 'open_r': 0} if state == 'triggered' else None
    return {'key': key, 'side': side, 'state': state, 'label': side.upper(), 'plan': {'symbol': 'BTC-USDT'},
            'entry': e, 'stop': stop, 'target': target, 'risk_pct': 100 / e, 'atr_at_plan': 1,
            'outcome': outcome, 'tm': []}


def crypto_run(now=NOW):
    local = workers.entry.to_eastern(now)
    last = {'t': workers.entry.ts_of(now) - 300, 'c': 99, 'o': 99, 'h': 100, 'l': 98}
    return SimpleNamespace(symbol='BTC-USDT', kind='crypto', dead=None, now=now, pinned=now, local=local,
        settings={'budget': 5000, 'max_loss': 50}, reports={'entry': {'headline': 'Waiting'}},
        data={'crypto': {'last': last, 'hi': 100.0, 'lo': 98.0, 'atr': 1,
                         'hour_start': local.replace(minute=0, second=0)},
              'plans': [plan('long'), plan('short')]})


class CryptoReports(unittest.TestCase):
    def setUp(self):
        self.prior_currency = getattr(workers._FMT, 'currency', 'USD')
        workers._FMT.currency = 'USDT'
        self.run = crypto_run()

    def tearDown(self):
        workers._FMT.currency = self.prior_currency

    def test_crypto_risk_is_labeled_illustration_not_approval(self):
        rep = workers.w_risk(self.run)
        self.assertEqual(rep['status'], 'limited')
        self.assertFalse(rep['raw']['approved'])
        self.assertEqual([s['side'] for s in rep['raw']['scenarios']], ['long', 'short'])
        self.assertEqual(rep['raw']['scenarios'][0]['risk_per_unit'], 1)
        self.assertIn('not a Spot short order', rep['tables'][0]['rows'][1][-1])
        self.assertTrue(any('No real account' in line for line in rep['lines']))
        self.assertIn('no trade is approved', rep['headline'])

    def test_bad_stops_are_blocked_not_presented_as_valid(self):
        p = plan('long'); p['stop'] = 101
        self.run.data['plans'] = [p]
        rep = workers.w_risk(self.run)
        self.assertEqual(rep['status'], 'blocked')
        self.assertFalse(rep['raw']['approved'])
        self.assertFalse(rep['raw']['scenarios'][0]['valid'])

    def test_stale_and_future_candles_block_risk_illustration(self):
        for seconds in (1800, -600):
            self.run.data['crypto']['last']['t'] = workers.entry.ts_of(NOW) - 300 - seconds
            rep = workers.w_risk(self.run)
            self.assertEqual(rep['status'], 'blocked')
            self.assertIn('stale or in the future', rep['headline'])

    def test_data_failure_skips_risk_with_explicit_reason(self):
        self.run.dead = 'Binance could not provide daily candles'
        rep = workers.w_risk(self.run)
        self.assertEqual(rep['status'], 'skipped')
        self.assertIn('Binance', rep['headline'])

    def test_crypto_analyst_is_market_context_not_company_fundamentals(self):
        self.run.data['daily'] = {'last_close': 99, 'last_date': '2026-12-01', 'nums': {'rsi': 48}, 'atr': 2}
        self.run.data['quote'] = {'price': 101, 'time': '2026-12-02T15:15:00Z', 'change_pct': 1.2,
                                  'high': 102, 'low': 97}
        rep = workers.w_analyst(self.run)
        self.assertEqual(rep['status'], 'limited')
        self.assertIn('SEC company earnings', rep['headline'])
        self.assertEqual(rep['raw']['sec_analysis'], 'not applicable')
        self.assertTrue(any('not analyzed' in text for text in rep['lines']))
        self.assertIn('USDT', rep['facts'][0]['value'])

    def test_crypto_analyst_missing_daily_data_is_not_invented(self):
        rep = workers.w_analyst(self.run)
        self.assertEqual(rep['status'], 'blocked')
        self.assertIn('unavailable', rep['headline'])


class CongressionalCryptoCandidates(unittest.TestCase):
    def setUp(self):
        self.run = crypto_run()
        self.filings = [{'doc_id': '12345', 'type': 'P', 'filed': '2026-12-01', 'name': 'Member One',
                         'url': 'https://disclosures-clerk.house.gov/public_disc/ptr-pdfs/2026/12345.pdf'},
                        {'doc_id': '12344', 'type': 'P', 'filed': '2026-11-30', 'name': 'Member Two',
                         'url': 'https://disclosures-clerk.house.gov/public_disc/ptr-pdfs/2026/12344.pdf'}]

    def test_ct_exact_matches_include_symbol_name_and_crypto_prefix_but_not_etfs(self):
        m = workers._crypto_ptr_match
        self.assertTrue(m({'asset_type': 'CT', 'asset': 'BTC'}, 'BTC-USDT'))
        self.assertTrue(m({'asset_type': 'CT', 'asset': 'Bitcoin'}, 'BTC-USDT'))
        self.assertTrue(m({'asset_type': 'CT', 'asset': 'Bitcoin (CRYPTO:BTC)'}, 'BTC-USDT'))
        self.assertTrue(m({'asset_type': 'CT', 'asset': 'Ether'}, 'ETH-USDT'))
        self.assertFalse(m({'asset_type': 'ST', 'asset': 'iShares Bitcoin Trust ETF', 'ticker': 'BTC'}, 'BTC-USDT'))
        self.assertFalse(m({'asset_type': 'CT', 'asset': 'Bitcoin Cash'}, 'BTC-USDT'))
        self.assertFalse(m({'asset_type': 'CT', 'asset': 'Wrapped Bitcoin (CRYPTO:WBTC)'}, 'BTC-USDT'))

    def run_with(self, docs):
        with tempfile.TemporaryDirectory() as temp, patch.object(workers, 'CACHE', temp), \
             patch.object(workers, '_ptr_index', return_value=self.filings), \
             patch.object(workers.shutil, 'which', return_value='/usr/bin/pdftotext'), \
             patch.object(workers, '_ptr_doc', side_effect=lambda f, y: docs[f['doc_id']]):
            return workers.w_pelosi(self.run)

    def test_candidate_report_links_original_and_limits_coverage(self):
        docs = {'12345': {'name': 'Member One', 'rows': [
                    {'asset': 'BTC', 'asset_type': 'CT', 'date': '2026-11-20', 'type_name': 'purchase', 'amount': '$1,001 - $15,000'},
                    {'asset': 'Bitcoin trust', 'asset_type': 'ST', 'ticker': 'BTC'}]},
                '12344': {'rows': []}}
        rep = self.run_with(docs)
        self.assertEqual(rep['status'], 'limited')
        self.assertEqual(len(rep['raw']['candidates']), 1)
        self.assertEqual(rep['raw']['candidates'][0]['asset'], 'BTC')
        self.assertEqual(rep['links'][0]['url'], self.filings[0]['url'])
        self.assertTrue(any('Zero matches does not mean' in note for note in rep['notes']))
        self.assertTrue(any('Senate' in note for note in rep['notes']))
        self.assertIn('verify', rep['headline'])

    def test_zero_matches_is_not_an_assertion_of_no_trades(self):
        rep = self.run_with({'12345': {'rows': []}, '12344': {'rows': []}})
        self.assertEqual(rep['status'], 'limited')
        self.assertIn('No possible', rep['headline'])
        self.assertTrue(any('Zero matches does not mean' in note for note in rep['notes']))

    def test_partial_crypto_search_is_blocked_and_not_claimed_complete(self):
        def read(f, y):
            if f['doc_id'] == '12344':
                raise RuntimeError('could not download PDF')
            return {'rows': []}
        with tempfile.TemporaryDirectory() as temp, patch.object(workers, 'CACHE', temp), \
             patch.object(workers, '_ptr_index', return_value=self.filings), \
             patch.object(workers.shutil, 'which', return_value='/usr/bin/pdftotext'), \
             patch.object(workers, '_ptr_doc', side_effect=read):
            rep = workers.w_pelosi(self.run)
        self.assertEqual(rep['status'], 'blocked')
        self.assertIn('PARTIAL', rep['headline'])
        self.assertEqual(rep['facts'][0]['value'], '1 of 2 sampled PTRs')
        self.assertTrue(any('could not be read' in n for n in rep['notes']))

    def test_missing_pdf_reader_never_claims_crypto_was_searched(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(workers, 'CACHE', temp), \
             patch.object(workers, '_ptr_index', return_value=self.filings), \
             patch.object(workers.shutil, 'which', return_value=None), \
             patch.object(workers, '_ptr_doc') as fetch:
            rep = workers.w_pelosi(self.run)
        fetch.assert_not_called()
        self.assertEqual(rep['status'], 'blocked')
        self.assertIn('pdftotext', rep['headline'])
        self.assertEqual(rep['facts'][0]['value'], '0 of 2 sampled PTRs')

    def test_historical_replay_never_reads_future_filing_dates(self):
        self.run.local = datetime.datetime(2026, 11, 30, 10, 0)
        self.run.pinned = self.run.now
        with tempfile.TemporaryDirectory() as temp, patch.object(workers, 'CACHE', temp), \
             patch.object(workers, '_ptr_index', return_value=self.filings), \
             patch.object(workers.shutil, 'which', return_value='/usr/bin/pdftotext'), \
             patch.object(workers, '_ptr_doc', return_value={'rows': []}) as fetch:
            rep = workers.w_pelosi(self.run)
        self.assertEqual(rep['status'], 'limited')
        self.assertEqual(fetch.call_count, 1)
        self.assertEqual(fetch.call_args[0][0]['doc_id'], '12344')


class DirectionAndTiming(unittest.TestCase):
    def setUp(self):
        self.run = crypto_run()

    def test_both_conditions_visible_while_waiting(self):
        d = workers.crypto_direction(self.run, 'WAIT')
        self.assertEqual([s['side'] for s in d['sides']], ['LONG', 'SHORT'])
        self.assertEqual([s['status'] for s in d['sides']], ['WATCHING', 'WATCHING'])
        self.assertEqual([s['comparison'] for s in d['sides']], ['above', 'below'])
        self.assertEqual([s['level_price'] for s in d['sides']], [100, 98])
        self.assertIsNone(workers.crypto_direction(self.run, 'NO DATA'))
        self.assertIsNone(workers.crypto_direction(self.run, 'DATA STALE'))

    def test_both_triggered_only_latest_selected_is_marked_signal(self):
        d = self.run.data['crypto']
        d['long_trig'] = {'t': workers.entry.ts_of(NOW) - 900}
        d['short_trig'] = {'t': workers.entry.ts_of(NOW) - 300}
        self.run.data['plans'] = [plan('long', 'triggered'), plan('short', 'triggered')]
        out = workers.crypto_direction(self.run, 'SHORT SIGNAL')
        self.assertEqual([s['status'] for s in out['sides']], ['EARLIER TRIGGER', 'SIGNAL'])

    def test_finished_signal_is_not_described_as_active(self):
        self.run.data['crypto']['short_trig'] = {'t': workers.entry.ts_of(NOW) - 300}
        self.run.data['plans'] = [plan('long'), plan('short', 'triggered', hit='stop')]
        out = workers.crypto_direction(self.run, 'WAIT')
        self.assertEqual(out['sides'][1]['status'], 'STOP HIT')
        self.assertNotEqual(out['sides'][1]['status'], 'SIGNAL')

    def test_cutoff_cannot_advertise_old_trigger_as_new_entry(self):
        now = datetime.datetime(2026, 12, 3, 4, 35)  # 23:35 ET
        run = crypto_run(now)
        trig = {'t': workers.entry.ts_of(now) - 1200, 'c': 100}
        run.data['crypto']['long_trig'] = trig
        run.data['plans'] = [plan('long', 'triggered'), plan('short')]
        result = workers.final_crypto(run, {})
        self.assertEqual(result['action'], 'STAND ASIDE')
        self.assertEqual(result['levels'], [])
        self.assertTrue(all(s['status'] == 'STAND ASIDE' for s in result['direction']['sides']))

    def test_cancelled_run_restores_shared_stock_session_and_stops_before_next_step(self):
        cancel = threading.Event()
        calls = []
        def first(run):
            calls.append('first'); cancel.set(); return workers.report('done', 'first')
        def second(run):
            calls.append('second'); return workers.report('done', 'second')
        first.__name__ = 'w_scanner'; second.__name__ = 'w_news'
        currency = getattr(workers._FMT, 'currency', 'USD')
        with tempfile.TemporaryDirectory() as temp, patch.object(workers, 'SITE', temp), patch.object(workers, 'STEPS', [first, second]):
            with self.assertRaises(workers.RunCancelled):
                workers.run_pipeline('BTC-USDT', run_id='cancel-test', kind='crypto', cancel_event=cancel)
        self.assertEqual(calls, ['first'])
        self.assertIs(workers.entry.session, workers._NYSE_SESSION)
        self.assertEqual(workers.tm.SESSION_BARS, 78)
        self.assertEqual(getattr(workers._FMT, 'currency', 'USD'), currency)

    def test_preliminary_crypto_result_is_emitted_before_replay(self):
        events = []
        def make_step(name):
            def fn(run): return workers.report('done', name)
            fn.__name__ = 'w_' + name
            return fn
        steps = [make_step(name) for name in ('scanner','entry','exit','timemachine','alerts','analyst','pelosi')]
        with tempfile.TemporaryDirectory() as temp, patch.object(workers, 'SITE', temp), \
             patch.object(workers, 'STEPS', steps), \
             patch.object(workers, 'final', side_effect=lambda run, preliminary=False: {'action': 'WAIT', 'count': len(run.reports)}):
            workers.run_pipeline('BTC-USDT', emit=events.append, run_id='test-fast', kind='crypto')
        snapshots = [i for i,e in enumerate(events) if e['t']=='result']
        replay = next(i for i,e in enumerate(events) if e['t']=='worker' and e.get('id')=='timemachine' and e.get('status')=='running')
        first = events[snapshots[0]]['result']
        self.assertLess(snapshots[0], replay)
        self.assertTrue(first['preliminary'])
        self.assertIn('timemachine', first['reports_pending'])
        self.assertIn('risk', first['reports_pending'])
        self.assertEqual(first['count'], 3)
        self.assertNotIn('preliminary', events[snapshots[-1]]['result'])

    def test_technical_result_emitted_before_optional_reports(self):
        events = []
        def make_step(name):
            def fn(run): return workers.report('done', name)
            fn.__name__ = 'w_' + name
            return fn
        steps = [make_step(name) for name in ('alerts', 'analyst', 'pelosi')]
        with tempfile.TemporaryDirectory() as temp, patch.object(workers, 'SITE', temp), \
             patch.object(workers, 'STEPS', steps), \
             patch.object(workers, 'final', side_effect=lambda run: {'action': 'WAIT', 'count': len(run.reports)}):
            workers.run_pipeline('BTC-USDT', emit=events.append, run_id='test', kind='crypto')
        results = [e['result'] for e in events if e['t'] == 'result']
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0]['reports_pending'], ['analyst', 'pelosi'])
        self.assertEqual(results[0]['count'], 1)
        self.assertNotIn('reports_pending', results[1])
        self.assertEqual(results[1]['count'], 3)


if __name__ == '__main__':
    unittest.main()
