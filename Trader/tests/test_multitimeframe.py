#!/usr/bin/env python3
"""Closed-candle, multi-timeframe, as-of and decision-gate regressions."""
import datetime
import os
import sys
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import binance_market as binance
import multi_timeframe as mtf
import workers

NOW = datetime.datetime(2026, 12, 2, 15, 17)
NOW_MS = workers.entry.ts_of(NOW) * 1000


def candle_rows(interval, asof=NOW_MS, count=80, direction='up'):
    step = binance.INTERVAL_MS[interval]
    forming_start = (asof // step) * step
    out = []
    for i in range(count + 1):
        t = forming_start - (count - i) * step
        close = (100 + i) if direction == 'up' else ((200 - i) if direction == 'down' else 100)
        out.append([t, close - .1, close + .4, close - .4, close, 10, t + step - 1])
    return out


def summary(trends):
    return mtf.combine([{'interval': key, 'status': 'done', 'trend': trend}
                        for key, trend in zip(mtf.INTERVALS, trends)], NOW_MS)


def simulated_plan(side, state='conditional', avg=.2, outcome=None):
    islong = side == 'long'
    e, stop, target = (100., 99., 102.) if islong else (98., 99., 96.)
    key = side + ('_trig' if state == 'triggered' else '_level')
    replay = {'avg_R': avg, 'verdict': 'Leans toward the target' if avg > 0 else 'Leans toward the stop',
              'p_target': .4, 'p_stop': .6, 'p_neither': 0, 'median': e, 'p5': e-1, 'p95': e+1,
              'until': '11:55 PM', 'pool': '20 sessions', 'replays': 10000, 'seed': 19,
              'entry_time': '10:15 AM', 'horizon': 'to 23:55 ET'}
    if state == 'triggered' and outcome is None:
        outcome = {'hit': None, 'last_close': e, 'last_time': '10:15', 'open_r': 0}
    return {'key': key, 'side': side, 'state': state, 'label': side.upper(), 'plan': {'symbol': 'BTC-USDT'},
            'entry': e, 'stop': stop, 'target': target, 'risk_pct': 100 / e, 'atr_at_plan': 1,
            'outcome': outcome, 'tm': [replay]}


def decision_run(bias='LONG', trigger=None):
    local = workers.entry.to_eastern(NOW)
    last = {'t': workers.entry.ts_of(NOW) - 420, 'c': 99., 'o': 99., 'h': 100., 'l': 98.}
    trends = {'LONG': ['BULLISH']*3 + ['NEUTRAL'], 'SHORT': ['BEARISH']*3 + ['NEUTRAL'],
              'MIXED': ['BULLISH','BEARISH','BULLISH','BEARISH']}[bias]
    run = SimpleNamespace(symbol='BTC-USDT', kind='crypto', dead=None, now=NOW, pinned=NOW, local=local,
        settings={}, reports={'entry': {'status': 'done', 'headline': '5m checked'}},
        data={'crypto': {'last': last, 'hi': 100., 'lo': 98., 'atr': 1., 'hour_start': local.replace(minute=0)},
              'plans': [simulated_plan('long'), simulated_plan('short')], 'mtf': summary(trends)})
    if trigger:
        run.data['crypto'][trigger + '_trig'] = {'t': last['t'], 'c': 100. if trigger == 'long' else 98.}
        run.data['plans'] = [simulated_plan('long', 'triggered' if trigger == 'long' else 'conditional'),
                             simulated_plan('short', 'triggered' if trigger == 'short' else 'conditional')]
    return run


class CandleValidation(unittest.TestCase):
    def test_exchange_adapter_accepts_requested_native_utc_intervals(self):
        for interval in mtf.INTERVALS:
            row = candle_rows(interval)[-2]
            with patch.object(binance, '_get', return_value=[row]) as get:
                parsed = binance.klines('BTC-USDT', interval, limit=5, end_ms=NOW_MS)
            self.assertEqual(parsed[0][0], row[0])
            self.assertEqual(get.call_args.args[1]['interval'], interval)
            self.assertEqual(get.call_args.args[1]['endTime'], NOW_MS)
            broken = row.copy(); broken[6] += 1
            with patch.object(binance, '_get', return_value=[broken]):
                with self.assertRaises(binance.BinanceError):
                    binance.klines('BTC-USDT', interval)
        with self.assertRaises(binance.BinanceError):
            binance.klines('BTC-USDT', '3h')

    def test_only_closed_bars_vote_on_all_requested_intervals(self):
        for interval in mtf.INTERVALS:
            rows = candle_rows(interval, direction='up')
            result = mtf.evaluate_interval(interval, rows, NOW_MS)
            self.assertEqual(result['status'], 'done', interval)
            self.assertEqual(result['trend'], 'BULLISH')
            self.assertEqual(result['breakout'], 'UP')
            self.assertEqual(result['last']['close'], rows[-2][4])
            changed = [r[:] for r in rows]
            changed[-1][1:5] = [1., 1e8, .1, 1e7]  # forming candle is ignored
            again = mtf.evaluate_interval(interval, changed, NOW_MS)
            self.assertEqual(result['last'], again['last'])
            self.assertEqual(result['ema20'], again['ema20'])
            self.assertEqual(len(result['candles']), 24)
            self.assertEqual(result['candles'][-1]['t'], rows[-2][0])

    def test_ema_seed_and_three_bar_slope_match_expected_values(self):
        # For a strictly linear series, the SMA-seeded EMA20 trails by 9.5.
        ema = mtf._ema_series(list(range(1,31)))
        self.assertEqual(len(ema), 11)
        self.assertAlmostEqual(ema[-1], 20.5)
        self.assertAlmostEqual(ema[-4], 17.5)
        self.assertEqual(mtf._ema_series(list(range(1,20))), [])

    def test_bearish_and_neutral_are_distinct(self):
        down = mtf.evaluate_interval('2h', candle_rows('2h', direction='down'), NOW_MS)
        flat = mtf.evaluate_interval('2h', candle_rows('2h', direction='flat'), NOW_MS)
        self.assertEqual(down['trend'], 'BEARISH')
        self.assertEqual(down['breakout'], 'DOWN')
        self.assertEqual(flat['trend'], 'NEUTRAL')
        self.assertEqual(flat['breakout'], 'NONE')

    def test_missing_or_gappy_latest_data_cannot_vote(self):
        rows = candle_rows('4h')
        self.assertEqual(mtf.evaluate_interval('4h', rows[:-2], NOW_MS)['status'], 'unavailable')
        # Remove a bar inside the required consecutive history.
        self.assertEqual(mtf.evaluate_interval('4h', rows[:-30] + rows[-29:], NOW_MS)['status'], 'unavailable')
        self.assertIn('consecutive', mtf.evaluate_interval('4h', rows[:-30] + rows[-29:], NOW_MS)['reason'])
        # A much older gap is harmless once at least 60 contiguous bars follow it.
        valid_suffix = mtf.evaluate_interval('4h', rows[:5] + rows[6:], NOW_MS)
        self.assertEqual(valid_suffix['status'], 'done')
        self.assertGreaterEqual(valid_suffix['bars_used'], 60)

    def test_future_rows_are_ignored_and_asof_at_boundary_is_safe(self):
        step = binance.INTERVAL_MS['1h']
        exact = (NOW_MS // step) * step
        rows = candle_rows('1h', asof=exact)
        future = rows[-1][:]; future[0] += step; future[6] += step
        res = mtf.evaluate_interval('1h', rows + [future], exact)
        self.assertEqual(res['status'], 'done')
        self.assertEqual(res['candles'][-1]['t'], exact - step)
        self.assertEqual(res['last']['closed_utc'], datetime.datetime.fromtimestamp(exact/1000, datetime.timezone.utc).isoformat().replace('+00:00','Z'))

    def test_missing_history_and_malformed_data_are_unavailable(self):
        rows = candle_rows('1h', count=20)
        res = mtf.evaluate_interval('1h', rows, NOW_MS)
        self.assertEqual(res['status'], 'unavailable')
        self.assertIn('at least 60', res['reason'])
        rows = candle_rows('1h'); rows[-2][2] = 1  # high below the close
        self.assertEqual(mtf.evaluate_interval('1h', rows, NOW_MS)['status'], 'unavailable')
        rows = candle_rows('1h'); rows[-2][0] += 1
        self.assertEqual(mtf.evaluate_interval('1h', rows, NOW_MS)['status'], 'unavailable')

    def test_fetches_actual_timeframes_with_historical_end_and_reuses_daily(self):
        calls = []
        def fetch(pair, interval, limit, end_ms):
            calls.append((pair, interval, limit, end_ms))
            return candle_rows(interval, asof=end_ms)
        daily = candle_rows('1d')
        with patch.object(binance, 'klines', side_effect=fetch):
            result = mtf.analyze_crypto('BTC-USDT', NOW_MS, daily_rows=daily)
        self.assertEqual(set(x[1] for x in calls), {'1h', '2h', '4h'})
        self.assertTrue(all(x[3] == NOW_MS for x in calls))
        self.assertEqual(result['status'], 'complete')
        self.assertEqual(result['bias'], 'LONG')
        self.assertEqual(result['available'], 4)

    def test_scanner_pinned_asof_uses_same_native_bars_and_never_current_quote(self):
        calls = []
        def fetch(pair, interval, limit, end_ms):
            calls.append((pair, interval, limit, end_ms))
            return candle_rows(interval, asof=end_ms)
        bars = [{'t': r[0] // 1000, 'o': r[1], 'h': r[2], 'l': r[3], 'c': r[4], 'v': r[5]}
                for r in candle_rows('5m', count=100)]
        run = SimpleNamespace(symbol='BTC-USDT', kind='crypto', now=NOW, pinned=NOW, data={}, dead=None)
        with patch.object(binance, 'check_exchange_clock'), patch.object(binance, 'validate_pair'), \
                patch.object(binance, 'quote', side_effect=AssertionError('current quote leaked')) as quote, \
                patch.object(binance, 'klines', side_effect=fetch), \
                patch.object(workers, 'chart_5m', return_value={'bars': bars, 'data_time': NOW_MS // 1000}):
            report = workers.w_scanner(run)
        self.assertEqual(report['status'], 'done')
        quote.assert_not_called()
        self.assertEqual(set(x[1] for x in calls), {'1h','2h','4h','1d'})
        self.assertEqual(sum(x[1] == '1d' for x in calls), 1, 'daily rows must be reused')
        self.assertTrue(all(x[3] == NOW_MS for x in calls))
        self.assertEqual(run.data['mtf']['bias'], 'LONG')
        for frame in run.data['mtf']['frames']:
            self.assertLessEqual(datetime.datetime.fromisoformat(frame['last']['closed_utc'].replace('Z','+00:00')).timestamp(), NOW_MS/1000)
        self.assertIsNone(run.data['daily']['live'])

    def test_optional_snapshot_cannot_hold_up_the_closed_candle_check(self):
        bars = [{'t': r[0] // 1000, 'o': r[1], 'h': r[2], 'l': r[3], 'c': r[4], 'v': r[5]}
                for r in candle_rows('5m', count=100)]
        run = SimpleNamespace(symbol='BTC-USDT', kind='crypto', now=NOW, pinned=None, data={}, dead=None)
        release, started, completed = threading.Event(), threading.Event(), threading.Event()
        result = []
        def slow_quote(pair):
            started.set(); release.wait(4)
            raise binance.BinanceError('test slow snapshot')
        def run_scan():
            try: result.append(workers.w_scanner(run))
            finally: completed.set()
        def fetch(pair, interval, limit, end_ms): return candle_rows(interval, asof=end_ms)
        with patch.object(binance, 'check_exchange_clock'), patch.object(binance, 'validate_pair'), \
             patch.object(binance, 'quote', side_effect=slow_quote), patch.object(binance, 'klines', side_effect=fetch), \
             patch.object(workers, 'chart_5m', return_value={'bars': bars, 'data_time': NOW_MS // 1000}):
            t = threading.Thread(target=run_scan); t.start()
            try:
                self.assertTrue(started.wait(2))
                self.assertTrue(completed.wait(2), 'scanner waited for the optional REST quote')
            finally:
                release.set(); t.join(4)
        self.assertEqual(result[0]['status'], 'done')
        self.assertEqual(run.data['mtf']['status'], 'complete')
        self.assertTrue(any('still loading' in n for n in result[0]['notes']))

    def test_slow_higher_timeframe_fails_closed_in_fast_check(self):
        bars = [{'t': r[0] // 1000, 'o': r[1], 'h': r[2], 'l': r[3], 'c': r[4], 'v': r[5]}
                for r in candle_rows('5m', count=100)]
        run = SimpleNamespace(symbol='BTC-USDT', kind='crypto', now=NOW, pinned=NOW, data={}, dead=None)
        release = threading.Event()
        def fetch(pair, interval, limit, end_ms):
            if interval == '2h': release.wait(4)
            return candle_rows(interval, asof=end_ms)
        with patch.object(binance, 'check_exchange_clock'), patch.object(binance, 'validate_pair'), \
             patch.object(binance, 'klines', side_effect=fetch), patch.object(workers, 'FAST_CHECK_SECONDS', .15), \
             patch.object(workers, 'chart_5m', return_value={'bars': bars, 'data_time': NOW_MS // 1000}):
            try:
                started = time.monotonic(); result = workers.w_scanner(run)
                elapsed = time.monotonic() - started
            finally: release.set()
        self.assertLess(elapsed, 2)
        self.assertEqual(result['status'], 'done')
        self.assertEqual(run.data['mtf']['bias'], 'UNAVAILABLE')
        self.assertEqual(run.data['mtf']['frames'][1]['status'], 'unavailable')
        self.assertIn('fast-check', run.data['mtf']['frames'][1]['reason'])

    def test_missing_5m_atr_trigger_or_outcome_path_cannot_emit_a_plan(self):
        now_sec = workers.entry.ts_of(NOW)
        grid = (now_sec // 300) * 300
        bars = [{'t': t, 'o': 100, 'h': 101, 'l': 99, 'c': 100, 'v': 1}
                for t in range(grid - 90 * 300, grid, 300)]
        hs = (now_sec // 3600) * 3600
        for missing in (hs - 4200, hs + 300, grid - 300):
            run = SimpleNamespace(symbol='BTC-USDT', now=NOW, data={})
            filtered = [b for b in bars if b['t'] != missing]
            with patch.object(workers, 'chart_5m', return_value={'bars': filtered, 'data_time': now_sec}):
                rows = workers.crypto_level_rows(run, ['BTC-USDT'])
            self.assertIn('missing or stale 5-minute', rows[0]['error'])
            self.assertNotIn('crypto', run.data)
        # A much older gap is outside the trigger/ATR window and can be ignored.
        run = SimpleNamespace(symbol='BTC-USDT', now=NOW, data={})
        with patch.object(workers, 'chart_5m', return_value={'bars': bars[1:], 'data_time': now_sec}):
            rows = workers.crypto_level_rows(run, ['BTC-USDT'])
        self.assertNotIn('error', rows[0])
        self.assertIn('crypto', run.data)

    def test_one_network_failure_makes_decision_unavailable(self):
        def fetch(pair, interval, limit, end_ms):
            if interval == '2h': raise binance.BinanceError('rate limited')
            return candle_rows(interval, asof=end_ms)
        with patch.object(binance, 'klines', side_effect=fetch):
            result = mtf.analyze_crypto('BTC-USDT', NOW_MS, daily_rows=candle_rows('1d'))
        self.assertEqual(result['status'], 'incomplete')
        self.assertEqual(result['bias'], 'UNAVAILABLE')
        self.assertEqual(result['available'], 3)
        self.assertIn('rate limited', result['frames'][1]['reason'])


class ConfluenceDecisions(unittest.TestCase):
    def test_preliminary_aligned_watch_does_not_invent_replay_or_size(self):
        run = decision_run('LONG')
        for p in run.data['plans']: p['tm'] = []
        run.data['sizing'] = {'qty': 3, 'cost': 300, 'max_loss': 3}
        run.data['size_plan_key'] = 'long_level'
        res = workers.final_crypto(run, {}, preliminary=True)
        self.assertEqual(res['action'], 'WAIT')
        self.assertIn('replay still processing', res['title'])
        self.assertIn('not an entry signal', res['summary'])
        self.assertIsNone(res['odds'])
        self.assertIsNone(res['size'])
        self.assertEqual(res['levels'], [])
        self.assertEqual([d['status'] for d in res['direction']['sides']], ['WATCHING','WATCHING'])
        self.assertEqual(workers.final_crypto(run, {})['action'], 'NO DATA')

    def test_preliminary_signal_still_needs_all_four_and_matching_trigger(self):
        run = decision_run('LONG','long')
        run.data['plans'][0]['tm'] = []
        res = workers.final_crypto(run, {}, preliminary=True)
        self.assertEqual(res['action'], 'LONG SIGNAL')
        self.assertTrue(any('still processing' in w for w in res['watch']))
        self.assertIsNone(res['size'])
        run.data['mtf'] = summary(['BEARISH'] * 4)
        self.assertEqual(workers.final_crypto(run, {}, preliminary=True)['action'], 'WAIT')
        run.data['mtf'] = mtf.combine([], NOW_MS)
        self.assertEqual(workers.final_crypto(run, {}, preliminary=True)['action'], 'NO DATA')
        run.data['mtf'] = summary(['BULLISH'] * 4)
        run.data['crypto']['last']['t'] -= 3600
        self.assertEqual(workers.final_crypto(run, {}, preliminary=True)['action'], 'DATA STALE')

    def test_at_least_three_of_all_four_trends_must_agree(self):
        self.assertEqual(summary(['BULLISH','BULLISH','BULLISH','BEARISH'])['bias'], 'LONG')
        self.assertEqual(summary(['BEARISH','BEARISH','NEUTRAL','BEARISH'])['bias'], 'SHORT')
        self.assertEqual(summary(['BULLISH','BEARISH','BULLISH','BEARISH'])['bias'], 'MIXED')
        frames = [{'interval': x, 'status': 'done', 'trend': 'BULLISH'} for x in mtf.INTERVALS[:3]]
        self.assertEqual(mtf.combine(frames, NOW_MS)['bias'], 'UNAVAILABLE')

    def test_aligned_long_and_short_breakouts_show_only_hypothetical_signals(self):
        for side in ('long', 'short'):
            run = decision_run(side.upper(), side)
            res = workers.final_crypto(run, {})
            self.assertEqual(res['action'], side.upper() + ' SIGNAL')
            self.assertIn('matching higher-timeframe bias', res['summary'])
            self.assertIn('not a risk-approved order', res['summary'])
            self.assertEqual(res['direction']['sides'][0 if side == 'long' else 1]['status'], 'SIGNAL')

    def test_opposite_or_mixed_higher_timeframes_block_trigger(self):
        for bias in ('SHORT','MIXED'):
            run = decision_run(bias, 'long')
            res = workers.final_crypto(run, {})
            self.assertEqual(res['action'], 'WAIT')
            self.assertIn('do not confirm', res['title'])
            self.assertEqual(res['direction']['sides'][0]['status'], 'NOT CONFIRMED')
            self.assertEqual(res['levels'], [])
            self.assertIsNone(res['size'])

    def test_partial_higher_timeframes_cannot_emit_a_signal(self):
        run = decision_run('LONG','long')
        run.data['mtf'] = mtf.combine([{'interval':'1h','status':'done','trend':'BULLISH'}],NOW_MS)
        res = workers.final_crypto(run, {})
        self.assertEqual(res['action'], 'NO DATA')
        self.assertEqual(res['levels'], [])
        self.assertIsNone(res['direction'])
        self.assertIsNone(res['size'])

    def test_mixed_bias_waits_without_selecting_a_side(self):
        res = workers.final_crypto(decision_run('MIXED'), {})
        self.assertEqual(res['action'], 'WAIT')
        self.assertIn('disagree', res['title'])
        self.assertEqual(res['levels'], [])
        self.assertEqual([s['status'] for s in res['direction']['sides']], ['WATCHING','WATCHING'])

    def test_bias_drives_conditional_side_not_most_favorable_opposite_replay(self):
        run = decision_run('SHORT')
        run.data['plans'] = [simulated_plan('long', avg=1.0), simulated_plan('short', avg=.1)]
        res = workers.final_crypto(run, {})
        self.assertEqual(res['action'], 'WAIT')
        self.assertIn('SHORT bias', res['title'])
        self.assertEqual(res['levels'][0]['price'], 98.)
        self.assertIsNone(res['size'])

    def test_unfavorable_aligned_replay_stands_aside_not_flipping_sides(self):
        run = decision_run('SHORT')
        run.data['plans'] = [simulated_plan('long', avg=1.0), simulated_plan('short', avg=-.1)]
        res = workers.final_crypto(run, {})
        self.assertEqual(res['action'], 'STAND ASIDE')
        self.assertIn('short-side', res['title'])
        self.assertEqual(res['levels'], [])

    def test_finished_unconfirmed_5m_only_scenario_is_not_a_full_signal(self):
        for bias in ('SHORT', 'MIXED'):
            for hit in ('stop', 'target'):
                run = decision_run(bias, 'long')
                run.data['plans'][0]['outcome'] = {'hit': hit, 'time': '10:15'}
                res = workers.final_crypto(run, {})
                self.assertEqual(res['action'], 'WAIT')
                self.assertIn('Unconfirmed 5m-only', res['title'])
                self.assertIn('not a full strategy signal', res['summary'])
                self.assertEqual(res['direction']['sides'][0]['status'], '5M ONLY · ' + hit.upper() + ' HIT')
                self.assertIn('not confirmed', res['levels'][0]['label'])
                self.assertIsNone(res['size'])
                self.assertIsNone(res['odds'])
                self.assertEqual(res['odds_alt'], [])

    def test_finished_confirmed_scenario_is_historical_and_not_sized(self):
        run = decision_run('LONG','long')
        run.data['plans'][0]['outcome'] = {'hit': 'stop', 'time': '10:15'}
        res = workers.final_crypto(run, {})
        self.assertEqual(res['action'], 'WAIT')
        self.assertIn('hypothetical long signal', res['title'])
        self.assertIn('historical', res['levels'][0]['label'])
        self.assertEqual(res['direction']['sides'][0]['status'], 'STOP HIT')
        self.assertIsNone(res['size'])
        self.assertIsNone(res['odds'])

    def test_aligned_trigger_warns_if_5m_replay_is_missing_or_unfavorable(self):
        run = decision_run('LONG','long')
        run.data['plans'][0]['tm'] = []
        res = workers.final_crypto(run, {})
        self.assertEqual(res['action'], 'LONG SIGNAL')
        self.assertTrue(any('replay was unavailable' in item for item in res['watch']))
        run.data['plans'][0]['tm'] = simulated_plan('long', avg=-.2)['tm']
        res = workers.final_crypto(run, {})
        self.assertEqual(res['action'], 'LONG SIGNAL')
        self.assertTrue(any('replay is unfavorable' in item for item in res['watch']))

    def test_no_post_trigger_outcome_cannot_emit_signal(self):
        run = decision_run('LONG','long')
        run.data['plans'][0]['outcome'] = None
        res = workers.final_crypto(run, {})
        self.assertEqual(res['action'], 'NO DATA')
        self.assertIn('outcome', res['title'])

    def test_stale_5m_and_failed_entry_override_alignment(self):
        run = decision_run('LONG','long')
        run.data['crypto']['last']['t'] -= 3600
        self.assertEqual(workers.final_crypto(run, {})['action'], 'DATA STALE')
        run = decision_run('LONG','long')
        run.reports['entry']['status'] = 'error'
        self.assertEqual(workers.final_crypto(run, {})['action'], 'NO DATA')


if __name__ == '__main__':
    unittest.main()
