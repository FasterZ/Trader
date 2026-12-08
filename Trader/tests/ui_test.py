#!/usr/bin/env python3
"""Drive the page in a headless browser and save screenshots.

  python3 server.py &            # in one terminal
  python3 tests/ui_test.py       # in another (needs: pip install playwright && playwright install chromium)
"""
import os
import sys
import time

from playwright.sync_api import sync_playwright

BASE = os.environ.get("BASE", "http://127.0.0.1:8000")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "shots")
os.makedirs(OUT, exist_ok=True)
problems = []


def wait_done(page, timeout=180):
    page.wait_for_function("() => !state.running && !state.submitting", timeout=timeout * 1000)


def main():
    with sync_playwright() as p:
        b = p.chromium.launch()
        page = b.new_page(viewport={"width": 1400, "height": 950}, timezone_id="Asia/Dhaka")
        page.on("console", lambda m: problems.append("console %s: %s" % (m.type, m.text)) if m.type in ("error", "warning") else None)
        page.on("pageerror", lambda e: problems.append("pageerror: %s" % e))
        page.goto(BASE, wait_until="domcontentloaded")
        page.wait_for_selector("#result:not([hidden])", timeout=60000)
        wait_done(page)
        page.wait_for_timeout(300)
        assert page.is_checked('#auto'), 'analysis auto-refresh should be on'
        assert page.locator('#grid .card').count() == 11, 'all eleven reports must appear'
        assert 'strategy decision' in page.inner_text('#result .decision-kicker').lower()
        assert page.evaluate('!!state.result.multi_timeframe'), 'live Binance run must include multi-timeframe results'
        assert page.locator('#result .tf-card').count() == 4
        assert page.locator('#result .tf-card').evaluate_all('(els) => els.map(e => e.dataset.timeframe)') == ['1h', '2h', '4h', '1d']
        assert 'does not test this filter' in page.inner_text('#result .mtf')
        assert '1D · DAILY' in page.locator('#result .tf-card').nth(3).inner_text()
        if page.evaluate('!!state.result.direction'):
            assert page.locator('#result .direction-card').count() == 2
            assert page.locator('#result .direction-card .side').all_inner_texts() == ['LONG', 'SHORT']
        assert page.locator('.card[data-id="risk"] .st').inner_text().lower() in ('limited', 'blocked', 'skipped')
        assert page.locator('.card[data-id="analyst"] .st').inner_text().lower() in ('limited', 'blocked', 'skipped')
        assert page.locator('.card[data-id="pelosi"] .st').inner_text().lower() in ('limited', 'blocked', 'error', 'skipped')
        assert 'Binance Spot live trades' in page.inner_text('.data-note')
        page.wait_for_selector('#quote .feed.live', timeout=30000)
        first_id = page.evaluate('state.quote && state.quote.aggregate_trade_id')
        page.wait_for_function('(id) => state.quote && state.quote.streaming && state.quote.aggregate_trade_id > id', arg=first_id, timeout=30000)
        assert 'USDT' in page.inner_text('#quote .px')
        assert 'estimated exchange-to-browser delivery' in page.inner_text('#quote')
        assert 'rolling 24h stats snapshot' in page.inner_text('#quote')
        page.screenshot(path=os.path.join(OUT, "1-home.png"), full_page=True)
        print("home:", page.inner_text("#result .badge"), "|", page.inner_text("#result h2"), "| job", page.evaluate("state.job"))

        # A same-pair rerun leaves the live trade stream open; a subsequent
        # symbol change is allowed while that unfinished replay is running.
        epoch = page.evaluate('state.quoteEpoch')
        page.evaluate("() => startRun('BTC-USDT')")
        page.wait_for_function('() => state.running && !state.submitting')
        assert page.evaluate('state.quoteEpoch') == epoch
        superseded = page.evaluate('state.job')
        page.click('#seg button[data-kind="stock"]')
        page.fill("#sym", "TSLA")
        page.press("#sym", "Enter")
        page.wait_for_timeout(600)
        page.wait_for_selector("#grid .card", timeout=15000)
        page.screenshot(path=os.path.join(OUT, "2-running.png"), full_page=False)
        wait_done(page)
        page.wait_for_timeout(300)
        assert page.locator('#grid .card').count() == 11
        assert page.locator('#sugg').is_hidden(), 'stale suggestions must close after starting a run'
        page.click('#expand-all')
        assert page.locator('#grid .card .body').count() == 11
        page.click('#collapse-all')
        assert page.locator('#grid .card .body').count() == 0
        page.screenshot(path=os.path.join(OUT, "3-stock.png"), full_page=True)
        print("stock:", page.inner_text("#result .badge"), "|", page.inner_text("#result h2"), "| job", page.evaluate("state.job"))
        old_status = page.evaluate('(id) => fetch("/api/job/"+id+"?since=0").then(r=>r.json()).then(j=>j.status)', superseded)
        assert old_status == 'cancelled', old_status

        page.click('#seg button[data-kind="crypto"]')
        page.click('.chip[data-s="BTC-USDT"]')
        page.wait_for_timeout(600)
        wait_done(page)
        page.wait_for_timeout(700)
        page.click('.card[data-id="scanner"] .more')
        page.click('.card[data-id="timemachine"] .more')
        page.wait_for_timeout(300)
        page.screenshot(path=os.path.join(OUT, "4-crypto.png"), full_page=True)
        print("crypto:", page.inner_text("#result .badge"), "|", page.inner_text("#result h2"), "| job", page.evaluate("state.job"))

        # Both the interim SSE-style event and persisted final must carry the
        # same completed HTF snapshot, not just a front-end label.
        job = page.evaluate("async () => (await fetch('/api/job/' + state.job + '?since=0')).json()")
        result_events = [ev['result'] for ev in job['events'] if ev.get('t') == 'result']
        assert len(result_events) == 3 and result_events[0].get('preliminary') is True
        assert 'timemachine' in result_events[0]['reports_pending'] and 'risk' in result_events[0]['reports_pending']
        assert result_events[1].get('reports_pending') == ['analyst', 'pelosi']
        assert 'preliminary' not in result_events[-1]
        assert all(e['multi_timeframe'] == result_events[-1]['multi_timeframe'] for e in result_events)
        m = result_events[-1]['multi_timeframe']
        assert m['status'] == 'complete' and m['available'] == 4
        assert all(len(f['candles']) == 24 for f in m['frames'])
        # Native 1h high/low must agree with the twelve 5m entry bars.
        direction = result_events[-1].get('direction')
        if direction:
            assert abs(m['frames'][0]['last']['high'] - direction['sides'][0]['level_price']) < 1e-6
            assert abs(m['frames'][0]['last']['low'] - direction['sides'][1]['level_price']) < 1e-6
        assert m['frames'][3]['last']['close'] == page.evaluate("state.reports.scanner.raw.last_settled_close")
        assert any('do not backtest' in line for line in page.evaluate('state.reports.timemachine.lines'))
        saved_id = page.evaluate('state.job')
        page.evaluate('(id) => loadRun(id)', saved_id)
        page.wait_for_function('() => state.saved && !!state.result && state.result.run_id === ' + repr(saved_id))
        assert 'Saved historical snapshot' in page.inner_text('#result')
        assert page.locator('#result .tf-card').count() == 4
        assert page.evaluate('state.result.multi_timeframe.bias') == m['bias']
        page.evaluate('state.saved=false; renderResult(state.result)')

        def wrong_clock(route):
            from datetime import datetime, timedelta, timezone
            old = datetime.now(timezone.utc) - timedelta(days=4)
            route.fulfill(json={'utc': old.strftime('%Y-%m-%d %H:%M UTC'), 'dhaka': 'unknown',
                                'new_york': None, 'open': None})
        page.route('**/api/clock', wrong_clock)
        page.evaluate('clock()')
        assert page.locator('#clock-warning').is_visible()
        assert page.inner_text('#result .badge') == 'CLOCK CHECK'
        assert page.locator('#result .levels').count() == 0
        page.unroute('**/api/clock', wrong_clock)
        page.evaluate('clock()')
        assert page.locator('#clock-warning').is_hidden()
        assert page.inner_text('#result .badge') != 'CLOCK CHECK'

        # A live quote must not make an old analysis appear current.
        page.evaluate('''() => { const old = new Date(Date.now() - 30 * 60 * 1000);
            window.freshResult = state.result;
            const utc = old.toISOString().slice(0,16).replace('T',' ') + ' UTC';
            renderResult({...state.result, kind:'crypto', generated:{utc}, levels:[{label:'Entry',value:'1 USDT'}]}); }''')
        assert page.inner_text('#result .badge') == 'DATA STALE'
        assert page.locator('#result .levels').count() == 0
        page.evaluate('''() => { const old = new Date(Date.now() - 30 * 60 * 1000);
            const utc = old.toISOString().slice(0,16).replace('T',' ') + ' UTC';
            renderResult({...window.freshResult, kind:'crypto', generated:{utc}, levels:[], direction:{sides:[]}}); }''')
        assert page.inner_text('#result .badge') == 'DATA STALE', 'direction-only results must also expire'
        page.evaluate('''() => { const utc = new Date(Date.now()-30*60*1000).toISOString().slice(0,16).replace('T',' ') + ' UTC';
            renderResult({...window.freshResult,kind:'stock',multi_timeframe:null,direction:null,generated:{utc},levels:[{label:'Entry',value:'$1'}]}); }''')
        assert page.inner_text('#result .badge') == 'DATA STALE'
        assert 'crypto candle' not in page.inner_text('#result .summary')
        page.evaluate('renderResult(window.freshResult)')

        # Deterministic examples verify disagreement, OHLC, UTC timestamps,
        # charts, a missing frame and old historical snapshots independently of
        # the market's current live bias.
        page.evaluate('''() => {
          const frames = ['1h','2h','4h','1d'].map((interval, i) => ({interval, status:'done',
            trend:i===3?'BEARISH':'BULLISH', ema20:99, slope:i===3?'falling':'rising', breakout:'NONE',
            last:{open:100,high:102,low:98,close:101,closed_utc:'2026-12-02T12:00:00Z'},
            candles:Array.from({length:24},(_,j)=>({t:j,o:100+j,h:102+j,l:99+j,c:101+j}))}));
          const utc = new Date().toISOString().slice(0,16).replace('T',' ')+' UTC';
          window.tfFixture = {...window.freshResult,kind:'crypto',symbol:'BTC-USDT',action:'WAIT',
            generated:{utc,dhaka:'test'},levels:[],direction:null,
            multi_timeframe:{bias:'LONG',status:'complete',bullish:3,bearish:1,neutral:0,available:4,frames}};
          renderResult(window.tfFixture);
        }''')
        assert page.locator('#result .tf-chart').count() == 4
        assert page.locator('#result .tf-values').count() == 4
        assert '2026-12-02 12:00 UTC' in page.locator('[data-timeframe="1h"]').inner_text()
        assert 'Dhaka' in page.locator('[data-timeframe="1h"]').inner_text()
        assert 'Opposes LONG bias' in page.locator('[data-timeframe="1d"]').inner_text()
        assert 'context only' in page.locator('[data-timeframe="1h"]').inner_text()
        boundary = page.evaluate('''() => {
          const realNow=Date.now, realSet=window.setTimeout, realClear=window.clearTimeout;
          const wasSaved=state.saved, wasKind=state.activeKind, wasResult=state.result, wasTimer=state.autoTimer, wasOffset=state.clockOffsetMs;
          const result={...window.tfFixture,generated:{utc:'2026-12-03 14:59 UTC'}};
          let scheduled=0;
          try {
            state.saved=false; state.activeKind='crypto'; state.result=result; state.clockOffsetMs=0;
            window.setTimeout=(_fn,ms)=>{scheduled=ms;return -1}; window.clearTimeout=()=>{};
            Date.now=()=>Date.parse('2026-12-03T14:59:50Z');
            const fresh=!analysisExpired(result); scheduleAuto(); const beforeDelay=scheduled;
            Date.now=()=>Date.parse('2026-12-03T15:00:01Z');
            const expired=analysisExpired(result); scheduleAuto(); const retryDelay=scheduled;
            const stockExpired=analysisExpired({...result,kind:'stock'});
            state.saved=true; const savedExpired=analysisExpired(result);
            return {fresh,expired,stockExpired,savedExpired,beforeDelay,retryDelay};
          } finally {
            Date.now=realNow; window.setTimeout=realSet; window.clearTimeout=realClear;
            realClear(wasTimer);
            state.saved=wasSaved; state.activeKind=wasKind; state.result=wasResult; state.clockOffsetMs=wasOffset;
            scheduleAuto();
          }
        }''')
        assert boundary['fresh'] and boundary['expired'], boundary
        assert not boundary['stockExpired'] and not boundary['savedExpired'], boundary
        assert boundary['beforeDelay'] == 12000 and boundary['retryDelay'] == 2000, boundary
        page.evaluate('''() => {
          const m = structuredClone(window.tfFixture.multi_timeframe);
          m.bias='UNAVAILABLE'; m.status='incomplete'; m.available=3;
          m.frames[1]={interval:'2h',status:'unavailable',trend:null,reason:'Fixture candle missing'};
          renderResult({...window.tfFixture,action:'NO DATA',multi_timeframe:m});
        }''')
        assert page.inner_text('#result .badge') == 'NO DATA'
        assert 'Fixture candle missing' in page.locator('[data-timeframe="2h"]').inner_text()
        assert page.locator('[data-timeframe="2h"] .tf-chart').count() == 0
        assert page.locator('#result .mtf-bias').inner_text() == 'INCOMPLETE'
        page.evaluate('''() => {
          const old=new Date(Date.now()-30*60*1000).toISOString().slice(0,16).replace('T',' ')+' UTC';
          renderResult({...window.tfFixture,generated:{utc:old},levels:[],direction:null});
        }''')
        assert page.inner_text('#result .badge') == 'DATA STALE', 'timeframe-only results must also expire'
        assert page.locator('#result .tf-card').count() == 0
        page.evaluate('''() => {state.saved=true; renderResult({...window.tfFixture,multi_timeframe:null,action:'LONG SIGNAL',
          direction:{last_close:'100 USDT',last_close_time:'test',sides:[{side:'LONG',status:'SIGNAL',detail:'old',comparison:'above',level:'100 USDT'}]}});}''')
        assert 'Historical only' in page.inner_text('#result')
        assert 'older snapshot does not include' in page.inner_text('#result')
        assert 'HISTORICAL SIGNAL' in page.inner_text('#result')
        assert 'did not use the new higher-timeframe filter' in page.inner_text('#result')
        page.evaluate('state.saved=false; renderResult(window.freshResult)')

        # Direction cards always distinguish a triggered side from a watch.
        page.evaluate('''() => { const utc = new Date().toISOString().slice(0,16).replace('T',' ') + ' UTC';
            renderResult({...window.freshResult, kind:'crypto', symbol:'BTC-USDT', action:'LONG SIGNAL',
                generated:{utc,dhaka:'test'}, levels:[], reports_pending:['analyst','pelosi'], direction:{last_close:'101 USDT',last_close_time:'test',sides:[
                {side:'LONG',status:'SIGNAL',detail:'A completed candle triggered.',comparison:'above',level:'100 USDT'},
                {side:'SHORT',status:'WATCHING',detail:'Not triggered.',comparison:'below',level:'98 USDT'}]}}); }''')
        assert page.inner_text('#result .badge') == 'LONG SIGNAL'
        assert 'hypothetical' in page.inner_text('#result .decision-meaning').lower()
        assert page.locator('#result .direction-card').count() == 2
        assert 'SIGNAL' in page.locator('#result .direction-card').nth(0).inner_text()
        assert 'WATCHING' in page.locator('#result .direction-card').nth(1).inner_text()
        assert 'still processing' in page.inner_text('#result')
        page.evaluate('renderResult(window.freshResult)')

        # Old saved Pelosi snapshots correct the earlier categorical claim.
        corrected = page.evaluate('''() => { const saved=state.saved, kind=state.activeKind, old=state.reports.pelosi;
            state.saved=true; state.activeKind='crypto'; state.reports.pelosi={status:'skipped',
              headline:'Not applicable: members report stocks, not spot crypto.', lines:['A coin ticker never appears.']};
            const html=cardHTML({id:'pelosi',name:'Pelosi',skill:'trader-pelosi',role:''},10);
            state.saved=saved; state.activeKind=kind; state.reports.pelosi=old; return html; }''')
        assert 'Historical version: crypto disclosures were not checked' in corrected
        assert 'not spot crypto' not in corrected

        # Pause the real stream while injecting a deterministic snapshot, so a
        # racing live trade cannot overwrite the stop-warning assertion.
        page.evaluate('stopQuoteStream()')
        def quote_below_stop(route):
            from datetime import datetime, timezone
            route.fulfill(json={'symbol': 'BTC-USDT', 'currency': 'USDT', 'price': 99,
                                'change_pct': -1, 'time': datetime.now(timezone.utc).isoformat(),
                                'source': 'test snapshot', 'streaming': False})
        page.route('**/api/quote?*', quote_below_stop)
        page.evaluate('''async () => { window.previousResult = state.result; state.saved = false;
            state.quote = null; state.streamStatus = 'reconnecting'; state.directStatus = 'reconnecting'; state.relayStatus = 'reconnecting';
            state.result = {symbol: 'BTC-USDT', kind: 'crypto', quote_currency: 'USDT', action: 'LONG SIGNAL',
              generated:{utc:new Date().toISOString().slice(0,16).replace('T',' ')+' UTC'}, levels: [
              {tone: 'stop', price: 100}, {tone: 'target', price: 110}]}; await refreshQuote(); }''')
        assert 'at or beyond the illustrative stop' in page.inner_text('.quote-warning')
        assert 'RECONNECTING' in page.inner_text('#quote .feed')
        page.unroute('**/api/quote?*', quote_below_stop)
        page.evaluate('''() => { state.quote = {symbol:'BTC-USDT', currency:'USDT', price:101,
            streaming:true, time:new Date(Date.now() - 45000).toISOString()};
            state.streamStatus='live'; renderQuote(); }''')
        assert 'NO RECENT TRADE' in page.inner_text('#quote .feed')
        assert page.locator('#quote .feed.live').count() == 0
        page.evaluate('''() => { state.quote.time = new Date(Date.now() + 15000).toISOString(); renderQuote(); }''')
        assert 'TIME UNVERIFIED' in page.inner_text('#quote .feed')
        assert page.locator('#quote .feed.live').count() == 0
        page.evaluate('state.result = window.previousResult; startQuote()')

        page.click("#settings-btn")
        page.wait_for_timeout(300)
        page.screenshot(path=os.path.join(OUT, "5-settings.png"), full_page=False)
        page.click("#set-cancel")

        page.set_viewport_size({"width": 320, "height": 900})
        page.wait_for_timeout(300)
        page.screenshot(path=os.path.join(OUT, "6-mobile.png"), full_page=False)
        assert page.locator('#result .tf-card').count() == 4
        page.locator('#result .mtf').screenshot(path=os.path.join(OUT, "7-mobile-timeframes.png"))
        dimensions = page.evaluate('''() => ({width: document.documentElement.scrollWidth, viewport: innerWidth,
            chipsHeight: document.querySelector('#chips').getBoundingClientRect().height})''')
        assert dimensions['width'] <= dimensions['viewport'], f'mobile overflow: {dimensions}'
        assert dimensions['chipsHeight'] < 70, f'mobile quick picks should not hide the decision: {dimensions}'
        b.close()
    print("problems:", problems or "none")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
