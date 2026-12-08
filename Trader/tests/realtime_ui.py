#!/usr/bin/env python3
"""Optional Playwright regressions for fast quotes and honest fallback labels.

Run with server.py listening locally; requires Playwright + Chromium. The
outages and data values in this test are simulated; no orders are sent.
"""
import datetime
import os
import time

from playwright.sync_api import sync_playwright

BASE = os.environ.get('BASE', 'http://127.0.0.1:8000')


def offline_routes(page, calls):
    page.route('**/api/run', lambda r: r.fulfill(json={'id': 'rt-mock', 'symbol': 'BTC-USDT', 'kind': 'crypto'}))
    page.route('**/api/job/*', lambda r: r.fulfill(json={'id': 'rt-mock', 'status': 'done', 'events': [], 'next': 0}))
    page.route_web_socket('wss://data-stream.binance.vision/**', lambda ws: ws.close(code=1001, reason='test outage'))
    page.route('**/api/stream?*', lambda r: r.abort('failed'))
    def snapshot(route):
        calls.append(time.monotonic())
        price = 100 + len(calls)
        route.fulfill(json={'symbol': 'BTC-USDT', 'currency': 'USDT', 'price': price,
                            'time': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                            'source': 'test REST snapshot', 'streaming': False})
    page.route('**/api/quote?*', snapshot)


def main():
    errors = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        calls = []
        page = browser.new_page(timezone_id='Asia/Dhaka')
        page.on('pageerror', lambda e: errors.append(str(e)))
        offline_routes(page, calls)
        page.goto(BASE, wait_until='domcontentloaded')
        page.wait_for_function("() => state.streamStatus === 'reconnecting' && state.quote && !state.quote.streaming", timeout=20000)
        assert 'RECONNECTING' in page.inner_text('#quote .feed')
        assert 'REST snapshot' in page.inner_text('#quote')
        assert page.locator('#quote .feed.live').count() == 0
        before = len(calls)
        page.wait_for_function('(n) => state.quote && !state.quote.streaming && state.quote.price > 100+n', arg=before, timeout=10000)
        print('both streams unavailable: snapshot refreshed; explicitly reconnecting, never live')
        page.close()

        # Disable periodic timers for deterministic tests of message ordering,
        # source failover, clock skew and invalid-pair races.
        calls = []
        page = browser.new_page(timezone_id='Asia/Dhaka')
        page.on('pageerror', lambda e: errors.append(str(e)))
        page.add_init_script('window.setInterval = () => 0;')
        offline_routes(page, calls)
        page.goto(BASE, wait_until='domcontentloaded')
        page.wait_for_function('() => state.quoteSymbol === "BTC-USDT" && !state.running && !state.submitting')
        page.evaluate('stopQuoteStream()')
        parsed = page.evaluate('''() => {
          state.clockOffsetMs=0; state.clockUncertaintyMs=10; state.clockIssue=null;
          const n=Date.now(), good={e:'aggTrade',s:'BTCUSDT',p:'50000.25',q:'0.01',T:n-20,E:n-15,a:10};
          const parse=(v)=>parseDirectTrade(typeof v==='string'?v:JSON.stringify(v),'BTC-USDT');
          return {ok:parse(good), wrongSymbol:parse({...good,s:'ETHUSDT'}), badPrice:parse({...good,p:'Infinity'}),
            badQuantity:parse({...good,q:'0'}), badId:parse({...good,a:9007199254740992}),
            future:parse({...good,E:n+180000}), badOrder:parse({...good,T:n,E:n-10000}), malformed:parse('{bad')};
        }''')
        assert parsed['ok']['currency'] == 'USDT' and parsed['ok']['aggregate_trade_id'] == 10
        assert all(parsed[k] is None for k in ('wrongSymbol','badPrice','badQuantity','badId','future','badOrder','malformed'))

        coalesced = page.evaluate('''async () => {
          const n=Date.now(); state.quote=null; state.pairInvalid=false; state.activeKind='crypto';
          state.quoteSymbol='BTC-USDT'; state.directStatus='connected'; state.relayStatus='reconnecting';
          state.directLastPush=n;
          const tick=(id,price) => ({symbol:'BTC-USDT',currency:'USDT',price,streaming:true,
            time:new Date(n-30).toISOString(),trade_time_ms:n-30,event_time_ms:n-20,
            aggregate_trade_id:id,browser_received_ms:n});
          queueDirectTrade(tick(12,102),state.quoteEpoch); queueDirectTrade(tick(11,101),state.quoteEpoch);
          await new Promise((r) => setTimeout(r,150));
          return {id:state.quote?.aggregate_trade_id,price:state.quote?.price};
        }''')
        assert coalesced == {'id': 12, 'price': 102}, coalesced

        ordering = page.evaluate('''() => {
          const n=Date.now();
          const tick=(id,price) => ({symbol:'BTC-USDT',currency:'USDT',price,streaming:true,
            time:new Date(n-30).toISOString(),trade_time_ms:n-30,event_time_ms:n-20,
            aggregate_trade_id:id,browser_received_ms:n});
          state.activeKind='crypto'; state.quoteSymbol='BTC-USDT'; state.quote=null; state.pairInvalid=false;
          state.directStatus='connected'; state.relayStatus='connected';
          acceptTrade(tick(10,100),'direct');
          const first=state.quote.price, firstRoute=state.quote.route;
          acceptTrade(tick(9,99),'server relay'); const afterOlder=state.quote.price;
          state.directStatus='reconnecting'; syncStreamStatus();
          const disconnectedLabel=document.querySelector('#quote .feed').textContent;
          const needsFallback=quoteNeedsFallback();
          acceptTrade(tick(10,999),'server relay'); const afterBadDuplicate=state.quote.price;
          acceptTrade(tick(10,100),'server relay');
          return {first,firstRoute,afterOlder,afterBadDuplicate,disconnectedLabel,needsFallback,
            switchedRoute:state.quote.route,switchedPrice:state.quote.price,label:document.querySelector('#quote .feed').textContent};
        }''')
        assert ordering['first'] == 100 and ordering['firstRoute'] == 'direct'
        assert ordering['afterOlder'] == 100 and ordering['afterBadDuplicate'] == 100
        assert ordering['needsFallback'] and ordering['disconnectedLabel'] != 'LIVE · BINANCE SPOT'
        assert ordering['switchedRoute'] == 'server relay' and ordering['switchedPrice'] == 100
        assert ordering['label'] == 'LIVE · BINANCE SPOT'

        labels = page.evaluate('''() => {
          const n=Date.now();
          const tick=(lag,receivedAgo=0) => ({symbol:'BTC-USDT',currency:'USDT',price:100,streaming:true,route:'direct',
            time:new Date(n-lag).toISOString(),trade_time_ms:n-lag,event_time_ms:n-lag,
            aggregate_trade_id:20,browser_received_ms:n-receivedAgo});
          const label=()=>document.querySelector('#quote .feed').textContent;
          state.directStatus='connected'; state.relayStatus='reconnecting'; state.clockIssue=null;
          state.clockOffsetMs=0; state.clockUncertaintyMs=10;
          state.quote=tick(12000); syncStreamStatus(); const delayed=label(), fallbackForDelay=quoteNeedsFallback();
          const latencyText=document.querySelector('#quote').textContent;
          state.quote=tick(12000,12000); syncStreamStatus(); const stale=label();
          state.quote=tick(-15000); syncStreamStatus(); const future=label();
          state.quote=tick(30); state.clockOffsetMs=null; state.clockUncertaintyMs=Infinity; syncStreamStatus(); const noClock=label();
          state.clockOffsetMs=0; state.clockUncertaintyMs=10; state.quote=tick(12000); syncStreamStatus();
          applyQuote({symbol:'BTC-USDT',currency:'USDT',price:101,time:new Date(n).toISOString(),
            trade_time_ms:n,streaming:false,source:'test'}); syncStreamStatus();
          return {delayed,stale,future,noClock,fallbackForDelay,latencyText,rest:label(),restStreaming:state.quote.streaming};
        }''')
        assert 'DELAYED' in labels['delayed'] and labels['fallbackForDelay']
        assert 'estimated exchange-to-browser delivery' in labels['latencyText']
        assert labels['stale'] == 'NO RECENT TRADE'
        assert labels['future'] == 'TIME UNVERIFIED' and labels['noClock'] == 'TIME UNVERIFIED'
        assert labels['rest'] == 'REST SNAPSHOT' and labels['restStreaming'] is False

        invalid_race = page.evaluate('''async () => {
          state.pairInvalid=false; state.quote=null; state.quoteBusyEpoch=null;
          let resolve; const old=window.fetch;
          window.fetch=() => new Promise((r) => {resolve=r});
          const request=refreshQuote();
          state.pairInvalid=true;
          resolve(new Response(JSON.stringify({symbol:'BTC-USDT',currency:'USDT',price:101,
            time:new Date().toISOString(),streaming:false}), {status:200,headers:{'Content-Type':'application/json'}}));
          await request; window.fetch=old;
          const keptEmpty=state.quote===null;
          acceptTrade({symbol:'BTC-USDT',currency:'USDT',price:100,streaming:true,aggregate_trade_id:100,
            event_time_ms:Date.now(),trade_time_ms:Date.now(),time:new Date().toISOString()},'direct');
          return keptEmpty && state.quote===null;
        }''')
        assert invalid_race, 'an invalid pair must not be restored by a late REST or trade response'

        preserved = page.evaluate('''async () => {
          const n=Date.now(); state.pairInvalid=false; state.running=false; state.submitting=false;
          state.activeKind='crypto'; state.kind='crypto'; state.symbol='BTC-USDT'; state.quoteSymbol='BTC-USDT';
          state.clockIssue=null; state.clockOffsetMs=0; state.clockUncertaintyMs=10;
          state.directStatus='connected'; state.relayStatus='reconnecting';
          state.quote={symbol:'BTC-USDT',currency:'USDT',price:100,streaming:true,route:'direct',
            time:new Date(n-50).toISOString(),trade_time_ms:n-50,event_time_ms:n-40,
            aggregate_trade_id:30,browser_received_ms:n};
          const before=state.quoteEpoch; syncStreamStatus(); await startRun('BTC-USDT');
          return {before,after:state.quoteEpoch,quote:state.quote && state.quote.symbol,
            visible:!document.querySelector('#quote').hidden};
        }''')
        assert preserved['before'] == preserved['after'] and preserved['quote'] == 'BTC-USDT' and preserved['visible']

        boundary = page.evaluate('''() => {
          const realNow=Date.now, realStart=window.startRun, wasResult=state.result;
          const wasRunning=state.running, wasSubmitting=state.submitting, wasSaved=state.saved, wasKind=state.activeKind;
          const calls=[];
          try {
            state.clockIssue=null; state.clockOffsetMs=0; state.saved=false; state.running=true; state.submitting=false;
            state.activeKind='crypto'; state.symbol='BTC-USDT'; document.querySelector('#auto').checked=true;
            state.result={symbol:'BTC-USDT',kind:'crypto',generated:{utc:'2026-12-03 14:59 UTC'},
              action:'WAIT',levels:[{value:'test'}]};
            window.startRun=(symbol,carried,kind)=>{calls.push([symbol,kind]); state.submitting=true;};
            Date.now=()=>Date.parse('2026-12-03T15:00:01Z'); checkAnalysisFreshness();
            const before=calls.length, stale=document.querySelector('#result .badge').textContent;
            Date.now=()=>Date.parse('2026-12-03T15:00:02.100Z'); checkAnalysisFreshness();
            return {before,stale,calls};
          } finally {
            Date.now=realNow; window.startRun=realStart; state.result=wasResult;
            state.running=wasRunning; state.submitting=wasSubmitting; state.saved=wasSaved; state.activeKind=wasKind;
          }
        }''')
        assert boundary['stale'] == 'DATA STALE' and boundary['before'] == 0
        assert boundary['calls'] == [['BTC-USDT', 'crypto']]

        page.evaluate('''() => {
          state.pairInvalid=false; state.saved=false; state.clockIssue=null; state.clockOffsetMs=0;
          const utc=new Date().toISOString().slice(0,16).replace('T',' ')+' UTC';
          renderResult({symbol:'BTC-USDT',kind:'crypto',quote_currency:'USDT',action:'LONG SIGNAL',
            title:'Test candle signal',tone:'caution',generated:{utc,dhaka:'test'},levels:[],
            preliminary:true,reports_pending:['timemachine','risk']});
        }''')
        assert page.inner_text('#result .badge') == 'PRELIMINARY · LONG SIGNAL'
        assert 'Time Machine, risk and other reports are still processing' in page.inner_text('#result')
        assert 'no trade has been approved' in page.inner_text('#result')
        print('direct validation, ordering, route takeover, delays, stale/clock and invalid-pair labels: passed')
        assert not errors, errors
        browser.close()


if __name__ == '__main__':
    main()
