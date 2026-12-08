#!/usr/bin/env python3
"""Optional Playwright test: lose the browser relay once, then recover.

Run while server.py is running. The forced error is expected; the next
connection must show actual Binance aggregate-trade events again.
"""
import datetime
import os
from playwright.sync_api import sync_playwright

BASE = os.environ.get('BASE', 'http://127.0.0.1:8000')


def main():
    attempts = []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(timezone_id='Asia/Dhaka')
        # Force the direct browser path down so this tests the server relay,
        # rather than passing immediately on a separate live connection.
        page.route_web_socket('wss://data-stream.binance.vision/**', lambda ws: ws.close(code=1001, reason='test outage'))
        page.route('**/api/run', lambda route: route.fulfill(json={'id': 'ui-reconnect-test',
                                                                   'symbol': 'BTC-USDT', 'kind': 'crypto'}))
        page.route('**/api/job/*', lambda route: route.fulfill(json={'id': 'ui-reconnect-test', 'symbol': 'BTC-USDT',
                                                                     'kind': 'crypto', 'status': 'done',
                                                                     'events': [], 'next': 0}))
        def snapshot(route):
            route.fulfill(json={'symbol': 'BTC-USDT', 'currency': 'USDT', 'price': 100,
                                'time': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                                'source': 'test REST snapshot', 'streaming': False})
        page.route('**/api/quote?*', snapshot)
        def flaky_stream(route):
            attempts.append(1)
            if len(attempts) == 1:
                route.abort('failed')
            else:
                route.continue_()
        page.route('**/api/stream?*', flaky_stream)
        page.goto(BASE, wait_until='domcontentloaded')
        page.wait_for_function("() => state.streamStatus === 'reconnecting' && !!state.quote && !state.quote.streaming", timeout=20000)
        assert 'RECONNECTING' in page.inner_text('#quote .feed')
        assert 'REST snapshot' in page.inner_text('#quote')
        page.wait_for_selector('#quote .feed.live', timeout=30000)
        assert len(attempts) >= 2
        assert page.evaluate('state.quote.streaming && state.quote.currency === "USDT" && state.quote.route === "server relay"')
        print('browser relay:', len(attempts), 'attempts; fallback snapshot shown, live Binance trades recovered')
        browser.close()


if __name__ == '__main__':
    main()
