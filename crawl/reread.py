"""Slow, patient second read of sites the main crawl could not read. One real browser, honest user agent.

Usage: python reread.py <in_csv> <out_jsonl_gz> [--pages 10] [--tabs 6] [--max-minutes 300]
Input CSV: place_id, website, once ('1' = the site refused us before: a single polite try, nothing more).

robots.txt is followed. A refusal or a bot check ends the visit: no second identity, no waiting it out.
The log is public, so it only ever prints counts.
"""
import argparse
import asyncio
import csv
import gzip
import json
import os
import re
import shutil
import signal
import socket
import sys
import time
from collections import defaultdict
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

import httpx

from crawl import (ASSET_EXT, MAX_BYTES, SKIP_PATH, Writer, clean_url, extract, now_iso, page_key,
                   parse_sitemap, same_site, score_url)
from selectolax.lexbor import LexborHTMLParser as HTMLParser
from sitekeys import bare_host, site_key

TOKEN = 'SiteTextReader'
CHALLENGE = re.compile(r'just a moment|attention required|access denied|verify(ing)? (that )?you are (a )?human|are you (a )?(human|robot)|'
                       r'robot challenge|security check|checking your browser|one moment, please|bot verification|403 forbidden|'
                       r'pardon our interruption|request unsuccessful|sucuri website firewall', re.I)
CHALLENGE_URL = re.compile(r'sgcaptcha|/cdn-cgi/challenge|captcha', re.I)
WANT = {
    'about': r'about|our-story|who-we-are|philosophy', 'team': r'team|staff|provider|meet|doctor|dr-|physician|founder|owner|injector|bio',
    'services': r'service|treatment|procedure|what-we-do|injectable|laser|facial', 'pricing': r'pric|menu|cost|special|rates|package|membership',
    'contact': r'contact|find-us|visit|hours', 'location': r'location|directions|office',
}
THIN = 300


class Refused(Exception):
    pass


class Reader:
    def __init__(self, args, out):
        self.a, self.out = args, out
        self.stats = defaultdict(int)
        self.pw = self.browser = None
        self.lock = asyncio.Lock()
        self.tabs = asyncio.Semaphore(args.tabs)
        self.http = httpx.AsyncClient(verify=False, follow_redirects=True, timeout=30,
                                      headers={'User-Agent': f'Mozilla/5.0 (compatible; {TOKEN}/1.0)'})
        self.ua = ''
        self.fatal = False

    async def chrome(self):
        async with self.lock:
            if self.browser and self.browser.is_connected():
                return self.browser
            from playwright.async_api import async_playwright
            if not self.pw:
                self.pw = await async_playwright().start()
            for n in range(4):
                try:
                    self.browser = await self.pw.chromium.launch(headless=True, args=['--disable-dev-shm-usage', '--no-sandbox'])
                    break
                except Exception:
                    # A browser that cannot start will not recover here: leave the rest to a fresh process.
                    self.stats['launch_failed'] += 1
                    if n == 3 or self.fatal:
                        self.fatal = True
                        raise
                    await asyncio.sleep(5)
            self.ua = (f'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) '
                       f'HeadlessChrome/{self.browser.version} Safari/537.36 {TOKEN}/1.0')
            return self.browser

    async def load(self, url, patience):
        """A crashed browser fails every page after it in milliseconds, so swap it out and try the page again."""
        for _ in range(3):
            res = await self.load_once(url, patience)
            if self.fatal:
                raise asyncio.CancelledError
            if res.get('error') != 'TargetClosedError':
                break
            self.stats['browser_restarts'] += 1
            async with self.lock:
                if self.browser and self.browser is res.get('browser'):
                    self.browser = None
                    try:
                        await asyncio.wait_for(res['browser'].close(), 10)
                    except Exception:
                        pass
        res.pop('browser', None)
        return res

    async def load_once(self, url, patience):
        """One page load. Returns a dict with status, final url, html, frame text; or an error name."""
        async with self.tabs:
            ctx = b = None
            try:
                b = await self.chrome()
                ctx = await b.new_context(user_agent=self.ua, ignore_https_errors=True, locale='en-US', accept_downloads=False)
                await ctx.route('**/*', lambda r: r.abort() if r.request.resource_type in ('image', 'media', 'font') else r.continue_())
                page = await ctx.new_page()
                resp = await page.goto(url, wait_until='commit', timeout=patience * 1000)
                status = resp.status if resp else 0
                hdr = resp.headers if resp else {}
                if status in (401, 403, 429) or hdr.get('cf-mitigated') or CHALLENGE_URL.search(page.url):
                    return {'status': status, 'final': page.url, 'refused': True}
                try:
                    await page.wait_for_load_state('domcontentloaded', timeout=patience * 1000)
                    await page.wait_for_load_state('networkidle', timeout=10_000)
                except Exception:
                    pass
                html = (await page.content())[:MAX_BYTES]
                _, text, _, _, _ = extract(html, page.url)
                title = (await page.title()) or ''
                if len(text) < 1500 and (CHALLENGE.search(title + ' ' + text[:600]) or CHALLENGE_URL.search(page.url)):
                    return {'status': status, 'final': page.url, 'refused': True}
                if len(text) < THIN and status < 400:
                    # Content that only paints after a scroll, a late script, or inside a frame.
                    try:
                        for _ in range(4):
                            await page.mouse.wheel(0, 1500)
                            await page.wait_for_timeout(1500)
                        html = (await page.content())[:MAX_BYTES]
                    except Exception:
                        pass
                frames, shown = [], ''
                if len(extract(html, page.url)[1]) < THIN:
                    # Broken markup can hide the text from the parser while the browser still shows it.
                    try:
                        shown = (await asyncio.wait_for(page.inner_text('body'), 5))[:60_000]
                    except Exception:
                        pass
                if len(extract(html, page.url)[1]) < THIN:
                    for f in page.frames[1:12]:
                        if f.url.startswith('http') and not re.search(r'google\.|recaptcha|doubleclick|facebook\.|youtube|vimeo', f.url):
                            try:
                                frames.append((await asyncio.wait_for(f.inner_text('body'), 5))[:30_000])
                            except Exception:
                                pass
                return {'status': status, 'final': page.url, 'html': html, 'frames': frames, 'shown': shown}
            except Exception as e:
                m = re.search(r'net::(ERR_[A-Z_]+)', str(e))
                return {'status': 0, 'final': url, 'error': m.group(1) if m else 'timeout' if 'Timeout' in type(e).__name__ + str(e)[:80] else type(e).__name__, 'why': str(e)[:200], 'browser': b}
            finally:
                if ctx:
                    try:
                        await asyncio.wait_for(ctx.close(), 10)
                    except Exception:
                        pass

    async def robots(self, origin):
        try:
            r = await asyncio.wait_for(self.http.get(origin + '/robots.txt'), 40)
        except Exception:
            return None, [], 1.0
        if r.status_code != 200 or '<html' in r.text[:500].lower():
            return None, [], 1.0
        rp = RobotFileParser()
        try:
            rp.parse(r.text.splitlines())
            delay = float(rp.crawl_delay(TOKEN) or 1)
        except Exception:
            return None, [], 1.0
        return rp, re.findall(r'^\s*sitemap\s*:\s*(\S+)', r.text, re.I | re.M)[:3], min(max(delay, 1.0), 20.0)

    async def sitemap(self, origin, maps, base):
        urls, todo = [], list(dict.fromkeys(maps + [origin + '/sitemap.xml']))[:6]
        for n in range(6):
            if not todo or len(urls) > 300:
                break
            try:
                r = await asyncio.wait_for(self.http.get(todo.pop(0)), 40)
                kids, locs = parse_sitemap(r.content) if r.status_code == 200 else ([], [])
            except Exception:
                continue
            todo += sorted((k for k in kids if not re.search(r'post|blog|product|image|video|tag|categor|author', k, re.I)))[:4]
            urls += [c for c in map(clean_url, locs[:400]) if c and same_site(c, base)]
            await asyncio.sleep(1)
        return urls

    def record(self, url, res, pids, key):
        rec = {'type': 'page', 'place_ids': pids, 'domain': key, 'url': url, 'final_url': res['final'], 'status': res['status'],
               'fetched_at': now_iso(), 'title': '', 'text': '', 'alts': [], 'meta': '', 'signals': {}, 'fetched_with': 'playwright'}
        links = []
        if res.get('error'):
            rec['error'] = res['error']
        if res.get('refused'):
            rec['error'] = 'refused'
        if res.get('html'):
            title, text, links, signals, _ = extract(res['html'], res['final'])
            if len(res['shown']) > len(text):
                text = res['shown']
            if len(text) < THIN and res['frames']:
                text = '\n'.join([text, *res['frames']]).strip()
                rec['from_frames'] = True
            tree = HTMLParser(res['html'])
            alts = [re.sub(r'\s+', ' ', n.attributes.get('alt') or '').strip()[:300] for n in tree.css('img[alt]')]
            tels = [re.sub(r'[^0-9+]', '', n.attributes.get('href') or '')[:16] for n in tree.css('a[href^="tel:"]')]
            meta = [n.attributes.get('content') or '' for n in tree.css('meta[name="description"],meta[property="og:description"],meta[property="og:site_name"]')]
            ld = [n.text()[:4000] for n in tree.css('script[type="application/ld+json"]')][:4]
            rec.update(title=title, text=text, signals=signals, alts=[x for x in dict.fromkeys(alts) if len(x) > 2][:200],
                       meta='\n'.join(dict.fromkeys(meta))[:2000], jsonld=ld, tels=list(dict.fromkeys(tels))[:20])
        self.out.write(rec)
        self.stats['pages'] += 1
        return rec, links

    async def site(self, key, mode, urls, pids, once):
        t0 = time.monotonic()
        s = {'type': 'site', 'pass': 'reread', 'domain': key, 'mode': mode, 'place_ids': pids, 'start_url': urls[0], 'final_url': '',
             'once': once, 'tries': [], 'pages_ok': 0, 'fetched_at': now_iso()}
        try:
            p = urlsplit(urls[0])
            bare = bare_host(p.hostname)
            tail = (p.path + (f'?{p.query}' if p.query else '')) if mode == 'single' else '/'
            hosts = [p.hostname] if mode == 'single' or bare.count('.') > 1 else [p.hostname, bare if p.hostname != bare else 'www.' + bare]
            loop = asyncio.get_running_loop()
            alive = []
            for h in hosts:
                for wait in (0, 5):
                    await asyncio.sleep(wait)
                    try:
                        await loop.run_in_executor(None, socket.getaddrinfo, h, 443)
                        alive.append(h)
                        break
                    except OSError:
                        pass
            if not alive:
                s['site_error'] = 'dns'
                return
            variants = [f'https://{h}{tail}' for h in alive] + [f'http://{h}{tail}' for h in alive]
            if once:
                variants = variants[:1]
            rp, maps, delay = await self.robots(f'https://{alive[0]}')
            if rp and not rp.can_fetch(TOKEN, variants[0]):
                s['site_error'] = 'robots_disallow'
                return
            good = None
            for n, u in enumerate(variants):
                res = await self.load(u, 60)
                s['tries'].append(res.get('error') or ('refused' if res.get('refused') else res['status']))
                if res.get('why'):
                    s['why'] = res['why']
                await asyncio.sleep(delay)
                if res.get('refused'):
                    self.record(u, res, pids, key)
                    s['site_error'] = 'refused'
                    return
                if res['status'] and res['status'] < 400 and res.get('html'):
                    good = (u, res)
                    break
                if res['status'] in (404, 410):
                    break
            if not good and mode == 'site' and not once and s['tries'][-1] in (404, 410):
                # The front page can be missing while the listed page still works.
                for u in [x for x in map(clean_url, urls) if x and urlsplit(x).path.strip('/')][:2]:
                    res = await self.load(u, 60)
                    s['tries'].append(res.get('error') or ('refused' if res.get('refused') else res['status']))
                    if 0 < res['status'] < 400 and res.get('html'):
                        good = (u, res)
                        break
            if not good:
                s['site_error'] = str(s['tries'][-1])
                return
            rec, links = self.record(good[0], good[1], pids, key)
            s['final_url'] = rec['final_url']
            s['pages_ok'] = int(len(rec['text']) > 200)
            if mode == 'single':
                return
            fp = urlsplit(rec['final_url'])
            base = bare_host(fp.hostname or '')
            if base != bare:
                rp, maps, delay = await self.robots(f'{fp.scheme}://{fp.netloc}')
            anchors, cands = defaultdict(str), {}
            for u, t in links:
                cu = clean_url(u)
                if cu and same_site(cu, base):
                    anchors[page_key(cu)] += ' ' + t
                    cands.setdefault(page_key(cu), cu)
            for u in await self.sitemap(f'{fp.scheme}://{fp.netloc}', maps, base):
                cands.setdefault(page_key(u), u)
            for u in (page_key(rec['final_url']), page_key(good[0])):
                cands.pop(u, None)
            pages = [(k, u) for k, u in cands.items() if not ASSET_EXT.search(urlsplit(u).path) and not u.lower().endswith('.pdf')
                     and not SKIP_PATH.search(urlsplit(u).path)]
            pages.sort(key=lambda x: -score_url(x[1], anchors[x[0]]))
            pick = [u for u in map(clean_url, urls) if u and urlsplit(u).path.strip('/')][:2]
            for rx in WANT.values():
                hit = [u for k, u in pages if re.search(rx, urlsplit(u).path + ' ' + anchors[k].replace(' ', '-'), re.I)]
                pick += sorted(hit, key=lambda u: urlsplit(u).path.count('/'))[:1]
            pick = list(dict.fromkeys(pick + [u for _, u in pages]))[:self.a.pages - 1]
            s['pages_found'] = len(pages) + 1
            for u in pick:
                if rp and not rp.can_fetch(TOKEN, u):
                    self.stats['robots_skipped'] += 1
                    continue
                await asyncio.sleep(delay)
                r, _ = self.record(u, await self.load(u, 40), pids, key)
                if r.get('error') == 'refused':
                    s['refused_inside'] = True
                    break
                s['pages_ok'] += int(r['status'] == 200 and len(r['text']) > 200)
        except asyncio.CancelledError:
            s['site_error'] = 'cancelled'
            raise
        except Exception as e:
            s['site_error'] = s.get('site_error') or type(e).__name__
        finally:
            s['elapsed_s'] = round(time.monotonic() - t0, 1)
            if not self.fatal:
                self.out.write(s)
                self.stats['sites'] += 1
                self.stats['read'] += s['pages_ok'] > 0


def load(path):
    g = {}
    for r in csv.DictReader(open(path, newline='', encoding='utf-8')):
        k = site_key(r['website'])
        if not k or k[1] == 'skip':
            continue
        x = g.setdefault(k[0], [k[1], [], [], True])
        if k[2] not in x[1]:
            x[1].append(k[2])
        if r['place_id'] not in x[2]:
            x[2].append(r['place_id'])
        x[3] = x[3] and r.get('once') == '1'
    return [(k, *v) for k, v in g.items()]


async def run(a):
    seen = set()
    if os.path.exists(a.out):
        with gzip.open(a.out, 'rt', errors='ignore') as f:
            seen = {d['domain'] for d in map(json.loads, f) if d['type'] == 'site'}
    sites, out = [x for x in load(a.in_csv) if x[0] not in seen], Writer(a.out)
    rd = Reader(a, out)
    gate = asyncio.Semaphore(a.tabs * 2)
    t0 = time.monotonic()
    asyncio.get_running_loop().set_exception_handler(lambda *_: None)
    print('sites', len(sites), flush=True)

    async def one(s):
        async with gate:
            # One stuck site must not hold a place for the whole run.
            await asyncio.wait_for(rd.site(*s), 1200)

    tasks = [asyncio.create_task(one(s)) for s in sites]

    def stop(*_):
        for t in tasks:
            t.cancel()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop)

    async def watch():
        while True:
            await asyncio.sleep(60)
            out.flush()
            m = (time.monotonic() - t0) / 60
            disk = shutil.disk_usage('/tmp').free // 2**20
            print(f'{m:.0f}m', dict(rd.stats), 'disk MB', disk, 'load', os.getloadavg()[0], flush=True)
            if rd.fatal:
                stop()
                return
            if m > a.max_minutes:
                stop()
                return
    w = asyncio.create_task(watch())
    await asyncio.gather(*tasks, return_exceptions=True)
    w.cancel()
    out.write({'type': 'run', 'sites_total': len(sites), 'finished_at': now_iso(), **rd.stats})
    out.close()
    print('done', dict(rd.stats), flush=True)
    for c in (rd.browser and rd.browser.close(), rd.pw and rd.pw.stop()):
        try:
            if c:
                await asyncio.wait_for(c, 15)
        except Exception:
            pass
    return 3 if rd.fatal else 0


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('in_csv')
    ap.add_argument('out')
    ap.add_argument('--pages', type=int, default=10)
    ap.add_argument('--tabs', type=int, default=6)
    ap.add_argument('--max-minutes', type=float, default=300)
    csv.field_size_limit(sys.maxsize)
    sys.exit(asyncio.run(run(ap.parse_args())))
