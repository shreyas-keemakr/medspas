"""Polite parallel website crawler for medspa sites.

Usage: python crawl.py <in_csv> <out_jsonl_gz> [--pages 15] [--concurrency 200] [--max-minutes 0]

Input CSV: place_id, website. Each site is crawled once and its lines carry every place_id that points at it.
Output: gzip JSONL, written as many small gzip members so a killed run keeps everything flushed so far.
"""

import argparse
import asyncio
import csv
import gzip
import json
import os
import os
import re
import signal
import subprocess
import sys
import time
import warnings
from collections import defaultdict
from datetime import datetime, timezone
from urllib.parse import urljoin, urlsplit, urlunsplit, parse_qsl, urlencode
from urllib.robotparser import RobotFileParser

import httpx
from selectolax.lexbor import LexborHTMLParser as HTMLParser

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from sitekeys import bare_host, site_key  # noqa: E402

warnings.filterwarnings('ignore')

UA = ('Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) '
      'Chrome/131.0.0.0 Safari/537.36')
HEADERS = {
    'User-Agent': UA,
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
    'Accept-Language': 'en-US,en;q=0.9',
}
MAX_BYTES = 3 * 1024 * 1024
TEXT_CAP = 60_000
SITEMAP_URL_CAP = 500
SITEMAP_FILE_CAP = 8
PER_DOMAIN_CONCURRENCY = 2
PER_DOMAIN_INTERVAL = 1.0
# The retry pass for failed sites runs slower and gives the browser a go on timeouts too.
TIMEOUT = float(os.environ.get('CRAWL_TIMEOUT', '15'))
PW_ON_TIMEOUT = os.environ.get('CRAWL_PW_ON_TIMEOUT') == '1'
PW_POOL = 6  # overridden by --pw-pool
PW_IDLE_MS = 10_000
THIN_TEXT = 300

KEYWORDS = {
    'services': 4, 'treatments': 4, 'treatment': 4, 'pricing': 5, 'prices': 5, 'price': 5, 'menu': 5,
    'specials': 3, 'membership': 4, 'memberships': 4, 'financing': 3, 'about': 3, 'team': 4, 'staff': 4,
    'providers': 4, 'our-team': 4, 'meet': 3, 'devices': 4, 'technology': 3, 'laser': 3, 'injectables': 3,
    'botox': 3, 'filler': 3, 'fillers': 3, 'body': 2, 'skin': 2, 'facial': 2, 'facials': 2, 'contact': 2,
    'locations': 2, 'location': 2, 'careers': 1, 'service': 4, 'specialists': 3, 'doctors': 3,
}
SKIP_PATH = re.compile(
    r'(/blog/.|/blogs/.|/news/.|/post/|/posts/|/tag/|/tags/|/category/|/categories/|/author/|/page/\d|/feed|'
    r'/wp-json|/wp-admin|/wp-login|/wp-content/|/cart|/checkout|/login|/signin|/sign-in|/account|/my-account|'
    r'/privacy|/terms|/cookie|/accessibility|/sitemap|/search|/cdn-cgi/|/20\d\d/\d\d|\?replytocom|/comments)',
    re.I)
ASSET_EXT = re.compile(r'\.(jpe?g|png|gif|webp|svg|ico|bmp|tiff?|mp4|mov|avi|webm|mp3|wav|zip|rar|css|js|json|'
                       r'xml|txt|docx?|xlsx?|pptx?|woff2?|ttf|eot)$', re.I)
PDF_KEEP = re.compile(r'(price|pricing|menu|services|treatments|specials)', re.I)

MARKERS = {
    'meta_pixel': 'connect.facebook.net', 'fbevents': 'fbevents.js', 'fbq': "fbq('init'",
    'gtm': 'googletagmanager.com', 'gtag': 'gtag(', 'google_ads': 'googleadservices', 'google_ads_aw': "'aw-",
    'ga4': 'google-analytics.com', 'tiktok_pixel': 'analytics.tiktok.com', 'vagaro': 'vagaro',
    'boulevard': 'joinblvd', 'boulevard_io': 'boulevard.io', 'blvd': 'blvd.co', 'glossgenius': 'glossgenius',
    'square_appointments': 'squareup.com/appointments', 'square': 'square.site', 'mindbody': 'mindbody',
    'zenoti': 'zenoti', 'janeapp': 'janeapp', 'mangomint': 'mangomint', 'moxie': 'joinmoxie',
    'aestheticspro': 'aestheticspro', 'patientnow': 'patientnow', 'nextech': 'nextech', 'podium': 'podium.com',
    'birdeye': 'birdeye', 'weave': 'getweave', 'carecredit': 'carecredit', 'cherry': 'withcherry',
    'patientfi': 'patientfi', 'klarna': 'klarna', 'affirm': 'affirm.com', 'alle': 'alle.com',
    'aspire': 'aspirerewards', 'calendly': 'calendly', 'acuity': 'acuityscheduling', 'wix': 'wixstatic.com',
    'squarespace': 'squarespace', 'wordpress': 'wp-content', 'shopify': 'cdn.shopify.com', 'webflow': 'webflow',
    'godaddy': 'godaddy', 'hubspot': 'hs-scripts.com', 'hotjar': 'hotjar', 'callrail': 'callrail',
    'leadconnector': 'leadconnectorhq', 'gohighlevel': 'msgsndr', 'intercom': 'intercom', 'tawk': 'tawk.to',
    'drift': 'drift.com', 'recaptcha': 'recaptcha',
}
ID_PATTERNS = {
    'aw_ids': re.compile(r'\bAW-\d{6,12}\b'),
    'gtm_ids': re.compile(r'\bGTM-[A-Z0-9]{4,10}\b'),
    'ga4_ids': re.compile(r'\bG-[A-Z0-9]{8,12}\b'),
    'fb_pixel_ids': re.compile(r"fbq\(\s*['\"]init['\"]\s*,\s*['\"](\d{10,20})"),
}
STRIP_TAGS = ['script', 'style', 'noscript', 'template', 'svg', 'iframe', 'nav', 'head', 'canvas', 'object']


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


class Writer:
    """Each flush is a standalone gzip member, so the file stays valid up to the last flush."""

    def __init__(self, path: str):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.f = open(path, 'ab')
        self.buf: list[str] = []
        self.last = time.monotonic()
        self.lines = 0

    def write(self, obj: dict) -> None:
        self.buf.append(json.dumps(obj, ensure_ascii=False, default=str))
        self.lines += 1
        if len(self.buf) >= 50 or time.monotonic() - self.last > 5:
            self.flush()

    def flush(self) -> None:
        if self.buf:
            self.f.write(gzip.compress(('\n'.join(self.buf) + '\n').encode('utf-8', 'replace'), 6))
            self.f.flush()
            os.fsync(self.f.fileno())
            self.buf = []
        self.last = time.monotonic()

    def close(self) -> None:
        self.flush()
        self.f.close()


class DomainGate:
    """At most 2 requests in flight per domain and about one request start per second."""

    def __init__(self):
        self.sem = asyncio.Semaphore(PER_DOMAIN_CONCURRENCY)
        self.lock = asyncio.Lock()
        self.next_start = 0.0

    async def __aenter__(self):
        await self.sem.acquire()
        async with self.lock:
            wait = self.next_start - time.monotonic()
            self.next_start = max(self.next_start, time.monotonic()) + PER_DOMAIN_INTERVAL
        if wait > 0:
            await asyncio.sleep(wait)

    async def __aexit__(self, *exc):
        self.sem.release()


class Browser:
    """Lazy Playwright Chromium with a small page pool; relaunches if it dies."""

    def __init__(self, enabled: bool, pool: int = PW_POOL):
        self.enabled = enabled
        self.sem = asyncio.Semaphore(pool)
        self.lock = asyncio.Lock()
        self.pw = None
        self.browser = None
        self.broken = False

    async def _ensure(self):
        async with self.lock:
            if self.browser and self.browser.is_connected():
                return self.browser
            if self.pw is None:
                from playwright.async_api import async_playwright
                self.pw = await async_playwright().start()
            self.browser = await self.pw.chromium.launch(headless=True, args=['--disable-dev-shm-usage', '--no-sandbox'])
            return self.browser

    async def fetch(self, url: str) -> tuple[int, str, str] | None:
        if not self.enabled or self.broken:
            return None
        async with self.sem:
            try:
                browser = await self._ensure()
            except Exception as e:  # missing chromium locally should not kill the crawl
                print(f'[playwright] disabled: {e}', file=sys.stderr)
                self.broken = True
                return None
            ctx = None
            try:
                ctx = await browser.new_context(user_agent=UA, ignore_https_errors=True, java_script_enabled=True)
                await ctx.route('**/*', lambda r: r.abort() if r.request.resource_type in ('image', 'media', 'font') else r.continue_())
                page = await ctx.new_page()
                resp = await page.goto(url, wait_until='domcontentloaded', timeout=20_000)
                try:
                    await page.wait_for_load_state('networkidle', timeout=PW_IDLE_MS)
                except Exception:
                    pass
                html = await page.content()
                return (resp.status if resp else 0), page.url, html[:MAX_BYTES]
            except Exception:
                return None
            finally:
                if ctx:
                    try:
                        await asyncio.wait_for(ctx.close(), 10)
                    except Exception:
                        pass

    async def close(self):
        try:
            if self.browser:
                await self.browser.close()
            if self.pw:
                await self.pw.stop()
        except Exception:
            pass


def clean_url(u: str) -> str | None:
    try:
        p = urlsplit(u)
    except ValueError:
        return None
    if p.scheme not in ('http', 'https') or not p.hostname:
        return None
    q = urlencode([(k, v) for k, v in parse_qsl(p.query) if not k.lower().startswith(('utm_', 'fbclid', 'gclid'))])
    path = re.sub(r'/{2,}', '/', p.path or '/')
    return urlunsplit((p.scheme, p.netloc.lower(), path, q, ''))


def page_key(u: str) -> str:
    p = urlsplit(u)
    return f'{bare_host(p.hostname or "")}{p.path.rstrip("/") or "/"}?{p.query}'.lower()


def extract(html: str, base_url: str) -> tuple[str, str, list[tuple[str, str]], dict, int]:
    """Returns title, visible text, links (url, anchor text), signals, script tag count."""
    try:
        tree = HTMLParser(html)
    except Exception:
        return '', '', [], {}, 0
    title = ''
    t = tree.css_first('title')
    if t:
        title = t.text(strip=True)[:300]
    base_host = bare_host(urlsplit(base_url).hostname or '')

    links: list[tuple[str, str]] = []
    for a in tree.css('a[href]'):
        href = (a.attributes.get('href') or '').strip()
        if not href or href.startswith(('#', 'mailto:', 'tel:', 'javascript:', 'sms:')):
            continue
        links.append((urljoin(base_url, href), a.text(strip=True)[:120]))

    hosts: set[str] = set()
    n_scripts = 0
    for sel, attr in (('script', 'src'), ('iframe', 'src'), ('link', 'href'), ('img', 'src'), ('form', 'action')):
        for node in tree.css(sel):
            if sel == 'script':
                n_scripts += 1
            v = node.attributes.get(attr) or ''
            if v.startswith(('http', '//')):
                h = bare_host(urlsplit(urljoin(base_url, v)).hostname or '')
                if h and h != base_host and sel != 'img':
                    hosts.add(h)
    for url, _ in links:
        h = bare_host(urlsplit(url).hostname or '')
        if h and h != base_host:
            hosts.add(h)

    low = html.lower()
    markers = sorted(k for k, v in MARKERS.items() if v in low)
    signals: dict = {'hosts': sorted(hosts)[:200], 'markers': markers}
    for k, rx in ID_PATTERNS.items():
        ids = sorted(set(rx.findall(html)))[:10]
        if ids:
            signals[k] = ids

    for tag in STRIP_TAGS:
        for node in tree.css(tag):
            node.decompose()
    body = tree.body or tree.root
    text = body.text(separator='\n') if body else ''
    lines = [re.sub(r'[ \t ]+', ' ', ln).strip() for ln in text.splitlines()]
    out: list[str] = []
    for ln in lines:
        if ln or (out and out[-1]):
            out.append(ln)
    return title, '\n'.join(out).strip()[:TEXT_CAP], links, signals, n_scripts


def looks_js_built(html: str, text: str, n_scripts: int) -> bool:
    if len(text) >= THIN_TEXT:
        return False
    low = html[:200_000].lower()
    spa = any(m in low for m in ('id="root"', 'id="app"', '__next', 'ng-version', 'wix', 'squarespace', 'data-reactroot', 'webflow', 'gatsby'))
    return n_scripts >= 5 or spa


def score_url(url: str, anchor: str) -> float:
    p = urlsplit(url)
    path = p.path.lower()
    toks = set(re.split(r'[^a-z0-9]+', path + ' ' + p.query.lower())) | {path.strip('/')}
    words = set(re.split(r'[^a-z0-9]+', anchor.lower()))
    s = 0.0
    for kw, w in KEYWORDS.items():
        if kw in toks or (('-' in kw) and kw in path):
            s += w * 2
        elif kw in path:
            s += w
        if kw in words:
            s += w
    depth = len([x for x in path.split('/') if x])
    return s - depth * 0.5


def same_site(url: str, base: str) -> bool:
    return bare_host(urlsplit(url).hostname or '') == base


def parse_sitemap(body: bytes) -> tuple[list[str], list[str]]:
    """Returns (child sitemaps, page urls). Regex over <loc> so broken XML still works."""
    if body[:2] == b'\x1f\x8b':
        try:
            body = gzip.decompress(body)
        except Exception:
            return [], []
    txt = body.decode('utf-8', 'replace')
    if '<loc' not in txt.lower():
        return [], []
    locs = [x.strip().replace('&amp;', '&') for x in re.findall(r'<loc>\s*(?:<!\[CDATA\[)?(.*?)(?:\]\]>)?\s*</loc>', txt, re.I | re.S)]
    if '<sitemapindex' in txt.lower():
        return locs, []
    return [], locs


class Crawler:
    def __init__(self, args, writer: Writer):
        self.args = args
        self.w = writer
        self.req_sem = asyncio.Semaphore(args.concurrency)
        self.site_sem = asyncio.Semaphore(max(1, args.concurrency // 2))
        self.gates: dict[str, DomainGate] = defaultdict(DomainGate)
        self.browser = Browser(not args.no_playwright, args.pw_pool)
        self.stats = defaultdict(int)
        self.client = httpx.AsyncClient(
            http2=True, verify=False, follow_redirects=True, max_redirects=8, headers=HEADERS,
            timeout=httpx.Timeout(TIMEOUT, connect=10.0),
            limits=httpx.Limits(max_connections=args.concurrency * 2, max_keepalive_connections=args.concurrency))
        # Some small-site servers break on HTTP/2 (stream resets); the retry goes over HTTP/1.1.
        self.client_h1 = httpx.AsyncClient(
            http2=False, verify=False, follow_redirects=True, max_redirects=8, headers=HEADERS,
            timeout=httpx.Timeout(TIMEOUT, connect=10.0),
            limits=httpx.Limits(max_connections=args.concurrency, max_keepalive_connections=args.concurrency // 2))

    async def get(self, url: str, accept_any: bool = False) -> dict:
        """One polite GET with one retry. Never raises."""
        host = bare_host(urlsplit(url).hostname or '')
        err = ''
        for attempt in range(2):
            try:
                async with self.gates[host], self.req_sem:
                    return await asyncio.wait_for(self._get_once(url, accept_any, attempt), TIMEOUT * 2)
            except (httpx.TimeoutException, asyncio.TimeoutError):
                err = 'timeout'
            except httpx.TooManyRedirects:
                return {'status': 0, 'error': 'too_many_redirects', 'final_url': url}
            except httpx.ConnectError as e:
                err = f'connect: {str(e)[:120]}'
                msg = str(e).lower()
                if any(x in msg for x in ('name resolution', 'nodename', 'name or service', 'no address')):
                    return {'status': 0, 'error': 'dns', 'final_url': url}
            except Exception as e:
                err = f'{type(e).__name__}: {str(e)[:120]}'
            self.stats['retries'] += attempt == 0
        return {'status': 0, 'error': err or 'failed', 'final_url': url}

    async def _get_once(self, url: str, accept_any: bool, attempt: int = 0) -> dict:
        client = self.client if attempt == 0 else self.client_h1
        async with client.stream('GET', url) as r:
            ctype = r.headers.get('content-type', '').lower()
            if r.status_code >= 500 and r.status_code != 501:
                raise httpx.RemoteProtocolError(f'status {r.status_code}')
            if not accept_any and ctype and not any(x in ctype for x in ('html', 'xml', 'text/plain')):
                return {'status': r.status_code, 'final_url': str(r.url), 'ctype': ctype, 'body': b'', 'skipped': 'non_html'}
            chunks, size, truncated = [], 0, False
            async for c in r.aiter_bytes():
                chunks.append(c)
                size += len(c)
                if size >= MAX_BYTES:
                    truncated = True
                    break
            body = b''.join(chunks)[:MAX_BYTES]
            enc = r.charset_encoding or 'utf-8'
            return {'status': r.status_code, 'final_url': str(r.url), 'ctype': ctype, 'body': body,
                    'encoding': enc, 'truncated': truncated}

    @staticmethod
    def decode(res: dict) -> str:
        body = res.get('body') or b''
        try:
            return body.decode(res.get('encoding') or 'utf-8', 'replace')
        except LookupError:
            return body.decode('utf-8', 'replace')

    async def robots(self, origin: str) -> tuple[RobotFileParser | None, list[str]]:
        res = await self.get(origin + '/robots.txt', accept_any=True)
        if res.get('status') != 200 or not res.get('body'):
            return None, []
        txt = self.decode(res)
        if '<html' in txt[:500].lower():
            return None, []
        rp = RobotFileParser()
        try:
            rp.parse(txt.splitlines())
        except Exception:
            rp = None
        maps = re.findall(r'^\s*sitemap\s*:\s*(\S+)', txt, re.I | re.M)
        return rp, maps[:5]

    async def sitemap_urls(self, origin: str, robots_maps: list[str], base: str) -> tuple[list[str], str]:
        todo = list(dict.fromkeys(robots_maps))
        fallbacks = [origin + p for p in ('/sitemap.xml', '/sitemap_index.xml', '/wp-sitemap.xml')]
        seen, urls, used = set(), [], ''
        files = 0
        while (todo or fallbacks) and files < SITEMAP_FILE_CAP and len(urls) < SITEMAP_URL_CAP:
            if not todo:
                if urls:
                    break
                todo.append(fallbacks.pop(0))
            sm = todo.pop(0)
            if sm in seen:
                continue
            seen.add(sm)
            files += 1
            res = await self.get(sm, accept_any=True)
            if res.get('status') != 200 or not res.get('body'):
                continue
            kids, locs = parse_sitemap(res['body'])
            if kids or locs:
                used = used or sm
            # Page sitemaps first, blog/product/image sitemaps last (often skipped by the cap).
            kids.sort(key=lambda k: (any(x in k.lower() for x in ('post', 'blog', 'product', 'image', 'video', 'tag', 'categor', 'author')),
                                     not any(x in k.lower() for x in ('page', 'service', 'treatment'))))
            todo = [k for k in kids if k not in seen] + todo
            for u in locs:
                cu = clean_url(u)
                if cu and same_site(cu, base):
                    urls.append(cu)
                    if len(urls) >= SITEMAP_URL_CAP:
                        break
        return urls, used

    async def fetch_page(self, url: str, place_ids: list[str], key: str, rp, use_pw: bool = True) -> tuple[dict, list[tuple[str, str]]]:
        rec = {'type': 'page', 'place_ids': place_ids, 'domain': key, 'url': url, 'final_url': url, 'status': 0,
               'fetched_at': now_iso(), 'title': '', 'text': '', 'signals': {}, 'fetched_with': 'httpx'}
        if rp is not None:
            try:
                if not rp.can_fetch(UA, url) or not rp.can_fetch('*', url):
                    rec['error'] = 'robots_disallow'
                    self.stats['robots_blocked'] += 1
                    return rec, []
            except Exception:
                pass
        res = await self.get(url)
        rec['status'] = res.get('status', 0)
        rec['final_url'] = res.get('final_url', url)
        if res.get('error'):
            rec['error'] = res['error']
        if res.get('skipped'):
            rec['error'] = res['skipped']
            return rec, []
        html = self.decode(res) if res.get('body') else ''
        title, text, links, signals, n_scripts = extract(html, rec['final_url']) if html else ('', '', [], {}, 0)
        # Bot walls and odd servers often answer a real browser fine; dead hosts and timeouts are not worth a browser slot.
        err = res.get('error', '')
        blocked = rec['status'] in (403, 429, 503) or (rec['status'] == 0 and err and not err.startswith(('dns', 'too_many')) and (PW_ON_TIMEOUT or not err.startswith('timeout')))
        if use_pw and ((html and looks_js_built(html, text, n_scripts)) or blocked):
            pw = await self.browser.fetch(rec['final_url'] if rec['status'] else url)
            if pw:
                st, final, phtml = pw
                t2, x2, l2, s2, _ = extract(phtml, final)
                if len(x2) > len(text) or (st == 200 and rec['status'] != 200):
                    title, text, links, signals = t2, x2, l2 or links, s2
                    rec.update(status=st, final_url=final, fetched_with='playwright')
                    rec.pop('error', None)
        if res.get('truncated'):
            rec['truncated'] = True
        rec.update(title=title, text=text, signals=signals)
        return rec, links

    async def crawl_site(self, key: str, mode: str, urls: list[str], place_ids: list[str]) -> None:
        t0 = time.monotonic()
        summary = {'type': 'site', 'domain': key, 'mode': mode, 'place_ids': place_ids, 'start_url': urls[0],
                   'final_url': '', 'pages_found': 0, 'pages_fetched': 0, 'errors': 0, 'sitemap_used': '',
                   'pdf_links': [], 'playwright_pages': 0, 'fetched_at': now_iso()}
        try:
            if mode == 'single':
                rec, _ = await self.fetch_page(urls[0], place_ids, key, None)
                self.emit(rec, summary)
                summary['final_url'] = rec['final_url']
                summary['pages_found'] = 1
                return

            # Homepage first: it tells us the real host after redirects (www, https, a new domain).
            p = urlsplit(urls[0])
            home = f'{p.scheme}://{p.netloc}/'
            rec, links = await self.fetch_page(home, place_ids, key, None)
            if rec['status'] == 0 and rec.get('error', '') in ('dns',) or (rec['status'] == 0 and not rec['text']):
                alt_host = p.hostname[4:] if p.hostname.startswith('www.') else 'www.' + p.hostname
                for alt in (f'https://{alt_host}/', f'http://{p.hostname}/'):
                    rec2, links2 = await self.fetch_page(alt, place_ids, key, None)
                    if rec2['status']:
                        rec, links = rec2, links2
                        break
            self.emit(rec, summary)
            final = rec['final_url'] or home
            summary['final_url'] = final
            # A dead, expired or parked homepage means the inner pages are the same error page; record it once.
            if not rec['status'] or rec['status'] >= 400:
                summary['site_error'] = rec.get('error') or f'status {rec["status"]}'
                return
            fp = urlsplit(final)
            origin = f'{fp.scheme}://{fp.netloc}'
            base = bare_host(fp.hostname or '')

            rp, robots_maps = await self.robots(origin)
            sm_urls, sm_used = await self.sitemap_urls(origin, robots_maps, base)
            summary['sitemap_used'] = sm_used

            anchors: dict[str, str] = {}
            cands: dict[str, str] = {}
            for u, text in links:
                cu = clean_url(u)
                if not cu or not same_site(cu, base):
                    continue
                k = page_key(cu)
                anchors[k] = (anchors.get(k, '') + ' ' + text).strip()[:200]
                cands.setdefault(k, cu)
            for u in sm_urls:
                cands.setdefault(page_key(u), u)

            done = {page_key(home), page_key(final)}
            pinned = []
            for u in urls:  # location-specific URLs from the master list always get fetched
                cu = clean_url(u)
                if cu and page_key(cu) not in done and urlsplit(cu).path.strip('/'):
                    pinned.append(cu)
                    done.add(page_key(cu))
            pinned = pinned[:5]

            ranked = []
            for k, u in cands.items():
                if k in done:
                    continue
                path = urlsplit(u).path.lower()
                if path.endswith('.pdf'):
                    if PDF_KEEP.search(path) and u not in summary['pdf_links']:
                        summary['pdf_links'].append(u)
                    continue
                if ASSET_EXT.search(path) or SKIP_PATH.search(path + ('?' + urlsplit(u).query if urlsplit(u).query else '')):
                    continue
                ranked.append((score_url(u, anchors.get(k, '')), u))
            ranked.sort(key=lambda x: -x[0])
            summary['pages_found'] = len(ranked) + 1 + len(pinned)
            pick = pinned + [u for _, u in ranked[:max(0, self.args.pages - 1 - len(pinned))]]

            async def one(u):
                r, _ = await self.fetch_page(u, place_ids, key, rp)
                self.emit(r, summary)

            await asyncio.gather(*(one(u) for u in pick))
        except asyncio.CancelledError:
            summary['site_error'] = 'cancelled'
            raise
        except Exception as e:
            summary['site_error'] = f'{type(e).__name__}: {str(e)[:200]}'
        finally:
            summary['elapsed_s'] = round(time.monotonic() - t0, 1)
            self.w.write(summary)
            self.stats['sites'] += 1

    def emit(self, rec: dict, summary: dict) -> None:
        self.w.write(rec)
        self.stats['pages'] += 1
        ok = 200 <= rec['status'] < 400 and bool(rec['text'])
        if ok:
            summary['pages_fetched'] += 1
            self.stats['pages_ok'] += 1
        else:
            summary['errors'] += 1
            self.stats['page_errors'] += 1
        if rec['fetched_with'] == 'playwright':
            summary['playwright_pages'] += 1
            self.stats['playwright'] += 1

    async def guarded(self, key, mode, urls, pids):
        async with self.site_sem:
            if self.args.stop.is_set():
                return
            await self.crawl_site(key, mode, urls, pids)


def load_sites(path: str) -> list[tuple[str, str, list[str], list[str]]]:
    csv.field_size_limit(10**9)
    groups: dict[str, dict] = {}
    with open(path, newline='', encoding='utf-8', errors='replace') as f:
        for row in csv.DictReader(f):
            k = site_key(row.get('website', ''))
            if not k or k[1] == 'skip':
                continue
            key, mode, url = k
            g = groups.setdefault(key, {'mode': mode, 'urls': [], 'pids': []})
            if url not in g['urls']:
                g['urls'].append(url)
            if row['place_id'] not in g['pids']:
                g['pids'].append(row['place_id'])
    return [(k, g['mode'], g['urls'], g['pids']) for k, g in groups.items()]


async def main_async(args) -> int:
    sites = load_sites(args.in_csv)
    if args.limit:
        sites = sites[:args.limit]
    writer = Writer(args.out)
    args.stop = asyncio.Event()
    crawler = Crawler(args, writer)
    t0 = time.monotonic()
    print(f'[crawl] {len(sites)} sites from {args.in_csv}, pages {args.pages}, concurrency {args.concurrency}', flush=True)

    tasks = [asyncio.create_task(crawler.guarded(*s)) for s in sites]
    loop = asyncio.get_running_loop()

    def stop_now(*_):
        args.stop.set()
        for t in tasks:
            t.cancel()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_now)
        except (NotImplementedError, RuntimeError):
            pass

    async def watchdog():
        while True:
            await asyncio.sleep(30)
            s = crawler.stats
            el = time.monotonic() - t0
            print(f'[crawl] {el/60:.1f}m sites {s["sites"]}/{len(sites)} pages {s["pages"]} ok {s["pages_ok"]} '
                  f'pw {s["playwright"]} {s["pages"]/max(el,1):.1f} p/s', flush=True)
            writer.flush()
            if args.max_minutes and el > args.max_minutes * 60:
                print('[crawl] wall-clock limit hit, stopping new sites and cancelling in-flight ones', flush=True)
                args.stop.set()
                await asyncio.sleep(45)
                stop_now()
                return

    wd = asyncio.create_task(watchdog())
    try:
        await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        wd.cancel()
        el = time.monotonic() - t0
        s = dict(crawler.stats)
        writer.write({'type': 'run', 'in_csv': os.path.basename(args.in_csv), 'sites_total': len(sites),
                      'sites_done': s.get('sites', 0), 'stopped_early': args.stop.is_set(), 'elapsed_s': round(el, 1),
                      'finished_at': now_iso(), **s})
        writer.close()
        try:
            await asyncio.wait_for(crawler.client.aclose(), 15)
            await asyncio.wait_for(crawler.client_h1.aclose(), 15)
        except Exception:
            pass
        try:
            await asyncio.wait_for(crawler.browser.close(), 15)
        except Exception:
            pass
        print(f'[crawl] done in {el/60:.1f}m: {json.dumps(s)}', flush=True)
    return 0


def run_locked(args) -> int:
    """An encrypted input names real clinics: unlock it in the runner and hand over to reread.py.

    Errors can quote a web address and the workflow log is public, so stderr is dropped.
    """
    here = os.path.dirname(os.path.abspath(__file__))
    plain = args.in_csv + '.open'
    subprocess.run(['openssl', 'enc', '-d', '-aes-256-cbc', '-pbkdf2', '-pass', 'env:DATA_KEY', '-in', args.in_csv, '-out', plain], check=True)
    left = min(args.max_minutes or 300, 300)
    for attempt in range(12):
        t0 = time.monotonic()
        code = run_child(args, here, plain, left)
        left -= (time.monotonic() - t0) / 60
        print(f'pass {attempt + 1} exit {code}', flush=True)
        if code != 3 or left < 5:
            break
        subprocess.run('pkill -9 -f headless_shell; rm -rf /tmp/playwright*', shell=True, check=False)
        time.sleep(5)
    return 1 if code == 3 else code


def run_child(args, here, plain, minutes) -> int:
    child = subprocess.Popen([sys.executable, os.path.join(here, 'reread.py'), plain, args.out, '--pages', str(args.pages),
                              '--tabs', str(args.pw_pool), '--max-minutes', str(minutes)], stderr=subprocess.DEVNULL)
    signal.signal(signal.SIGTERM, lambda *_: child.terminate())
    return child.wait()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument('in_csv')
    ap.add_argument('out')
    ap.add_argument('--pages', type=int, default=15)
    ap.add_argument('--concurrency', type=int, default=200)
    ap.add_argument('--max-minutes', type=float, default=0, help='stop cleanly after this many minutes (0 = no limit)')
    ap.add_argument('--limit', type=int, default=0, help='only the first N sites (testing)')
    ap.add_argument('--no-playwright', action='store_true')
    ap.add_argument('--pw-pool', type=int, default=PW_POOL, help='Chromium pages open at once')
    args = ap.parse_args()
    with open(args.in_csv, 'rb') as f:
        locked = f.read(8) == b'Salted__'
    if locked:
        sys.exit(run_locked(args))
    if os.path.exists(args.out) and not args.out.endswith('.gz'):
        sys.exit('out must be a .jsonl.gz path')
    sys.exit(asyncio.run(main_async(args)))


if __name__ == '__main__':
    main()
