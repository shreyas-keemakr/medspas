"""How a website string from the master list becomes a crawl key.

Shared by split_sites.py and crawl.py so a chunk never splits one site across two runners.
"""

from urllib.parse import urlsplit

# Social and aggregator pages: nothing of the clinic's own to crawl, and they block bots.
SKIP_HOSTS = {
    'instagram.com', 'facebook.com', 'm.facebook.com', 'fb.com', 'fb.me', 'tiktok.com', 'youtube.com',
    'youtu.be', 'twitter.com', 'x.com', 'yelp.com', 'm.yelp.com', 'google.com', 'maps.google.com',
    'goo.gl', 'maps.app.goo.gl', 'g.page', 'bit.ly', 'eventbrite.com', 'groupon.com', 'linkedin.com',
    'pinterest.com', 'nextdoor.com', 'threads.net', 'tinyurl.com',
}

# Hosts where many unrelated businesses live under one domain (booking, link-in-bio, payments).
# Each URL there is its own site and we fetch just that page, no sitemap or link walk.
SHARED_HOSTS = {
    'linktr.ee', 'pay.withcherry.com', 'salesloft.withcherry.com', 'vagaro.com', 'mysite.vagaro.com',
    'joinblvd.com', 'blvd.app', 'dashboard.boulevard.io', 'booking.mangomint.com', 'app.joinmoxie.com',
    'squareup.com', 'book.squareup.com', 'square.site', 'fresha.com', 'carecredit.com', 'bio.site',
    'alle.com', 'optimantra.com', 'booking.podium.com', 'na02.patientnow.com', 'glossgenius.com',
    'styleseat.com', 'booksy.com', 'schedulicity.com', 'clients.mindbodyonline.com', 'mindbodyonline.com',
    'janeapp.com', 'gettimely.com', 'zenoti.com', 'acuityscheduling.com', 'calendly.com', 'beacons.ai',
    'linkin.bio', 'msha.ke', 'solo.to', 'campsite.bio', 'sites.google.com', 'business.site', 'wixsite.com',
    'patientfi.com', 'withcherry.com', 'myaestheticspro.com', 'aestheticspro.com', 'skinbetter.pro',
    'zoskinhealth.com', 'mychapter.com',
}
SHARED_PREFIXES = ('book.', 'booking.', 'bookings.', 'app.', 'dashboard.', 'pay.', 'portal.', 'secure.', 'mysite.')


def normalise_url(raw: str) -> str | None:
    u = (raw or '').strip().strip('"').strip()
    if not u or ' ' in u:
        return None
    if '://' not in u:
        u = 'https://' + u.lstrip('/')
    try:
        parts = urlsplit(u)
    except ValueError:
        return None
    host = (parts.hostname or '').lower().rstrip('.')
    if not host or '.' not in host:
        return None
    scheme = parts.scheme.lower() if parts.scheme.lower() in ('http', 'https') else 'https'
    path = parts.path or '/'
    q = f'?{parts.query}' if parts.query else ''
    port = f':{parts.port}' if parts.port and parts.port not in (80, 443) else ''
    return f'{scheme}://{host}{port}{path}{q}'


def bare_host(host: str) -> str:
    host = (host or '').lower().rstrip('.')
    return host[4:] if host.startswith('www.') else host


def site_mode(host: str) -> str:
    h = bare_host(host)
    if h in SKIP_HOSTS or any(h.endswith('.' + s) for s in SKIP_HOSTS):
        return 'skip'
    if h in SHARED_HOSTS or any(h.endswith('.' + s) for s in SHARED_HOSTS) or h.startswith(SHARED_PREFIXES):
        return 'single'
    return 'site'


def site_key(raw: str) -> tuple[str, str, str] | None:
    """Returns (key, mode, normalised_url). key is the bare host, or host+path for shared hosts."""
    u = normalise_url(raw)
    if not u:
        return None
    parts = urlsplit(u)
    h = bare_host(parts.hostname or '')
    mode = site_mode(h)
    if mode == 'single':
        return f'{h}{parts.path.rstrip("/")}'.lower(), mode, u
    return h, mode, u
