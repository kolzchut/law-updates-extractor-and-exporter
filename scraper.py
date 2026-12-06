import json
import logging
import time

import requests
import urllib3
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


urllib3.disable_warnings()


logger = logging.getLogger(__name__)


# The Ministry of Justice API drops connections every so often, and a single
# refused connect used to fail the whole nightly run (see issue #3). Retry the
# fetch a handful of times before giving up.
#
# Scoped to this module on purpose: retrying the *search* POST is safe because
# it only reads, whereas the deployment runs the job with replicaRetryLimit=0
# precisely because re-running the whole scraper could double-post to Jira.
#
# POST has to be opted into `allowed_methods` explicitly — urllib3 leaves it
# out by default (it assumes POST writes something) and without it a mid-
# request "connection reset by peer" is re-raised instead of retried.
#
# `raise_on_status=False` keeps a retried-out HTTP status coming back as a
# normal response, so it lands on the status check below and still fails with
# a readable message rather than a urllib3 MaxRetryError.
_RETRY = Retry(
    total=5,
    connect=5,
    read=5,
    status=5,
    allowed_methods=frozenset({'POST'}),
    status_forcelist=(429, 502, 503, 504),
    # Sleeps 0s, 4s, 8s, 16s, 32s (urllib3 skips the backoff on the first
    # retry, then doubles from backoff_factor * 2) — 60s of backoff per fetch.
    #
    # Backoff is only part of the worst case: each of the 6 attempts can also
    # burn its full timeout, so one request can take 6 * (10 + 30) + 60 =
    # ~300s. A run pages (see PAGE_SIZE), about 9 requests normally and up to
    # 30 with no anchor, so the per-request worst case no longer bounds the
    # run. FETCH_BUDGET_SECONDS does: see there.
    backoff_factor=2,
    raise_on_status=False,
)

_session = requests.Session()
# Mounted on both schemes so the retry policy can't silently go missing if the
# URL ever changes — an adapter only applies to the prefix it is mounted on.
_adapter = HTTPAdapter(max_retries=_RETRY)
_session.mount('https://', _adapter)
_session.mount('http://', _adapter)

# (connect, read). Without a timeout a hung connection blocks until the job's
# replica timeout kills it — and a request that never returns never triggers a
# retry either, which would defeat the whole point.
#
# The read budget is deliberately tight: a 20-result page measures 1-4s
# against the live API, so 30s is ~10x headroom. Keeping it low matters because
# the timeout is per attempt and there are 6 of them — a generous value
# multiplies into the run's worst case (see the retry budget above).
_TIMEOUT = (10, 30)


_URL = 'https://pub-justice.openapi.gov.il/pub/moj/portal/rest/searchpredefinedapi/v1/SearchPredefinedApi/Reshumot/Search'
_FOLDER_TYPES = {
    'laws': "1",
    'notifications': "2",
    'takanot': "3"
}
# This is the key used by the gov.il website currently
_HEADERS = {'x-client-id': '149a5bad-edde-49a6-9fb9-188bd17d4788'}

# The API returns at most 20 results per call whatever `limit` asks for, and
# stops at skip=200: past that it answers TotalResults 0 (observed 2026-12-03,
# for all three folder types). So a fetch pages with `skip`, newest first.
PAGE_SIZE = 20
MAX_PAGES = 10

# The whole fetch phase, all pages of all three types, must finish inside the
# job's 1800s replica timeout with room for the Jira posting after it. A
# replica killed by that timeout leaves no run_summary, so the failure alert
# would have no reason to report. No new page is requested once this much time
# has passed since the run's first request; the run fails with status=error
# instead. One request already in flight can still take ~300s (see _RETRY), so
# the fetch phase ends by ~1200s at the latest.
FETCH_BUDGET_SECONDS = 900
_fetch_started = None


def get_html(source, stop_below=None):
    """Fetch the newest booklets of one type, paging back as far as needed.

    Pages are read newest first until one reaches a booklet numbered below
    `stop_below` (the oldest number the caller can still accept), the API has
    no more results, or MAX_PAGES is reached. With no `stop_below`, every page
    is read. Returns the API's shape, {'Results': [...]}, newest first.
    """
    global _fetch_started
    if _fetch_started is None:
        _fetch_started = time.monotonic()

    results = []
    pages = 0
    reached = stop_below is None
    while pages < MAX_PAGES:
        elapsed = time.monotonic() - _fetch_started
        if elapsed > FETCH_BUDGET_SECONDS:
            raise RuntimeError(
                f'{source}: fetching took {elapsed:.0f}s, over the {FETCH_BUDGET_SECONDS}s '
                f'budget; giving up before the replica timeout does')
        page = _fetch_page(source, skip=pages * PAGE_SIZE)
        pages += 1
        batch = page.get('Results') or []
        results.extend(batch)
        if batch and stop_below is not None and min(_booklet_num(r) for r in batch) < stop_below:
            reached = True
            break
        # The feed has ended only when a page comes back short. TotalResults
        # cannot say so: the API reports 200, its own ceiling, however many
        # booklets exist, so a full 10th page means "capped", not "the end".
        if len(batch) < PAGE_SIZE:
            reached = True
            break

    logger.info(f'{source}: read {pages} page(s), {len(results)} result(s)')
    if not reached:
        # Booklets at or above stop_below may sit past the last page, and no
        # later run can reach them either. Say so rather than miss them quietly.
        logger.warning(f'{source}: stopped at the {MAX_PAGES}-page cap before reaching '
                       f'booklet #{stop_below}; older booklets in the lookback window were not read')
    return {'Results': results}


def _booklet_num(result):
    try:
        return int(result['Data']['BookletNum'])
    except (KeyError, TypeError, ValueError):
        return float('inf')


def _fetch_page(source, skip):
    data = {
        "skip": skip,
        "limit": str(PAGE_SIZE),
        "FolderType": _FOLDER_TYPES[source]
    }

    # A transient fault is retried in the adapter; anything that survives all
    # of them raises requests.ConnectionError, which the caller turns into a
    # run_summary with status=error. Real outages still fail the run loudly.
    res = _session.post(_URL, json=data, headers=_HEADERS, timeout=_TIMEOUT)

    if res.status_code == 200:
        page = _parse_body(res, source)
        # A 200 whose body is not a result list (an error envelope, say) must
        # fail the run. Read as an empty page it would end the feed, and the
        # run would report status=ok with nothing new, which no alert reads as
        # a failure until the feed-freshness check days later.
        if not isinstance(page, dict) or not isinstance(page.get('Results'), list):
            shape = sorted(page) if isinstance(page, dict) else type(page).__name__
            raise RuntimeError(f'{source}: the API answered 200 without a Results list ({shape})')
        _repair_or_refuse(page, source)
        return page
    logger.error(f"We didn't get 200 from {source}, we got {res.status_code}")
    # A plain Exception, not SystemExit: SystemExit derives from BaseException,
    # so main()'s `except Exception` would not catch it and the run would end
    # without its run_summary — leaving the failure alert with no reason to
    # report. That mattered little while this branch was near-unreachable, but
    # retries now route every persistent 429/502/503/504 straight through it.
    raise RuntimeError(f'We got {res.status_code} from {source}')


def _parse_body(res, source):
    """Parse the response body as JSON, ignoring the charset the header names.

    ``res.json()`` decodes with whatever charset the Content-Type header
    declares. JSON is UTF-8 on the wire (RFC 8259), and the feed is Hebrew, so
    a wrong charset there turns every title into mojibake. Read that way, the
    text is also lossy: Windows-1255 has no character for some UTF-8 bytes
    (the second byte of א, ך, ל, ם, מ and ן among them), and requests puts U+FFFD
    in their place. That is exactly what the 2026-12-02 run posted to Jira.
    ``json.loads`` on the raw bytes detects UTF-8/16/32 itself and never
    consults the header, so this case is repaired before it can happen.
    """
    content_type = res.headers.get('Content-Type', '')
    if 'charset' in content_type.lower() and 'utf-8' not in content_type.lower():
        logger.warning(f'{source}: the API declared {content_type!r}; '
                       f'decoding the body as UTF-8 regardless')
    return json.loads(res.content)


# A server can also send text that is already garbled: UTF-8 Hebrew it read as
# Windows-1255 and re-encoded. Every Hebrew letter's lead byte, 0xD7, then
# shows up as U+05F3 HEBREW PUNCTUATION GERESH, so garbled Hebrew has a geresh
# per letter and almost no real letters. Genuine text has many letters and at
# most a few gereshes. That ratio alone decides it: a stray U+FFFD in otherwise
# genuine Hebrew is an upstream typo, not an encoding fault, and refusing it
# would fail every run until that booklet left the window.
#
# ftfy, the usual mojibake fixer, has no Windows-1255 codec, so the reversal is
# done here: map each character back to its Windows-1255 byte (a C1 control
# character back to the byte it stands for, as ftfy's "sloppy" codecs do) and
# decode the bytes as UTF-8. That only works when the server kept every byte.
# If it substituted U+FFFD, the letters are gone and the text cannot be
# rebuilt, so the fetch is refused instead.
_GERESH = '\u05f3'


def _hebrew_letters(text):
    return sum(1 for ch in text if '\u05d0' <= ch <= '\u05ea')


def _looks_garbled(text):
    return text.count(_GERESH) > _hebrew_letters(text)


def _unmangle(text):
    """Reverse a UTF-8-read-as-Windows-1255 garbling, or return None."""
    out = bytearray()
    for ch in text:
        if '\x80' <= ch <= '\x9f':
            out.append(ord(ch))
            continue
        try:
            out += ch.encode('cp1255')
        except UnicodeEncodeError:
            return None
    try:
        fixed = out.decode('utf-8')
    except UnicodeDecodeError:
        return None
    return None if _looks_garbled(fixed) else fixed


def _repair_or_refuse(page, source):
    """Repair garbled titles and summaries in place, or fail the fetch.

    Garbled text matches nothing in the state DB, so letting it through stores
    and posts every row in the fetch window again under a broken title. When a
    field cannot be repaired the whole run fails before anything is stored or
    posted, and the run_summary carries the reason. Nothing is lost by that:
    the next run reads the same window again.
    """
    repaired, lost = set(), set()
    for result in page.get('Results') or []:
        item = result.get('Data') or {}
        number = str(item.get('BookletNum', '?'))
        fields = [(item.get('DocSummary') or {}, 'DescriptionHtmlString')]
        fields += [(doc, 'DisplayName') for doc in item.get('Document') or []]
        for holder, key in fields:
            text = holder.get(key)
            if not text or not _looks_garbled(text):
                continue
            fixed = _unmangle(text)
            if fixed is None:
                lost.add(number)
            else:
                holder[key] = fixed
                repaired.add(number)
    if repaired:
        logger.warning(f'{source}: repaired garbled Hebrew (UTF-8 read as Windows-1255) '
                       f'in booklet(s) {", ".join(sorted(repaired))}')
    if lost:
        raise RuntimeError(
            f'{source}: the API returned garbled Hebrew text that cannot be '
            f'repaired for booklet(s) {", ".join(sorted(lost))}; refusing to '
            f'store or post anything from this run')
