# laws-fixes-extractor-and-exporter
A project done for Kol Zchut

## Configuration
Required environment variables:
- `JIRA_API_USER`: the email address of the user that will be used for Jira API
- `JIRA_API_TOKEN`: the token for said user

Optional environment variables (sensible defaults for Kol-Zchut):
- `JIRA_API_URL`: Jira base URL (default `https://kolzchut.atlassian.net`)
- `JIRA_PROJECT`: Jira project key (default `KOL`)
- `LAW_UPDATES_STATE_DIR`: directory holding `kzdb.sqlite` (default: current
  directory). In the Container Apps Job this is the mounted state share.
- `LAW_UPDATES_DB_PATH`: full path to the SQLite file; overrides
  `LAW_UPDATES_STATE_DIR` when set.

## State database
The SQLite state DB (`kzdb.sqlite`) is **not** committed to this repo — it is
the runtime source of truth and lives on the deployment's state share. Seed it
from the production copy before the first run. The app **refuses to run**
against a DB with no `booklet` table: an empty DB has no anchor, so every
fetched item would look new and flood Jira with duplicates.

## Script parameters
- `--last-takana`, `-t`: override the last takana number stored in the sqlite DB and get all updates since this one
- `--last-law`, `-l`: override the last law number stored in the sqlite DB and get all updates since this one
- `--last-notification`, `-n`: override the last notification number stored in the sqlite DB and get all updates since this one
- `--log`: enable to change the log level; possible parameters are:
  - debug, info, warning, error
- `--log-format`: `text` (default, human-readable) or `json` (one JSON object
  per line). The scheduled Container Apps Job runs with `--log-format json` so
  Azure Log Analytics can query individual fields.

## Structured logging
With `--log-format json` every log line is a JSON object (`time`, `level`,
`logger`, `message`, plus any structured fields). At the end of every run the
scraper emits exactly one **`run_summary`** event:

```json
{"time": "...", "level": "INFO", "logger": "__main__", "message": "run complete",
 "event": "run_summary",
 "summary": {"status": "ok", "dry_run": false,
             "counts": {"laws": 2, "regulations": 0, "notifications": 1, "total": 3},
             "jira_keys": ["KOL-101", "KOL-102", "KOL-103"],
             "newest_published_date": "2026-11-17T14:51:14+02:00"}}
```

`summary.status` is `"error"` (with a `summary.error` message) if any item
failed to post to Jira or the run hit an unhandled exception — the deployment's
failure alert pivots on this field.

`summary.newest_published_date` is the newest `published_date` in the state DB
after the run, with its UTC offset, or `null` if no stored row has a readable
date. A scrape run always carries it; a `--resend` run, and a run that failed
before it read the DB, leave it out. `counts.total` is 0 on every day Reshumot
does not publish, so a zero count alone cannot tell a weekend or a holiday from
a dead feed. The deployment's alert reads this field to page only when nothing
new has been published for several days.

## Upstream API resilience
The Ministry of Justice API drops connections periodically, so `get_html()`
retries each fetch up to 5 times with exponential backoff before giving up.
Retries cover refused/reset connections and 429/502/503/504 responses.

Budget: backoff adds up to ~60s per request, and each of the 6 attempts also
carries a `(10s connect, 30s read)` timeout, so a pathological request can
reach ~300s. A fetch pages through the feed (see below), usually 1 to 3
requests per type, and the first request that exhausts its retries ends the
run. A healthy request takes 1-4s. No new page is requested once 900s have
passed since the run's first request (`FETCH_BUDGET_SECONDS`); the run fails
with status=error instead, so even a request already in flight leaves the
fetch phase done by ~1200s, inside the deployment's 1800s replica timeout and
with a run_summary the alert can read.

This is deliberately limited to the read-only fetch. The scraper is **not**
idempotent against partial Jira posts, which is why the deployment runs the job
with `replicaRetryLimit: 0` — do not add whole-job retries on top.

A genuine outage still fails the run and fires the alert; the retries only
absorb faults that clear within the backoff budget.

## Paging
The search API returns at most 20 results per call, whatever `limit` asks
for, and nothing past `skip=200` (observed 2026-12-03). `get_html()` therefore
reads pages newest first until it reaches a booklet below the type's anchor
minus `--lookback`, the feed ends, or 10 pages are read. A type with no anchor
reads all 10. The feed counts as ended only when a page comes back short:
`TotalResults` is always 200, the API's own ceiling, so it cannot say so. If
the cap stops a fetch short of the lookback window, it logs a warning, because
those booklets cannot be reached by any later run either.

## Garbled Hebrew is repaired, or refused
`get_html()` parses the response bytes as UTF-8, whatever charset the
Content-Type header declares. If a title or summary is still mojibake (UTF-8
Hebrew that the server read as Windows-1255), it reverses that garbling. When
it cannot, because the server put U+FFFD where letters were, the run fails
before it stores or posts anything, and the run_summary carries the reason.
The next run reads the same window again, so nothing is lost. Garbled text
matches nothing in the state DB, so letting it through would re-post every row
in the fetch window: on 2026-12-02 that made 180 duplicate Jira issues with
unreadable titles.
