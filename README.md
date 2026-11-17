# Freeming Toad

A small local web app that crawls a website page by page and reports on it —
inspired by Screaming Frog. Backend does the actual crawling (a browser can't
fetch arbitrary external sites due to CORS), frontend shows live results.

![Freeming Toad screenshot](docs/screenshot.png)

## What it checks

- **Status codes** — broken links (4xx/5xx), redirects (3xx), request failures
- **Indexability** for every URL, with the reason: noindex (meta robots or X-Robots-Tag header), canonicalized, redirected, client/server error, or blocked by robots.txt
- **Redirects** recorded as their own rows (301, 302, etc.), with redirect chains, redirect loops, and redirects that end on a broken page
- **External links**: each unique external URL is checked once per crawl (up to 500). Dead links are flagged; 401/403/429/999 responses are reported separately as "blocked crawler", since those usually mean bot protection rather than a dead link
- **Non-indexable URLs in the sitemap**: sitemap entries that redirect, error, are noindex, canonicalize elsewhere, or are blocked. Sitemap URLs the crawl never reached are fetched once afterward (up to 200) so they get judged too
- **Link score**: an internal PageRank for every crawled URL, 0 to 100 on a log scale, so you can see which pages the site's own linking favors and which it starves
- **Titles** — missing, too long/short, duplicates
- **Meta descriptions** — missing, too long, duplicates
- **Headings** — missing H1, multiple H1s
- **JSON-LD structured data** — types found, missing, or invalid/unparseable
- **Canonical tags** — missing, multiple tags on one page, cross-domain canonicals, non-self-referencing canonicals, canonical chains (A→B→C instead of A→B directly), and canonicals pointing to a broken page
- **Images** — missing alt text, broken images, oversized images (>200KB)
- **Duplicate / near-duplicate content** — via a lightweight content fingerprint, not just duplicate titles
- **Orphan pages** — pages listed in `sitemap.xml` that no internal link actually leads to (a page can only ever be *discovered* by a link-based crawl, so this is checked against the sitemap, not the crawl graph itself)
- **Weakly-linked pages** — pages reachable by only one internal link
- **Hreflang tags** — missing self-reference, invalid language codes, conflicting entries
- **AI crawler access** — whether robots.txt blocks well-known AI crawlers (GPTBot, ClaudeBot, PerplexityBot, Google-Extended, CCBot, and others), and whether the site has an `llms.txt` file
- **Word count**, internal/external link counts, incoming-link counts, response time, page size
- **Site structure** — a tree view built from crawled URL paths, flagging weakly-linked pages
- **robots.txt** — respected by default (toggle off if you need to ignore it)

Results update live as pages are crawled, and you can export everything to CSV.

## List mode

Switch **Mode** to **List** to audit a pasted set of URLs (up to 2,000) instead of crawling. Each URL is fetched once and gets the same checks as a crawled page. Links aren't followed, and redirects are reported rather than followed, which makes list mode useful for checking a client's priority pages or a migration redirect map.

## Custom extraction and search

Open **Custom extraction & search** to add your own columns:
- **Extraction** pulls a value out of every page with a CSS selector, an XPath expression, or a regex. CSS and XPath return the element's text, or an attribute if you name one (e.g. `content`, `href`). Regex runs on the HTML source and returns the first capture group. Results show in the **Custom** tab and the CSV export.
- **Search** flags pages that contain, or don't contain, a piece of text or a regex, searching either the visible page text or the full HTML source. Examples: an old phone number, leftover "lorem ipsum", or pages missing the GTM snippet.

XPath needs the `lxml` package (`pip install lxml`). CSS and regex work without it.

## PageSpeed Insights

Open **PageSpeed Insights**, tick **Run PageSpeed Insights after the crawl**, and choose a device and how many URLs to test (up to 100). The tool tests the strongest-linked indexable pages (in list mode, the first ones in your list) and shows the performance score, lab metrics, and real-user Core Web Vitals in the **PageSpeed** tab. Field data comes from the Chrome UX Report; when a URL has too little traffic, Google falls back to site-wide data, and the table says so.

Without an API key Google allows very few requests. A free key from Google Cloud (enable the PageSpeed Insights API) raises the limit substantially. Paste it into the form and click **Save key**; it's stored only in your local database.

## URL rules

Open **URL rules** under the crawl form to control what gets crawled:
- **Exclude**: skip URLs matching any pattern
- **Include only**: crawl only URLs matching at least one pattern (the start URL is always crawled)
- **Remove query parameters**: strip named parameters before a URL is queued, with `*` wildcards (e.g. `utm_*, sort, sessionid`), so tracking and sort variants count as one page
- **Ignore all query strings**: strip every query string
- **Crawl subdomains as internal**: treat `blog.example.com` and `shop.example.com` as part of `example.com`

Patterns take a `*` wildcard or full regex, auto-detected. Schedules have the same rules, and every scheduled run uses them.

## History

Crawls are automatically saved to a local SQLite file (`freeming_toad.db`,
created next to `app.py` on first run) as they progress, so results survive
a server restart. Click **History** in the top right to see every past
crawl, reopen one to browse its results again, export its CSV, or delete it.
Give a crawl a **Label** (optional, next to the URL field) to make it easier
to spot later — e.g. a client name.

## Comparing crawls

From the History view, check any two saved crawls (of the same site, run at
different times) and click **Compare selected**. You'll get:
- New pages, removed pages, and changed pages (title, meta description,
  word count, canonical, and more)
- **Newly broken** and **newly fixed** pages, called out separately
- A before/after count of broken links overall

Comparisons are always shown oldest → newest, regardless of which order you
check the two boxes in.

## Scheduled / recurring crawls

Click **Schedules** to set a URL to crawl automatically on a recurring basis
(hourly, every 6 hours, daily, weekly, or every 30 days). Each scheduled run
is saved to History just like a manual crawl, and a **Changelog** view shows
what changed between every consecutive run — new pages, removed pages,
newly broken/fixed links, and more, using the same comparison engine as
manual crawl diffing.

Each schedule keeps its own user-agent and exclude paths, so every run crawls the site the same way.

Scheduled crawls only run while `python app.py` is left running — closing
the command prompt stops the schedule from firing (though nothing is lost;
it'll pick back up on the normal schedule once you restart it). Use **Run
now** on any schedule to trigger it immediately without waiting.

## AI Access

The **AI Access** tab checks two things every crawl:
- Whether the site has an `llms.txt` file (an emerging standard some sites
  use to guide AI tools/assistants toward the content they want summarized)
- Whether robots.txt blocks well-known AI crawlers — GPTBot, ClaudeBot,
  PerplexityBot, Google-Extended, CCBot, Bytespider, and others — either by
  name or via a catch-all `User-agent: *` rule, same as those crawlers would
  actually interpret it

This is informational either way: some sites deliberately block AI training
crawlers, and that's a legitimate choice, not necessarily a problem to fix.

## Client report

Click **Client Report** (next to Export CSV, or from any row in History) to
open a clean, print-friendly report in a new tab — light background, your
Freeming Toad / Large Fraction LLC branding, and every issue sorted into
**High / Medium / Low priority** so it reads like "fix these five first"
instead of a flat data dump. Click **Print / Save as PDF** in the report to
save it as an actual PDF file to send to a client.

The report covers the highest-signal checks (broken pages, missing titles,
duplicate tags, canonical problems, missing structured data, orphan pages,
and more) — it's intentionally a bit less exhaustive than the full in-app
Issues tab, since a client report should read as a punch list, not a raw
data export.

## Crawl as

The **"Crawl as"** dropdown next to the crawl settings lets you audit a site
using a real bot identity — Googlebot (desktop or smartphone), Bingbot,
GPTBot, ClaudeBot, PerplexityBot, a plain Chrome browser, or a fully custom
User-Agent string. Every request the crawl makes — including the robots.txt,
sitemap.xml, and llms.txt checks — consistently uses whichever identity you
pick, the same way Screaming Frog's user-agent switcher works. Useful for
checking whether a site serves different content to search/AI crawlers than
it does to regular visitors (a legitimate, common SEO audit practice — only
use it on sites you have permission to audit).

## Exclude paths

Click **"Exclude paths (optional)"** below the crawl settings to skip parts
of a site entirely — admin areas, huge paginated archives, filter/sort query
strings, or anything else you don't want crawled. One pattern per line:
- Simple wildcards: `/admin/*`, `*?sort=*` — `*` matches anything
- Full regex, auto-detected the moment a pattern contains regex-only
  characters like `(`, `[`, `^`, or `\`: e.g. `/product/\d+`

Excluded links are still counted (you'll see them in internal link counts),
they're just never queued for crawling — and the crawl summary shows how
many were skipped.

## Setup

```bash
cd freeming-toad
pip install -r requirements.txt
python app.py
```

Then open **http://127.0.0.1:5050** in your browser.

## Usage

1. Enter a start URL (e.g. `https://example.com`)
2. Set max pages / max depth / delay between requests (defaults are conservative and polite)
3. Click **Start crawl**
4. Watch results populate in **All pages**, **Issues**, and **Site structure** tabs
5. Export to CSV when done

## Notes

- Only crawls pages on the same domain as the start URL (it will still record
  and count links to external domains, just won't follow them).
- The delay between requests defaults to 0.15s — please be respectful of
  sites you don't own, and only crawl sites you have permission to audit.
- Image checks (broken/oversized) make extra HTTP requests per unique image,
  capped at the first 300 unique images per crawl to keep things fast and polite.
- Orphan-page detection depends on the site having a `sitemap.xml` — if none
  is found, that stat shows "—" rather than a possibly-misleading zero.
- This runs a Flask **development** server, meant for local/personal use, not
  for deploying publicly as-is.

## License

© Large Fraction LLC. All rights reserved. This code is shared publicly for
portfolio/reference purposes; it is not licensed for reuse, modification, or
redistribution without permission.
