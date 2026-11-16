import csv
import gzip
import hashlib
import io
import json
import os
import re
import sqlite3
import threading
import time
import uuid
import xml.etree.ElementTree as ET
from fnmatch import fnmatchcase
from math import log
from collections import Counter, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import unquote, urljoin, urlparse
from urllib.robotparser import RobotFileParser

import requests
from bs4 import BeautifulSoup
from flask import Flask, jsonify, request, send_file, render_template

app = Flask(__name__)

CRAWLS = {}
LOCK = threading.Lock()

DEFAULT_USER_AGENT = "FreemingToad/1.0 (+site auditor; polite crawler)"
TIMEOUT = 10

# Real user-agent strings, same idea as Screaming Frog's UA switcher — lets
# you audit what a specific bot actually sees (e.g. checking for cloaking,
# or confirming a page renders the same for Googlebot as for a person).
USER_AGENT_PRESETS = {
    "freeming_toad": {
        "label": "Freeming Toad (default)",
        "value": DEFAULT_USER_AGENT,
    },
    "googlebot_desktop": {
        "label": "Googlebot (Desktop)",
        "value": "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)",
    },
    "googlebot_smartphone": {
        "label": "Googlebot (Smartphone)",
        "value": (
            "Mozilla/5.0 (Linux; Android 6.0.1; Nexus 5X Build/MMB29P) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36 "
            "(compatible; Googlebot/2.1; +http://www.google.com/bot.html)"
        ),
    },
    "bingbot": {
        "label": "Bingbot",
        "value": "Mozilla/5.0 (compatible; bingbot/2.0; +http://www.bing.com/bingbot.htm)",
    },
    "gptbot": {
        "label": "GPTBot (OpenAI)",
        "value": "Mozilla/5.0 (compatible; GPTBot/1.1; +https://openai.com/gptbot)",
    },
    "claudebot": {
        "label": "ClaudeBot (Anthropic)",
        "value": "Mozilla/5.0 (compatible; ClaudeBot/1.0; +claudebot@anthropic.com)",
    },
    "perplexitybot": {
        "label": "PerplexityBot",
        "value": "Mozilla/5.0 (compatible; PerplexityBot/1.0; +https://perplexity.ai/perplexitybot)",
    },
    "chrome_desktop": {
        "label": "Chrome (Desktop browser)",
        "value": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
    },
    "custom": {
        "label": "Custom…",
        "value": None,  # filled in from the custom_user_agent field
    },
}
MAX_CUSTOM_UA_LENGTH = 300

# Image auditing
IMAGE_SIZE_LIMIT_BYTES = 200 * 1024  # flag images heavier than this
MAX_IMAGE_CHECKS = 300  # cap unique images actually fetched per crawl, for speed/politeness
MAX_IMAGE_ISSUES = 500  # cap stored issue rows so a bad site can't blow up memory

# Redirects are followed hop by hop (not auto-followed) so every 3xx is
# recorded as its own row, the same way Screaming Frog reports them.
MAX_REDIRECT_HOPS = 10

# External link checking: each unique external URL is requested once per crawl.
MAX_EXTERNAL_CHECKS = 500
EXTERNAL_CHECK_WORKERS = 8
MAX_EXTERNAL_SOURCES = 5  # referring pages kept per external URL, for the issue detail
# Statuses that usually mean "this site blocks bots", not "this link is dead".
BOT_BLOCK_STATUSES = {401, 403, 429, 999}

# Sitemap URLs that the link crawl never reached are fetched once after the
# crawl so their indexability can be judged too (capped for politeness).
MAX_SITEMAP_ORPHAN_CHECKS = 200

# Internal link score: PageRank over the crawl's own internal link graph.
LINK_SCORE_DAMPING = 0.85
LINK_SCORE_ITERATIONS = 40

# Public suffixes made of two labels, so "shop.example.co.uk" groups with
# "example.co.uk" rather than with every ".co.uk" site. Not exhaustive.
TWO_LABEL_SUFFIXES = {
    "co.uk", "org.uk", "ac.uk", "gov.uk", "me.uk", "ltd.uk", "plc.uk",
    "com.au", "net.au", "org.au", "edu.au", "gov.au",
    "co.nz", "org.nz", "net.nz", "co.jp", "ne.jp", "or.jp",
    "com.br", "com.mx", "com.ar", "co.in", "co.za", "com.sg", "com.hk",
    "co.kr", "com.tr", "com.cn", "com.tw",
}

SIMHASH_BITS = 48  # kept under 53 bits so it's safe as a plain JS number

# --- Persistence -------------------------------------------------------
# Crawls are checkpointed to a local SQLite file as they run, so results
# survive a server restart. Each row stores the crawl's settings/metadata
# as columns (for fast listing) and the bulk per-page data as a JSON blob
# (simplest correct approach at this scale — crawls are capped at 2000 pages).

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "freeming_toad.db")
DB_LOCK = threading.Lock()
CHECKPOINT_EVERY = 10  # pages between in-progress saves


def get_db():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with DB_LOCK:
        conn = get_db()
        conn.execute("""
            CREATE TABLE IF NOT EXISTS crawls (
                id TEXT PRIMARY KEY,
                start_url TEXT,
                label TEXT,
                status TEXT,
                started_at REAL,
                finished_at REAL,
                max_pages INTEGER,
                max_depth INTEGER,
                delay REAL,
                respect_robots INTEGER,
                page_count INTEGER DEFAULT 0,
                data TEXT,
                schedule_id TEXT
            )
        """)
        # Migration-safe: add schedule_id if this db predates the schedules feature.
        try:
            conn.execute("ALTER TABLE crawls ADD COLUMN schedule_id TEXT")
        except sqlite3.OperationalError:
            pass  # column already exists

        conn.execute("""
            CREATE TABLE IF NOT EXISTS schedules (
                id TEXT PRIMARY KEY,
                url TEXT,
                label TEXT,
                max_pages INTEGER,
                max_depth INTEGER,
                delay REAL,
                respect_robots INTEGER,
                frequency_hours REAL,
                next_run_at REAL,
                last_crawl_id TEXT,
                enabled INTEGER DEFAULT 1,
                created_at REAL
            )
        """)
        # Migration-safe: schedules created before these columns existed fall
        # back to the default user-agent and no exclusions.
        for col in ("user_agent TEXT", "exclude_patterns TEXT", "url_rules TEXT"):
            try:
                conn.execute(f"ALTER TABLE schedules ADD COLUMN {col}")
            except sqlite3.OperationalError:
                pass  # column already exists

        # Any crawl still marked "running" from before a restart can no
        # longer actually be running (its background thread is gone).
        conn.execute("UPDATE crawls SET status='interrupted' WHERE status='running'")
        conn.commit()
        conn.close()


def save_crawl_to_db(crawl_id, state):
    """Insert or update the persisted row for a crawl. Called at creation,
    periodically during the crawl, and once more when it finishes."""
    payload = json.dumps({
        "pages": state["pages"],
        "image_issues": state["image_issues"],
        "sitemap_found": state.get("sitemap_found", False),
        "sitemap_total": state.get("sitemap_total", 0),
        "sitemap_orphans": state.get("sitemap_orphans", []),
        "ai_crawler_access": state.get("ai_crawler_access", []),
        "llms_txt": state.get("llms_txt", {"found": False, "size_bytes": 0, "title": None, "line_count": 0}),
        "user_agent": state.get("user_agent", DEFAULT_USER_AGENT),
        "exclude_patterns": state.get("exclude_patterns", []),
        "excluded_count": state.get("excluded_count", 0),
        "external_link_issues": state.get("external_link_issues", []),
        "external_total": state.get("external_total", 0),
        "external_checked": state.get("external_checked", 0),
        "url_rules": state.get("url_rules", empty_url_rules()),
        "sitemap_nonindexable": state.get("sitemap_nonindexable", []),
        "sitemap_checked": state.get("sitemap_checked", 0),
    })
    with DB_LOCK:
        conn = get_db()
        conn.execute("""
            INSERT INTO crawls (id, start_url, label, status, started_at, finished_at,
                                 max_pages, max_depth, delay, respect_robots, page_count, data, schedule_id)
            VALUES (:id, :start_url, :label, :status, :started_at, :finished_at,
                    :max_pages, :max_depth, :delay, :respect_robots, :page_count, :data, :schedule_id)
            ON CONFLICT(id) DO UPDATE SET
                status=excluded.status,
                finished_at=excluded.finished_at,
                page_count=excluded.page_count,
                data=excluded.data
        """, {
            "id": crawl_id,
            "start_url": state["start_url"],
            "label": state.get("label"),
            "status": state["status"],
            "started_at": state["started_at"],
            "finished_at": state.get("finished_at"),
            "max_pages": state.get("max_pages"),
            "max_depth": state["max_depth"],
            "delay": state.get("delay"),
            "respect_robots": int(state.get("respect_robots", True)),
            "page_count": len(state["pages"]),
            "data": payload,
            "schedule_id": state.get("schedule_id"),
        })
        conn.commit()
        conn.close()


def list_crawls_from_db(limit=200):
    with DB_LOCK:
        conn = get_db()
        rows = conn.execute("""
            SELECT id, start_url, label, status, started_at, finished_at, page_count, schedule_id
            FROM crawls ORDER BY started_at DESC LIMIT ?
        """, (limit,)).fetchall()
        conn.close()
    return [dict(r) for r in rows]


def load_crawl_from_db(crawl_id):
    with DB_LOCK:
        conn = get_db()
        row = conn.execute("SELECT * FROM crawls WHERE id=?", (crawl_id,)).fetchone()
        conn.close()
    if not row:
        return None
    data = json.loads(row["data"] or "{}")
    return {
        "status": row["status"],
        "pages": data.get("pages", []),
        "queued": 0,
        "start_url": row["start_url"],
        "label": row["label"],
        "max_depth": row["max_depth"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "image_issues": data.get("image_issues", []),
        "sitemap_found": data.get("sitemap_found", False),
        "sitemap_total": data.get("sitemap_total", 0),
        "sitemap_orphans": data.get("sitemap_orphans", []),
        "ai_crawler_access": data.get("ai_crawler_access", []),
        "llms_txt": data.get("llms_txt", {"found": False, "size_bytes": 0, "title": None, "line_count": 0}),
        "user_agent": data.get("user_agent", DEFAULT_USER_AGENT),
        "exclude_patterns": data.get("exclude_patterns", []),
        "excluded_count": data.get("excluded_count", 0),
        "external_link_issues": data.get("external_link_issues", []),
        "external_total": data.get("external_total", 0),
        "external_checked": data.get("external_checked", 0),
        "url_rules": data.get("url_rules", empty_url_rules()),
        "sitemap_nonindexable": data.get("sitemap_nonindexable", []),
        "sitemap_checked": data.get("sitemap_checked", 0),
        "phase": None,
        "schedule_id": row["schedule_id"],
    }


def delete_crawl_from_db(crawl_id):
    with DB_LOCK:
        conn = get_db()
        cur = conn.execute("DELETE FROM crawls WHERE id=?", (crawl_id,))
        conn.commit()
        deleted = cur.rowcount
        conn.close()
    return deleted > 0


def normalize_url(url):
    """Strip fragments, trailing slash quirks, keep query string."""
    parsed = urlparse(url)
    path = parsed.path or "/"
    return parsed._replace(fragment="", path=path).geturl()


def same_site(url_netloc, root_netloc):
    def strip_www(n):
        return n[4:] if n.startswith("www.") else n
    return strip_www(url_netloc.lower()) == strip_www(root_netloc.lower())


# Characters that only mean something in real regex syntax. If a pattern has
# none of these, we treat it as a simple wildcard (only '*' is special);
# if it has any, we treat the whole thing as regex, same as Screaming Frog's
# exclude list — lets people write either without picking a mode.
REGEX_SIGNAL_CHARS = set("()[]^$+{}\\|")


def compile_exclude_patterns(raw_patterns):
    compiled = []
    for raw in raw_patterns:
        pattern = raw.strip()
        if not pattern:
            continue
        try:
            if any(ch in REGEX_SIGNAL_CHARS for ch in pattern):
                compiled.append(re.compile(pattern))
            else:
                compiled.append(re.compile(re.escape(pattern).replace(r"\*", ".*")))
        except re.error:
            continue  # skip patterns that don't compile rather than failing the whole crawl
    return compiled


def is_excluded(url, compiled_patterns):
    return any(p.search(url) for p in compiled_patterns)


def empty_url_rules():
    return {"include_patterns": [], "strip_params": [], "strip_all_query": False, "crawl_subdomains": False}


def parse_url_rules(body):
    """Read the URL-rule fields from a crawl or schedule request body."""
    include = [l.strip() for l in (body.get("include_patterns") or "").splitlines() if l.strip()][:50]
    params = [p.strip() for p in re.split(r"[,\n]", body.get("strip_params") or "") if p.strip()][:50]
    return {
        "include_patterns": include,
        "strip_params": params,
        "strip_all_query": bool(body.get("strip_all_query", False)),
        "crawl_subdomains": bool(body.get("crawl_subdomains", False)),
    }


def registrable_domain(netloc):
    """example.com for blog.example.com; example.co.uk for shop.example.co.uk.
    IP addresses and single-label hosts are returned unchanged."""
    host = netloc.lower().rsplit("@", 1)[-1].split(":")[0]
    if re.fullmatch(r"[0-9.]+", host) or "." not in host:
        return host
    parts = host.split(".")
    if len(parts) >= 3 and ".".join(parts[-2:]) in TWO_LABEL_SUFFIXES:
        return ".".join(parts[-3:])
    return ".".join(parts[-2:])


class UrlRules:
    """Decides which discovered URLs count as internal, cleans them (query
    parameter stripping), and decides whether they're in scope to crawl."""

    def __init__(self, root_netloc, rules=None, exclude_patterns=None):
        rules = {**empty_url_rules(), **(rules or {})}
        self.root_netloc = root_netloc
        self.crawl_subdomains = rules["crawl_subdomains"]
        self.root_domain = registrable_domain(root_netloc)
        self.strip_all_query = rules["strip_all_query"]
        self.strip_params = [p.lower() for p in rules["strip_params"]]
        self.includes = compile_exclude_patterns(rules["include_patterns"])
        self.excludes = compile_exclude_patterns(exclude_patterns or [])

    def is_internal(self, netloc):
        if self.crawl_subdomains:
            return registrable_domain(netloc) == self.root_domain
        return same_site(netloc, self.root_netloc)

    def clean(self, url):
        url = normalize_url(url)
        parsed = urlparse(url)
        if not parsed.query:
            return url
        if self.strip_all_query:
            return parsed._replace(query="").geturl()
        if not self.strip_params:
            return url
        # Filter the raw "name=value" pairs so the kept ones stay byte-for-byte
        # identical (re-encoding could turn the same page into a "new" URL).
        kept = []
        for pair in parsed.query.split("&"):
            name = unquote(pair.split("=", 1)[0]).lower()
            if not any(fnmatchcase(name, pat) for pat in self.strip_params):
                kept.append(pair)
        return parsed._replace(query="&".join(kept)).geturl()

    def in_scope(self, url):
        """False if an exclude pattern matches, or include patterns exist and none match."""
        if is_excluded(url, self.excludes):
            return False
        if self.includes and not is_excluded(url, self.includes):
            return False
        return True


def compute_simhash(text, bits=SIMHASH_BITS):
    """A small, dependency-free simhash used to flag near-duplicate page content."""
    tokens = re.findall(r"[a-z0-9']+", text.lower())
    if len(tokens) < 20:
        return 0  # too little text to fingerprint meaningfully
    weights = Counter(tokens)
    v = [0] * bits
    for token, weight in weights.items():
        h = int(hashlib.md5(token.encode("utf-8")).hexdigest(), 16)
        for i in range(bits):
            v[i] += weight if (h >> i) & 1 else -weight
    fingerprint = 0
    for i in range(bits):
        if v[i] > 0:
            fingerprint |= (1 << i)
    return fingerprint


def extract_json_ld(soup):
    """Return (types_found, block_count, has_errors) from all JSON-LD script tags."""
    types_found = []
    has_errors = False
    scripts = soup.find_all("script", attrs={"type": re.compile("application/ld\\+json", re.I)})

    def collect_types(node):
        if isinstance(node, dict):
            t = node.get("@type")
            if isinstance(t, list):
                types_found.extend(str(x) for x in t)
            elif t:
                types_found.append(str(t))
            if "@graph" in node and isinstance(node["@graph"], list):
                for item in node["@graph"]:
                    collect_types(item)
        elif isinstance(node, list):
            for item in node:
                collect_types(item)

    for script in scripts:
        raw = script.string or script.get_text()
        if not raw or not raw.strip():
            continue
        try:
            parsed = json.loads(raw)
            collect_types(parsed)
        except (json.JSONDecodeError, TypeError):
            has_errors = True

    return types_found, len(scripts), has_errors


def extract_hreflang(soup):
    tags = soup.find_all("link", attrs={"rel": re.compile("alternate", re.I), "hreflang": True})
    out = []
    for tag in tags:
        href = tag.get("href")
        hreflang = tag.get("hreflang")
        if href and hreflang:
            out.append({"hreflang": hreflang.strip(), "href": href.strip()})
    html_tag = soup.find("html")
    html_lang = html_tag.get("lang").strip() if html_tag and html_tag.get("lang") else None
    return out, html_lang


def extract_seo_data(soup, is_html):
    data = {
        "title": None,
        "title_length": 0,
        "meta_description": None,
        "meta_description_length": 0,
        "h1": None,
        "h1_count": 0,
        "canonical": None,
        "canonical_count": 0,
        "robots_meta": None,
        "json_ld_count": 0,
        "json_ld_errors": False,
        "hreflang": [],
        "html_lang": None,
        "simhash": 0,
    }
    if not is_html or soup is None:
        return data

    title_tag = soup.find("title")
    if title_tag and title_tag.text.strip():
        data["title"] = title_tag.text.strip()
        data["title_length"] = len(data["title"])

    meta_desc = soup.find("meta", attrs={"name": re.compile("^description$", re.I)})
    if meta_desc and meta_desc.get("content"):
        data["meta_description"] = meta_desc["content"].strip()
        data["meta_description_length"] = len(data["meta_description"])

    h1s = soup.find_all("h1")
    data["h1_count"] = len(h1s)
    if h1s:
        data["h1"] = h1s[0].get_text(strip=True)

    canonical_tags = soup.find_all("link", attrs={"rel": re.compile("canonical", re.I)})
    data["canonical_count"] = len(canonical_tags)
    if canonical_tags and canonical_tags[0].get("href"):
        data["canonical"] = canonical_tags[0]["href"].strip()

    robots_meta = soup.find("meta", attrs={"name": re.compile("^robots$", re.I)})
    if robots_meta and robots_meta.get("content"):
        data["robots_meta"] = robots_meta["content"].strip()

    text = soup.get_text(separator=" ", strip=True)
    data["word_count"] = len(text.split())
    data["simhash"] = compute_simhash(text)

    types_found, json_ld_count, json_ld_errors = extract_json_ld(soup)
    data["json_ld_types"] = types_found
    data["json_ld_count"] = json_ld_count
    data["json_ld_errors"] = json_ld_errors

    hreflang, html_lang = extract_hreflang(soup)
    data["hreflang"] = hreflang
    data["html_lang"] = html_lang

    return data


def get_links(base_url, soup):
    links = []
    if soup is None:
        return links
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if not href or href.startswith(("mailto:", "tel:", "javascript:", "#")):
            continue
        links.append(urljoin(base_url, href))
    return links


def check_image(session, image_url, cache):
    """HEAD (falling back to a streamed GET) an image URL, cached per-crawl."""
    if image_url in cache:
        return cache[image_url]
    result = {"status": None, "size_bytes": None}
    try:
        resp = session.head(image_url, timeout=TIMEOUT, allow_redirects=True)
        if resp.status_code >= 400 or "Content-Length" not in resp.headers:
            resp = session.get(image_url, timeout=TIMEOUT, allow_redirects=True, stream=True)
            resp.close()
        result["status"] = resp.status_code
        cl = resp.headers.get("Content-Length")
        if cl is not None and cl.isdigit():
            result["size_bytes"] = int(cl)
    except requests.exceptions.RequestException:
        result["status"] = "error"
    cache[image_url] = result
    return result


def audit_images(session, base_url, soup, state):
    """Check <img> tags on a page: missing alt, broken, oversized. Returns per-page counts."""
    imgs = soup.find_all("img")
    total = len(imgs)
    missing_alt = 0
    broken = 0
    oversized = 0

    for img in imgs:
        alt = img.get("alt")
        if alt is None or not alt.strip():
            missing_alt += 1
            if len(state["image_issues"]) < MAX_IMAGE_ISSUES:
                state["image_issues"].append({
                    "page_url": base_url, "image_src": img.get("src") or "(no src attribute)",
                    "issue": "Missing alt text",
                })

        src = img.get("src")
        if not src:
            continue
        full_src = urljoin(base_url, src)
        if len(state["image_cache"]) >= MAX_IMAGE_CHECKS and full_src not in state["image_cache"]:
            continue  # cap reached; skip further network checks, alt-text check above still ran

        info = check_image(session, full_src, state["image_cache"])
        if info["status"] == "error" or (isinstance(info["status"], int) and info["status"] >= 400):
            broken += 1
            if len(state["image_issues"]) < MAX_IMAGE_ISSUES:
                state["image_issues"].append({
                    "page_url": base_url, "image_src": full_src, "issue": "Broken image",
                })
        elif info["size_bytes"] and info["size_bytes"] > IMAGE_SIZE_LIMIT_BYTES:
            oversized += 1
            if len(state["image_issues"]) < MAX_IMAGE_ISSUES:
                kb = info["size_bytes"] // 1024
                state["image_issues"].append({
                    "page_url": base_url, "image_src": full_src, "issue": f"Oversized image ({kb} KB)",
                })

    return total, missing_alt, broken, oversized


MAX_SITEMAP_FILES = 50
MAX_SITEMAP_URLS = 20000


def fetch_sitemap_urls(session, start_url, url_rules):
    """Find sitemap(s) via robots.txt or the conventional /sitemap.xml path,
    and return the set of same-site URLs they list. Used for real orphan-page
    detection: a page can only be *discovered* by a link-based crawl, so
    comparing against what the site itself claims (via its sitemap) is the
    only honest way to find pages nothing links to."""
    root_parsed = urlparse(start_url)
    base = f"{root_parsed.scheme}://{root_parsed.netloc}"

    sitemap_candidates = []
    try:
        robots_resp = session.get(f"{base}/robots.txt", timeout=TIMEOUT)
        if robots_resp.ok:
            for line in robots_resp.text.splitlines():
                if line.strip().lower().startswith("sitemap:"):
                    sitemap_candidates.append(line.split(":", 1)[1].strip())
    except requests.exceptions.RequestException:
        pass
    if not sitemap_candidates:
        sitemap_candidates.append(f"{base}/sitemap.xml")

    found_urls = set()
    to_fetch = list(sitemap_candidates)
    fetched = set()

    while to_fetch and len(fetched) < MAX_SITEMAP_FILES and len(found_urls) < MAX_SITEMAP_URLS:
        sitemap_url = to_fetch.pop()
        if sitemap_url in fetched:
            continue
        fetched.add(sitemap_url)
        try:
            resp = session.get(sitemap_url, timeout=TIMEOUT)
            if not resp.ok:
                continue
            content = resp.content
            # A sitemap.xml.gz file is gzipped on disk (separate from HTTP
            # Content-Encoding, which requests already undoes), so check the
            # gzip magic bytes and decompress it ourselves.
            if content[:2] == b"\x1f\x8b":
                try:
                    content = gzip.decompress(content)
                except (OSError, EOFError):
                    continue
            text = content.decode("utf-8", errors="ignore")
            if "<urlset" not in text and "<sitemapindex" not in text:
                continue
            root = ET.fromstring(content)
            tag = root.tag.lower()
            # namespace-agnostic: strip "{...}" prefix
            local_tag = tag.split("}")[-1]
            if local_tag == "sitemapindex":
                for loc in root.iter():
                    if loc.tag.split("}")[-1] == "loc" and loc.text:
                        to_fetch.append(loc.text.strip())
            elif local_tag == "urlset":
                for loc in root.iter():
                    if loc.tag.split("}")[-1] == "loc" and loc.text:
                        url_norm = url_rules.clean(loc.text.strip())
                        if url_rules.is_internal(urlparse(url_norm).netloc):
                            found_urls.add(url_norm)
        except (requests.exceptions.RequestException, ET.ParseError):
            continue

    return found_urls, bool(fetched)


# Well-known AI crawler user-agents worth checking robots.txt access for.
# Grouped loosely by company for readability; not exhaustive, but covers the
# crawlers people most commonly ask about.
AI_CRAWLERS = [
    "GPTBot", "ChatGPT-User", "OAI-SearchBot",       # OpenAI
    "ClaudeBot", "Claude-Web", "anthropic-ai",        # Anthropic
    "PerplexityBot", "Perplexity-User",               # Perplexity
    "Google-Extended",                                 # Google (Gemini/Bard training)
    "CCBot",                                           # Common Crawl (widely used to train LLMs)
    "Bytespider",                                      # ByteDance
    "Amazonbot",                                       # Amazon
    "Applebot-Extended",                               # Apple
    "cohere-ai", "cohere-training-data-crawler",       # Cohere
    "Diffbot",
    "FacebookBot", "Meta-ExternalAgent",              # Meta
    "Timpibot",
    "Webzio-Extended",
]


def parse_robots_groups(text):
    """Parse robots.txt into user-agent groups. Consecutive User-agent lines
    with no rules between them belong to the same group (per the spec)."""
    groups = []
    current = None
    for raw_line in text.splitlines():
        line = raw_line.split("#", 1)[0].strip()
        if not line or ":" not in line:
            continue
        field, _, value = line.partition(":")
        field = field.strip().lower()
        value = value.strip()
        if field == "user-agent":
            if current is None or current["disallows"] or current["allows"]:
                current = {"user_agents": [value], "disallows": [], "allows": []}
                groups.append(current)
            else:
                current["user_agents"].append(value)
        elif field == "disallow" and current is not None:
            current["disallows"].append(value)
        elif field == "allow" and current is not None:
            current["allows"].append(value)
    return groups


def check_ai_crawler_access(robots_text):
    """For each known AI crawler, report whether robots.txt fully blocks it,
    partially restricts it, or allows it (including falling back to the
    wildcard '*' group, same as a real crawler would)."""
    if not robots_text.strip():
        return [{"bot": bot, "status": "allowed", "via_wildcard": False} for bot in AI_CRAWLERS]

    groups = parse_robots_groups(robots_text)
    wildcard_group = next((g for g in groups if "*" in g["user_agents"]), None)

    results = []
    for bot in AI_CRAWLERS:
        matching = next(
            (g for g in groups if any(ua.lower() == bot.lower() for ua in g["user_agents"])),
            None,
        )
        group = matching or wildcard_group
        if group is None:
            results.append({"bot": bot, "status": "allowed", "via_wildcard": False})
            continue
        disallows = [d for d in group["disallows"] if d != ""]
        if "/" in disallows:
            status = "blocked"
        elif disallows:
            status = "partial"
        else:
            status = "allowed"
        results.append({"bot": bot, "status": status, "via_wildcard": matching is None and group is wildcard_group})
    return results


def fetch_robots_text(session, start_url):
    parsed = urlparse(start_url)
    base = f"{parsed.scheme}://{parsed.netloc}"
    try:
        resp = session.get(f"{base}/robots.txt", timeout=TIMEOUT)
        if resp.ok:
            return resp.text
    except requests.exceptions.RequestException:
        pass
    return ""


def fetch_llms_txt(session, start_url):
    parsed = urlparse(start_url)
    base = f"{parsed.scheme}://{parsed.netloc}"
    try:
        resp = session.get(f"{base}/llms.txt", timeout=TIMEOUT)
        if resp.ok and resp.text.strip():
            lines = resp.text.strip().splitlines()
            title = lines[0].lstrip("#").strip() if lines else None
            return {"found": True, "size_bytes": len(resp.content), "title": title, "line_count": len(lines)}
    except requests.exceptions.RequestException:
        pass
    return {"found": False, "size_bytes": 0, "title": None, "line_count": 0}


def fetch_with_redirects(session, url):
    """GET a URL without auto-following redirects. If it redirects, walk the
    chain hop by hop so chains and loops can be reported. Returns
    (response, chain, loop). chain lists every hop as {"url", "status"},
    starting with the requested URL; it has one entry when there's no redirect."""
    resp = session.get(url, timeout=TIMEOUT, allow_redirects=False)
    chain = [{"url": url, "status": resp.status_code}]
    loop = False
    if not resp.is_redirect:
        return resp, chain, loop

    seen = {normalize_url(url)}
    current = resp
    while current.is_redirect and len(chain) <= MAX_REDIRECT_HOPS:
        next_url = urljoin(current.url, current.headers.get("Location", ""))
        if normalize_url(next_url) in seen:
            loop = True
            chain.append({"url": next_url, "status": "loop"})
            break
        seen.add(normalize_url(next_url))
        try:
            # stream=True: only status and headers are needed for the hop
            current = session.get(next_url, timeout=TIMEOUT, allow_redirects=False, stream=True)
            current.close()
            chain.append({"url": next_url, "status": current.status_code})
        except requests.exceptions.RequestException:
            chain.append({"url": next_url, "status": "error"})
            break
    return resp, chain, loop


ROBOTS_DIRECTIVES = {
    "all", "noindex", "nofollow", "none", "noarchive", "nosnippet", "notranslate",
    "noimageindex", "max-snippet", "max-image-preview", "max-video-preview",
    "unavailable_after", "indexifembedded", "index", "follow",
}


def robots_directives(value, user_agent):
    """Turn a meta robots / X-Robots-Tag value into a set of directives that
    apply to the crawl's user-agent. Handles bot-scoped values such as
    "googlebot: noindex" (applied only if that bot name is in the user-agent)."""
    found = set()
    if not value:
        return found
    ua = (user_agent or "").lower()
    scope = None
    for part in value.split(","):
        part = part.strip().lower()
        m = re.match(r"^([a-z0-9_.-]+)\s*:\s*(.*)$", part)
        if m and m.group(1) not in ROBOTS_DIRECTIVES:
            scope, part = m.group(1), m.group(2).strip()
        if scope is not None and scope not in ua:
            continue
        token = part.split(":", 1)[0].strip()
        if token:
            found.add(token)
    return found


def compute_indexability(page, user_agent):
    """Return (indexable, reason). indexable is None for non-HTML resources,
    which Freeming Toad doesn't judge."""
    status = page.get("status")
    if status == "blocked":
        return False, "Blocked by robots.txt"
    if status == "error":
        return False, "Request failed"
    if isinstance(status, int):
        if 300 <= status < 400:
            return False, "Redirected"
        if 400 <= status < 500:
            return False, "Client error"
        if status >= 500:
            return False, "Server error"
    if not page.get("is_html"):
        return None, "Non-HTML"

    meta = robots_directives(page.get("robots_meta"), user_agent)
    header = robots_directives(page.get("x_robots_tag"), user_agent)
    if "noindex" in meta or "none" in meta:
        return False, "noindex (meta robots)"
    if "noindex" in header or "none" in header:
        return False, "noindex (X-Robots-Tag)"

    if page.get("canonical"):
        try:
            target = normalize_url(urljoin(page["url"], page["canonical"]))
            if target != normalize_url(page["url"]):
                return False, "Canonicalized"
        except ValueError:
            pass
    return True, "Indexable"


def check_external_url(url, user_agent):
    """HEAD an external URL, falling back to a streamed GET when HEAD is
    refused or errors (plenty of servers mishandle HEAD). Uses plain requests
    calls, not a shared Session, because this runs across threads."""
    headers = {"User-Agent": user_agent}
    try:
        resp = requests.head(url, headers=headers, timeout=TIMEOUT, allow_redirects=True)
        if resp.status_code >= 400:
            resp = requests.get(url, headers=headers, timeout=TIMEOUT, allow_redirects=True, stream=True)
            resp.close()
        return resp.status_code
    except requests.exceptions.RequestException:
        return "error"


def check_external_links(state, user_agent):
    external = state["external_links"]
    urls = list(external.keys())[:MAX_EXTERNAL_CHECKS]
    state["external_total"] = len(external)
    state["external_checked"] = 0
    issues = []

    def work(url):
        return url, check_external_url(url, user_agent)

    with ThreadPoolExecutor(max_workers=EXTERNAL_CHECK_WORKERS) as pool:
        for url, status in pool.map(work, urls):
            state["external_checked"] += 1
            if status == "error" or (isinstance(status, int) and status >= 400):
                sources = sorted(external[url])
                blocked = isinstance(status, int) and status in BOT_BLOCK_STATUSES
                issues.append({
                    "link_url": url,
                    "status": status,
                    "issue": "External link blocked crawler" if blocked else "Broken external link",
                    "found_on": sources[:MAX_EXTERNAL_SOURCES],
                    "found_on_count": len(sources),
                })
    state["external_link_issues"] = issues


def check_sitemap_url(session, url, user_agent, robots_parser):
    """Fetch one sitemap URL the link crawl never reached and judge its
    indexability the same way crawled pages are judged."""
    page = {"url": url, "status": None, "is_html": False, "robots_meta": None,
            "x_robots_tag": None, "canonical": None}
    if robots_parser is not None:
        try:
            if not robots_parser.can_fetch(user_agent, url):
                page["status"] = "blocked"
                return page
        except Exception:
            pass
    try:
        resp, _chain, _loop = fetch_with_redirects(session, url)
    except requests.exceptions.RequestException:
        page["status"] = "error"
        return page
    page["status"] = resp.status_code
    page["x_robots_tag"] = resp.headers.get("X-Robots-Tag")
    if resp.is_redirect:
        page["redirect_url"] = urljoin(url, resp.headers.get("Location", ""))
    elif "text/html" in resp.headers.get("Content-Type", ""):
        page["is_html"] = True
        soup = BeautifulSoup(resp.text, "html.parser")
        robots_meta = soup.find("meta", attrs={"name": re.compile("^robots$", re.I)})
        if robots_meta and robots_meta.get("content"):
            page["robots_meta"] = robots_meta["content"].strip()
        canonical = soup.find("link", attrs={"rel": re.compile("canonical", re.I)})
        if canonical and canonical.get("href"):
            page["canonical"] = canonical["href"].strip()
    return page


def find_nonindexable_sitemap_urls(state, session, sitemap_urls, url_rules, user_agent, robots_parser):
    """Sitemaps should list only indexable, 200-status URLs. Report every
    sitemap URL that redirects, errors, is noindex, canonicalizes elsewhere
    or is blocked. Crawled pages are judged from the crawl; sitemap-only
    (orphan) URLs are fetched once, skipping any the URL rules exclude."""
    results = []
    crawled = {p["url"]: p for p in state["pages"]}
    for url in sorted(sitemap_urls & crawled.keys()):
        p = crawled[url]
        if p.get("indexable") is False:
            results.append({"url": url, "status": p.get("status"),
                            "reason": p.get("indexability_reason"), "linked": True})

    orphans = [u for u in sorted(sitemap_urls - crawled.keys()) if url_rules.in_scope(u)]
    to_check = orphans[:MAX_SITEMAP_ORPHAN_CHECKS]
    state["sitemap_to_check"] = len(to_check)
    state["sitemap_checked"] = 0
    for url in to_check:
        if state["stop"]:
            break
        page = check_sitemap_url(session, url, user_agent, robots_parser)
        state["sitemap_checked"] += 1
        indexable, reason = compute_indexability(page, user_agent)
        if indexable is False:
            results.append({"url": url, "status": page["status"], "reason": reason, "linked": False})
    state["sitemap_nonindexable"] = results


def compute_link_scores(pages, incoming_links):
    """PageRank over the internal links between crawled URLs, scaled 0-100
    on a log scale (as Screaming Frog does), so the spread between strong and
    weak pages is readable. Redirects pass their score to their target."""
    nodes = [p["url"] for p in pages]
    if not nodes:
        return {}
    node_set = set(nodes)
    outlinks = defaultdict(set)  # only ever holds non-empty sets: read with .get()
    for target, sources in incoming_links.items():
        if target in node_set:
            for src in sources:
                if src in node_set and src != target:
                    outlinks[src].add(target)

    n = len(nodes)
    rank = {u: 1.0 / n for u in nodes}
    d = LINK_SCORE_DAMPING
    for _ in range(LINK_SCORE_ITERATIONS):
        dangling = sum(rank[u] for u in nodes if not outlinks.get(u))
        new = {u: (1 - d) / n + d * dangling / n for u in nodes}
        for src, targets in outlinks.items():
            share = d * rank[src] / len(targets)
            for t in targets:
                new[t] += share
        rank = new

    lo, hi = min(rank.values()), max(rank.values())
    if hi - lo < 1e-12:
        return {u: 100 for u in nodes}
    span = log(hi) - log(lo)
    return {u: round(100 * (log(r) - log(lo)) / span) for u, r in rank.items()}


def crawl_worker(crawl_id, start_url, max_pages, max_depth, respect_robots, delay,
                  user_agent=DEFAULT_USER_AGENT, exclude_patterns=None, url_rules=None):
    state = CRAWLS[crawl_id]
    root_parsed = urlparse(start_url)
    root_netloc = root_parsed.netloc
    rules = UrlRules(root_netloc, url_rules, exclude_patterns)

    session = requests.Session()
    session.headers.update({"User-Agent": user_agent})

    robots_parser = None
    if respect_robots:
        try:
            robots_url = f"{root_parsed.scheme}://{root_netloc}/robots.txt"
            robots_parser = RobotFileParser()
            robots_parser.set_url(robots_url)
            # Fetch via our own session (not .read()) so the robots.txt check
            # itself is made with the chosen user-agent — some sites serve
            # different robots.txt content to different bots.
            resp = session.get(robots_url, timeout=TIMEOUT)
            if resp.ok:
                robots_parser.parse(resp.text.splitlines())
            else:
                robots_parser.allow_all = True
        except Exception:
            robots_parser = None

    queue = deque()
    # The start URL is always crawled, even if include rules wouldn't match it.
    queue.append((rules.clean(start_url), 0, None))
    visited = set()
    visited.add(rules.clean(start_url))

    sitemap_urls, sitemap_found = fetch_sitemap_urls(session, start_url, rules)
    state["sitemap_found"] = sitemap_found
    state["sitemap_total"] = len(sitemap_urls)

    robots_text = fetch_robots_text(session, start_url)
    state["ai_crawler_access"] = check_ai_crawler_access(robots_text)
    state["llms_txt"] = fetch_llms_txt(session, start_url)

    empty_page_defaults = {
        "title": None, "title_length": 0, "meta_description": None,
        "meta_description_length": 0, "h1": None, "h1_count": 0,
        "canonical": None, "canonical_count": 0, "robots_meta": None, "word_count": 0,
        "json_ld_types": [], "json_ld_count": 0, "json_ld_errors": False,
        "hreflang": [], "html_lang": None, "simhash": 0,
        "images_total": 0, "images_missing_alt": 0, "images_broken": 0, "images_oversized": 0,
        "incoming_links_count": 0,
        "x_robots_tag": None, "redirect_chain": [], "redirect_hops": 0,
        "redirect_loop": False, "final_url": None, "final_status": None,
        "indexable": None, "indexability_reason": None,
    }

    while queue and len(state["pages"]) < max_pages and not state["stop"]:
        url, depth, referrer = queue.popleft()

        if robots_parser is not None:
            try:
                if not robots_parser.can_fetch(user_agent, url):
                    state["pages"].append({
                        "url": url, "status": "blocked", "status_text": "Blocked by robots.txt",
                        "response_time_ms": 0, "content_type": None, "size_bytes": 0,
                        "internal_links_count": 0, "external_links_count": 0,
                        "depth": depth, "referrer": referrer, "is_html": False,
                        "redirect_url": None, **empty_page_defaults,
                    })
                    state["pages"][-1]["indexable"], state["pages"][-1]["indexability_reason"] = \
                        compute_indexability(state["pages"][-1], user_agent)
                    continue
            except Exception:
                pass

        start = time.time()
        page = {
            "url": url, "status": None, "status_text": "", "response_time_ms": 0,
            "content_type": None, "size_bytes": 0,
            "internal_links_count": 0, "external_links_count": 0, "depth": depth,
            "referrer": referrer, "is_html": False, "redirect_url": None,
            **empty_page_defaults,
        }
        try:
            resp, chain, loop = fetch_with_redirects(session, url)
            elapsed_ms = int((time.time() - start) * 1000)
            page["response_time_ms"] = elapsed_ms
            page["status"] = resp.status_code
            page["status_text"] = resp.reason or ""
            page["content_type"] = resp.headers.get("Content-Type", "").split(";")[0]
            page["size_bytes"] = len(resp.content)
            page["x_robots_tag"] = resp.headers.get("X-Robots-Tag")

            if resp.is_redirect:
                # Record the redirect as its own row (not the destination's
                # content) and queue the target so it's crawled under its own URL.
                target = chain[1]["url"]
                page["redirect_url"] = target
                page["redirect_chain"] = chain
                page["redirect_hops"] = len(chain) - 1
                page["redirect_loop"] = loop
                page["final_url"] = chain[-1]["url"]
                page["final_status"] = chain[-1]["status"]

                target_norm = rules.clean(target)
                target_parsed = urlparse(target_norm)
                if target_parsed.scheme in ("http", "https") and rules.is_internal(target_parsed.netloc):
                    state["incoming_links"][target_norm].add(url)
                    if not rules.in_scope(target_norm):
                        state["excluded_count"] = state.get("excluded_count", 0) + 1
                    elif target_norm not in visited and len(visited) < max_pages * 3:
                        # Same depth: following a redirect isn't a click deeper.
                        visited.add(target_norm)
                        queue.append((target_norm, depth, url))

            is_html = "text/html" in page["content_type"] and not resp.is_redirect
            page["is_html"] = is_html

            soup = None
            if is_html:
                soup = BeautifulSoup(resp.text, "html.parser")
                seo = extract_seo_data(soup, is_html)
                page.update(seo)

                total, missing_alt, broken, oversized = audit_images(session, resp.url, soup, state)
                page["images_total"] = total
                page["images_missing_alt"] = missing_alt
                page["images_broken"] = broken
                page["images_oversized"] = oversized

                links = get_links(resp.url, soup)
                internal, external = 0, 0
                for link in links:
                    link_parsed = urlparse(link)
                    if link_parsed.scheme not in ("http", "https"):
                        continue
                    if rules.is_internal(link_parsed.netloc):
                        link_norm = rules.clean(link)
                        internal += 1
                        state["incoming_links"][link_norm].add(url)
                        if not rules.in_scope(link_norm):
                            state["excluded_count"] = state.get("excluded_count", 0) + 1
                        elif (
                            link_norm not in visited
                            and depth + 1 <= max_depth
                            and len(visited) < max_pages * 3
                        ):
                            visited.add(link_norm)
                            queue.append((link_norm, depth + 1, url))
                    else:
                        link_norm = normalize_url(link)
                        external += 1
                        ext = state["external_links"]
                        if link_norm in ext or len(ext) < MAX_EXTERNAL_CHECKS:
                            ext[link_norm].add(url)
                page["internal_links_count"] = internal
                page["external_links_count"] = external

        except requests.exceptions.RequestException as e:
            page["status"] = "error"
            page["status_text"] = str(e)[:200]
            page["response_time_ms"] = int((time.time() - start) * 1000)

        page["indexable"], page["indexability_reason"] = compute_indexability(page, user_agent)
        state["pages"].append(page)
        state["queued"] = len(queue)
        if len(state["pages"]) % CHECKPOINT_EVERY == 0:
            save_crawl_to_db(crawl_id, state)
        if delay > 0:
            time.sleep(delay)

    # Fill in incoming-link counts and link scores now that the whole graph has been discovered.
    scores = compute_link_scores(state["pages"], state["incoming_links"])
    for page in state["pages"]:
        page["incoming_links_count"] = len(state["incoming_links"].get(page["url"], set()))
        page["link_score"] = scores.get(page["url"])

    crawled_urls = {p["url"] for p in state["pages"]}
    # URLs the URL rules keep out of scope aren't orphans: the crawl was told to skip them.
    state["sitemap_orphans"] = sorted(u for u in sitemap_urls - crawled_urls if rules.in_scope(u))[:500]

    if sitemap_urls and not state["stop"]:
        state["phase"] = "sitemap"
        save_crawl_to_db(crawl_id, state)
        find_nonindexable_sitemap_urls(state, session, sitemap_urls, rules, user_agent, robots_parser)

    if state["external_links"] and not state["stop"]:
        state["phase"] = "external"
        save_crawl_to_db(crawl_id, state)
        check_external_links(state, user_agent)
    state["phase"] = None

    state["status"] = "done"
    state["queued"] = 0
    state["finished_at"] = time.time()
    save_crawl_to_db(crawl_id, state)


def launch_crawl(url, max_pages, max_depth, respect_robots, delay, label=None, schedule_id=None,
                  user_agent=None, exclude_patterns=None, url_rules=None):
    """Create the in-memory + persisted state for a new crawl and start its
    background thread. Shared by the manual /api/crawl endpoint and the
    scheduler, so scheduled runs behave identically to manual ones."""
    user_agent = user_agent or DEFAULT_USER_AGENT
    exclude_patterns = exclude_patterns or []
    url_rules = {**empty_url_rules(), **(url_rules or {})}
    crawl_id = uuid.uuid4().hex[:12]
    with LOCK:
        CRAWLS[crawl_id] = {
            "status": "running",
            "pages": [],
            "queued": 0,
            "stop": False,
            "start_url": url,
            "label": label,
            "max_pages": max_pages,
            "max_depth": max_depth,
            "delay": delay,
            "respect_robots": respect_robots,
            "user_agent": user_agent,
            "exclude_patterns": exclude_patterns,
            "url_rules": url_rules,
            "excluded_count": 0,
            "sitemap_nonindexable": [],
            "sitemap_checked": 0,
            "sitemap_to_check": 0,
            "started_at": time.time(),
            "finished_at": None,
            "incoming_links": defaultdict(set),
            "image_cache": {},
            "image_issues": [],
            "external_links": defaultdict(set),
            "external_link_issues": [],
            "external_total": 0,
            "external_checked": 0,
            "phase": None,
            "sitemap_found": False,
            "sitemap_total": 0,
            "sitemap_orphans": [],
            "ai_crawler_access": [],
            "llms_txt": {"found": False, "size_bytes": 0, "title": None, "line_count": 0},
            "schedule_id": schedule_id,
        }
    save_crawl_to_db(crawl_id, CRAWLS[crawl_id])

    thread = threading.Thread(
        target=crawl_worker,
        args=(crawl_id, url, max_pages, max_depth, respect_robots, delay, user_agent, exclude_patterns, url_rules),
        daemon=True,
    )
    thread.start()
    return crawl_id


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/user-agents")
def list_user_agents():
    return jsonify({
        "presets": {key: val["label"] for key, val in USER_AGENT_PRESETS.items()},
        "default": "freeming_toad",
    })


def resolve_user_agent(body):
    preset_key = body.get("user_agent_preset") or "freeming_toad"
    preset = USER_AGENT_PRESETS.get(preset_key)
    if preset is None:
        return DEFAULT_USER_AGENT
    if preset_key == "custom":
        custom = (body.get("custom_user_agent") or "").strip()
        return custom[:MAX_CUSTOM_UA_LENGTH] if custom else DEFAULT_USER_AGENT
    return preset["value"]


@app.route("/api/crawl", methods=["POST"])
def start_crawl():
    body = request.get_json(force=True)
    url = body.get("url", "").strip()
    if not url:
        return jsonify({"error": "URL is required"}), 400
    if not url.startswith(("http://", "https://")):
        url = "https://" + url

    label = (body.get("label") or "").strip()[:200] or None
    max_pages = int(body.get("max_pages", 100))
    max_depth = int(body.get("max_depth", 3))
    respect_robots = bool(body.get("respect_robots", True))
    delay = float(body.get("delay", 0.15))
    user_agent = resolve_user_agent(body)
    exclude_patterns = [
        line.strip() for line in (body.get("exclude_patterns") or "").splitlines() if line.strip()
    ][:50]  # cap pattern count, just as a sanity bound

    max_pages = max(1, min(max_pages, 2000))
    max_depth = max(0, min(max_depth, 10))
    delay = max(0.0, min(delay, 3.0))

    crawl_id = launch_crawl(
        url, max_pages, max_depth, respect_robots, delay,
        label=label, user_agent=user_agent, exclude_patterns=exclude_patterns,
        url_rules=parse_url_rules(body),
    )
    return jsonify({"crawl_id": crawl_id, "max_depth": max_depth})


def is_broken_status(status):
    return status == "error" or (isinstance(status, int) and status >= 400)


REPORT_SLOW_MS = 1000
REPORT_LARGE_BYTES = 2 * 1024 * 1024


def build_client_report(crawl):
    """Bucket every issue we can detect server-side into High/Medium/Low
    priority, for the client-facing report. Deliberately a bit less
    exhaustive than the in-app Issues tab (which runs client-side JS) —
    this covers the checks that matter most for a client conversation."""
    pages = crawl["pages"]
    high, medium, low = [], [], []

    title_counts = Counter(p["title"] for p in pages if p.get("title"))
    meta_counts = Counter(p["meta_description"] for p in pages if p.get("meta_description"))

    for p in pages:
        url = p["url"]
        if is_broken_status(p.get("status")):
            high.append({"issue": "Broken page", "url": url, "detail": str(p.get("status"))})
            continue
        if p.get("redirect_loop"):
            high.append({"issue": "Redirect loop", "url": url, "detail": " -> ".join(h["url"] for h in p["redirect_chain"])})
        elif p.get("redirect_hops", 0) > 1:
            medium.append({"issue": "Redirect chain", "url": url, "detail": f"{p['redirect_hops']} hops to {p.get('final_url')}"})
        elif p.get("redirect_url"):
            low.append({"issue": f"Internal redirect ({p.get('status')})", "url": url, "detail": f"to {p['redirect_url']}"})
        if p.get("redirect_url") and is_broken_status(p.get("final_status")) and not p.get("redirect_loop"):
            high.append({"issue": "Redirect to broken page", "url": url, "detail": f"{p.get('final_url')} ({p.get('final_status')})"})

        if not p.get("is_html"):
            continue

        reason = p.get("indexability_reason") or ""
        if reason.startswith("noindex"):
            low.append({"issue": "Noindex page (confirm intentional)", "url": url, "detail": reason})

        if not p.get("title"):
            high.append({"issue": "Missing title", "url": url, "detail": ""})
        elif title_counts.get(p["title"], 0) > 1:
            medium.append({"issue": "Duplicate title", "url": url, "detail": p["title"]})

        if not p.get("meta_description"):
            medium.append({"issue": "Missing meta description", "url": url, "detail": ""})
        elif meta_counts.get(p["meta_description"], 0) > 1:
            medium.append({"issue": "Duplicate meta description", "url": url, "detail": ""})

        if p.get("h1_count", 0) == 0:
            medium.append({"issue": "Missing H1", "url": url, "detail": ""})
        elif p.get("h1_count", 0) > 1:
            low.append({"issue": "Multiple H1s", "url": url, "detail": f"{p['h1_count']} found"})

        if p.get("canonical_count", 0) > 1:
            medium.append({"issue": "Multiple canonical tags", "url": url, "detail": f"{p['canonical_count']} found"})
        elif not p.get("canonical"):
            low.append({"issue": "Missing canonical tag", "url": url, "detail": ""})
        else:
            try:
                resolved = urljoin(url, p["canonical"])
                if not same_site(urlparse(resolved).netloc, urlparse(url).netloc):
                    high.append({"issue": "Cross-domain canonical", "url": url, "detail": f"points to {resolved}"})
            except Exception:
                pass

        if p.get("images_missing_alt"):
            low.append({
                "issue": "Images missing alt text", "url": url,
                "detail": f"{p['images_missing_alt']} of {p.get('images_total')}",
            })
        if p.get("images_broken"):
            medium.append({"issue": "Broken images", "url": url, "detail": f"{p['images_broken']} found"})

        if not p.get("json_ld_count"):
            low.append({"issue": "Missing JSON-LD structured data", "url": url, "detail": ""})

        if p.get("response_time_ms", 0) > REPORT_SLOW_MS:
            low.append({"issue": "Slow page", "url": url, "detail": f"{p['response_time_ms']} ms"})
        if p.get("size_bytes", 0) > REPORT_LARGE_BYTES:
            low.append({"issue": "Large page size", "url": url, "detail": f"{p['size_bytes'] / 1024 / 1024:.1f} MB"})

    for orphan_url in crawl.get("sitemap_orphans", []):
        medium.append({"issue": "Orphan page (in sitemap, not linked)", "url": orphan_url, "detail": ""})

    for item in crawl.get("sitemap_nonindexable", []):
        where = "" if item.get("linked") else " (not linked internally)"
        medium.append({
            "issue": "Non-indexable URL in sitemap", "url": item["url"],
            "detail": f"{item.get('reason')}{where}",
        })

    for ext in crawl.get("external_link_issues", []):
        if ext["issue"] == "Broken external link":
            medium.append({
                "issue": "Broken external link", "url": ext["found_on"][0] if ext["found_on"] else "",
                "detail": f"{ext['link_url']} ({ext['status']}), on {ext['found_on_count']} page(s)",
            })

    blocked_bots = [b["bot"] for b in crawl.get("ai_crawler_access", []) if b["status"] == "blocked"]
    if blocked_bots:
        low.append({
            "issue": "AI crawlers blocked via robots.txt", "url": "(site-wide)",
            "detail": ", ".join(blocked_bots),
        })

    return {"high": high, "medium": medium, "low": low}


# Fields worth surfacing when comparing two crawls of the same site over time.
DIFF_FIELDS = [
    "status", "title", "meta_description", "h1_count", "word_count",
    "json_ld_count", "images_missing_alt", "canonical", "size_bytes",
]


def compute_diff(crawl_a, crawl_b):
    a_pages = {p["url"]: p for p in crawl_a["pages"]}
    b_pages = {p["url"]: p for p in crawl_b["pages"]}
    a_urls, b_urls = set(a_pages), set(b_pages)

    added = sorted(b_urls - a_urls)
    removed = sorted(a_urls - b_urls)
    common = sorted(a_urls & b_urls)

    changed = []
    newly_broken = []
    newly_fixed = []
    for url in common:
        pa, pb = a_pages[url], b_pages[url]
        field_changes = {}
        for field in DIFF_FIELDS:
            va, vb = pa.get(field), pb.get(field)
            if va != vb:
                field_changes[field] = {"before": va, "after": vb}

        was_broken, now_broken = is_broken_status(pa.get("status")), is_broken_status(pb.get("status"))
        if was_broken and not now_broken:
            newly_fixed.append(url)
        elif not was_broken and now_broken:
            newly_broken.append(url)

        if field_changes:
            changed.append({"url": url, "changes": field_changes})

    broken_before = sum(1 for p in crawl_a["pages"] if is_broken_status(p.get("status")))
    broken_after = sum(1 for p in crawl_b["pages"] if is_broken_status(p.get("status")))

    return {
        "added": added,
        "removed": removed,
        "changed": changed,
        "newly_broken": newly_broken,
        "newly_fixed": newly_fixed,
        "summary": {
            "total_before": len(crawl_a["pages"]),
            "total_after": len(crawl_b["pages"]),
            "added_count": len(added),
            "removed_count": len(removed),
            "changed_count": len(changed),
            "broken_before": broken_before,
            "broken_after": broken_after,
            "newly_broken_count": len(newly_broken),
            "newly_fixed_count": len(newly_fixed),
        },
    }


SCHEDULER_POLL_SECONDS = 30
MIN_FREQUENCY_HOURS = 1
MAX_FREQUENCY_HOURS = 24 * 30  # 30 days


def schedule_crawl_kwargs(row):
    """user_agent / exclude_patterns stored on a schedule row (NULL for
    schedules created before those columns existed)."""
    keys = row.keys()
    ua = row["user_agent"] if "user_agent" in keys else None
    raw = row["exclude_patterns"] if "exclude_patterns" in keys else None
    try:
        patterns = json.loads(raw) if raw else []
    except (json.JSONDecodeError, TypeError):
        patterns = []
    raw_rules = row["url_rules"] if "url_rules" in keys else None
    try:
        rules = json.loads(raw_rules) if raw_rules else empty_url_rules()
    except (json.JSONDecodeError, TypeError):
        rules = empty_url_rules()
    return {"user_agent": ua or DEFAULT_USER_AGENT, "exclude_patterns": patterns, "url_rules": rules}


def run_due_schedules():
    now = time.time()
    with DB_LOCK:
        conn = get_db()
        due = conn.execute(
            "SELECT * FROM schedules WHERE enabled=1 AND next_run_at<=?", (now,)
        ).fetchall()
        conn.close()
    for row in due:
        try:
            crawl_id = launch_crawl(
                row["url"], row["max_pages"], row["max_depth"],
                bool(row["respect_robots"]), row["delay"],
                label=row["label"], schedule_id=row["id"],
                **schedule_crawl_kwargs(row),
            )
        except Exception:
            continue
        with DB_LOCK:
            conn = get_db()
            conn.execute(
                "UPDATE schedules SET next_run_at=?, last_crawl_id=? WHERE id=?",
                (time.time() + row["frequency_hours"] * 3600, crawl_id, row["id"]),
            )
            conn.commit()
            conn.close()


def scheduler_loop():
    while True:
        time.sleep(SCHEDULER_POLL_SECONDS)
        try:
            run_due_schedules()
        except Exception:
            pass  # a bad schedule shouldn't take down the whole loop


def get_crawl_state(crawl_id):
    """Fetch a crawl's full state, checking the in-memory cache (for active/
    recent crawls) before falling back to the database."""
    state = CRAWLS.get(crawl_id)
    if state:
        return state
    return load_crawl_from_db(crawl_id)


@app.route("/api/status/<crawl_id>")
def crawl_status(crawl_id):
    state = get_crawl_state(crawl_id)
    if not state:
        return jsonify({"error": "Unknown crawl_id"}), 404
    return jsonify({
        "status": state["status"],
        "pages": state["pages"],
        "queued": state["queued"],
        "start_url": state["start_url"],
        "label": state.get("label"),
        "max_depth": state["max_depth"],
        "image_issues": state["image_issues"],
        "sitemap_found": state["sitemap_found"],
        "sitemap_total": state["sitemap_total"],
        "sitemap_orphans": state["sitemap_orphans"],
        "ai_crawler_access": state.get("ai_crawler_access", []),
        "llms_txt": state.get("llms_txt", {"found": False, "size_bytes": 0, "title": None, "line_count": 0}),
        "user_agent": state.get("user_agent", DEFAULT_USER_AGENT),
        "exclude_patterns": state.get("exclude_patterns", []),
        "excluded_count": state.get("excluded_count", 0),
        "external_link_issues": state.get("external_link_issues", []),
        "external_total": state.get("external_total", 0),
        "external_checked": state.get("external_checked", 0),
        "url_rules": state.get("url_rules", empty_url_rules()),
        "sitemap_nonindexable": state.get("sitemap_nonindexable", []),
        "sitemap_checked": state.get("sitemap_checked", 0),
        "sitemap_to_check": state.get("sitemap_to_check", 0),
        "phase": state.get("phase"),
    })


@app.route("/api/crawls")
def list_crawls():
    return jsonify({"crawls": list_crawls_from_db()})


@app.route("/api/diff/<id_a>/<id_b>")
def diff_crawls(id_a, id_b):
    crawl_a = get_crawl_state(id_a)
    crawl_b = get_crawl_state(id_b)
    if not crawl_a or not crawl_b:
        return jsonify({"error": "One or both crawl_ids not found"}), 404
    diff = compute_diff(crawl_a, crawl_b)
    diff["crawl_a"] = {
        "id": id_a, "start_url": crawl_a["start_url"],
        "label": crawl_a.get("label"), "started_at": crawl_a.get("started_at"),
    }
    diff["crawl_b"] = {
        "id": id_b, "start_url": crawl_b["start_url"],
        "label": crawl_b.get("label"), "started_at": crawl_b.get("started_at"),
    }
    return jsonify(diff)


@app.route("/api/schedules", methods=["GET"])
def list_schedules():
    with DB_LOCK:
        conn = get_db()
        rows = conn.execute("""
            SELECT s.*, c.status AS last_status, c.started_at AS last_started_at,
                   c.page_count AS last_page_count
            FROM schedules s
            LEFT JOIN crawls c ON c.id = s.last_crawl_id
            ORDER BY s.created_at DESC
        """).fetchall()
        conn.close()
    return jsonify({"schedules": [dict(r) for r in rows]})


@app.route("/api/schedules", methods=["POST"])
def create_schedule():
    body = request.get_json(force=True)
    url = body.get("url", "").strip()
    if not url:
        return jsonify({"error": "URL is required"}), 400
    if not url.startswith(("http://", "https://")):
        url = "https://" + url

    label = (body.get("label") or "").strip()[:200] or None
    max_pages = max(1, min(int(body.get("max_pages", 100)), 2000))
    max_depth = max(0, min(int(body.get("max_depth", 3)), 10))
    delay = max(0.0, min(float(body.get("delay", 0.15)), 3.0))
    respect_robots = bool(body.get("respect_robots", True))
    frequency_hours = max(
        MIN_FREQUENCY_HOURS, min(float(body.get("frequency_hours", 24)), MAX_FREQUENCY_HOURS)
    )
    user_agent = resolve_user_agent(body)
    exclude_patterns = [
        line.strip() for line in (body.get("exclude_patterns") or "").splitlines() if line.strip()
    ][:50]

    schedule_id = uuid.uuid4().hex[:12]
    now = time.time()
    with DB_LOCK:
        conn = get_db()
        conn.execute("""
            INSERT INTO schedules (id, url, label, max_pages, max_depth, delay,
                                    respect_robots, frequency_hours, next_run_at,
                                    last_crawl_id, enabled, created_at,
                                    user_agent, exclude_patterns, url_rules)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (schedule_id, url, label, max_pages, max_depth, delay,
              int(respect_robots), frequency_hours, now, None, 1, now,
              user_agent, json.dumps(exclude_patterns), json.dumps(parse_url_rules(body))))
        conn.commit()
        conn.close()

    return jsonify({"schedule_id": schedule_id})


@app.route("/api/schedules/<schedule_id>", methods=["DELETE"])
def delete_schedule(schedule_id):
    with DB_LOCK:
        conn = get_db()
        cur = conn.execute("DELETE FROM schedules WHERE id=?", (schedule_id,))
        conn.commit()
        deleted = cur.rowcount
        conn.close()
    if not deleted:
        return jsonify({"error": "Unknown schedule_id"}), 404
    return jsonify({"ok": True})


@app.route("/api/schedules/<schedule_id>/run_now", methods=["POST"])
def run_schedule_now(schedule_id):
    with DB_LOCK:
        conn = get_db()
        row = conn.execute("SELECT * FROM schedules WHERE id=?", (schedule_id,)).fetchone()
        conn.close()
    if not row:
        return jsonify({"error": "Unknown schedule_id"}), 404

    crawl_id = launch_crawl(
        row["url"], row["max_pages"], row["max_depth"],
        bool(row["respect_robots"]), row["delay"],
        label=row["label"], schedule_id=schedule_id,
        **schedule_crawl_kwargs(row),
    )
    with DB_LOCK:
        conn = get_db()
        conn.execute(
            "UPDATE schedules SET next_run_at=?, last_crawl_id=? WHERE id=?",
            (time.time() + row["frequency_hours"] * 3600, crawl_id, schedule_id),
        )
        conn.commit()
        conn.close()
    return jsonify({"crawl_id": crawl_id})


@app.route("/api/changelog/<schedule_id>")
def schedule_changelog(schedule_id):
    with DB_LOCK:
        conn = get_db()
        rows = conn.execute("""
            SELECT id, started_at, status, page_count FROM crawls
            WHERE schedule_id=? ORDER BY started_at ASC
        """, (schedule_id,)).fetchall()
        conn.close()
    crawls = [dict(r) for r in rows]

    entries = []
    for i in range(1, len(crawls)):
        prev_state = get_crawl_state(crawls[i - 1]["id"])
        cur_state = get_crawl_state(crawls[i]["id"])
        if not prev_state or not cur_state:
            continue
        diff = compute_diff(prev_state, cur_state)
        entries.append({
            "from_crawl_id": crawls[i - 1]["id"],
            "to_crawl_id": crawls[i]["id"],
            "from_started_at": crawls[i - 1]["started_at"],
            "to_started_at": crawls[i]["started_at"],
            "summary": diff["summary"],
        })

    return jsonify({"crawls": crawls, "changelog": entries})


@app.route("/api/crawl/<crawl_id>", methods=["DELETE"])
def delete_crawl(crawl_id):
    with LOCK:
        CRAWLS.pop(crawl_id, None)
    deleted = delete_crawl_from_db(crawl_id)
    if not deleted:
        return jsonify({"error": "Unknown crawl_id"}), 404
    return jsonify({"ok": True})


@app.route("/api/stop/<crawl_id>", methods=["POST"])
def stop_crawl(crawl_id):
    state = CRAWLS.get(crawl_id)
    if not state:
        return jsonify({"error": "Unknown crawl_id"}), 404
    state["stop"] = True
    return jsonify({"ok": True})


@app.route("/report/<crawl_id>")
def client_report(crawl_id):
    crawl = get_crawl_state(crawl_id)
    if not crawl:
        return "Crawl not found.", 404

    issues = build_client_report(crawl)
    pages = crawl["pages"]
    broken_count = sum(1 for p in pages if is_broken_status(p.get("status")))
    started_at_fmt = time.strftime(
        "%B %d, %Y", time.localtime(crawl.get("started_at") or time.time())
    )

    return render_template(
        "report.html",
        start_url=crawl["start_url"],
        label=crawl.get("label"),
        started_at_fmt=started_at_fmt,
        total_pages=len(pages),
        broken_count=broken_count,
        issues=issues,
    )


@app.route("/api/export/<crawl_id>")
def export_crawl(crawl_id):
    state = get_crawl_state(crawl_id)
    if not state:
        return jsonify({"error": "Unknown crawl_id"}), 404

    fieldnames = [
        "url", "status", "status_text", "indexable", "indexability_reason",
        "redirect_url", "redirect_hops", "redirect_chain", "final_url", "final_status",
        "redirect_loop", "x_robots_tag", "response_time_ms",
        "content_type", "size_bytes", "depth", "referrer", "title", "title_length",
        "meta_description", "meta_description_length", "h1", "h1_count",
        "canonical", "canonical_count", "robots_meta", "word_count", "json_ld_types", "json_ld_count",
        "json_ld_errors", "html_lang", "hreflang", "images_total", "images_missing_alt",
        "images_broken", "images_oversized", "internal_links_count",
        "external_links_count", "incoming_links_count", "link_score",
    ]
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames, extrasaction="ignore")
    writer.writeheader()
    for page in state["pages"]:
        row = dict(page)
        row["json_ld_types"] = ", ".join(page.get("json_ld_types") or [])
        row["redirect_chain"] = " -> ".join(
            f"{h['url']} ({h['status']})" for h in (page.get("redirect_chain") or [])
        )
        row["hreflang"] = ", ".join(
            f"{h['hreflang']}:{h['href']}" for h in (page.get("hreflang") or [])
        )
        writer.writerow(row)
    buf.seek(0)

    mem = io.BytesIO(buf.getvalue().encode("utf-8"))
    return send_file(
        mem, mimetype="text/csv", as_attachment=True,
        download_name=f"crawl_{crawl_id}.csv",
    )


init_db()
threading.Thread(target=scheduler_loop, daemon=True).start()

if __name__ == "__main__":
    app.run(debug=False, port=5050, host="127.0.0.1")
