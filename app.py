"""
Katalyst Judgment Radar v6
Google search via Serper with an automatic Google News fallback, NSE exchange
announcements read directly from NSE's published RSS feeds, a frequent feeds
run so no RSS item scrolls off between sweeps, and a source health monitor
that puts a warning on the dashboard whenever a source stops returning results.
"""

import os
import json
import sqlite3
import hashlib
import logging
import time
import re
import threading
from datetime import datetime, timedelta
from urllib.parse import urljoin, quote_plus

import requests
import feedparser
from flask import Flask, jsonify, request
from apscheduler.schedulers.background import BackgroundScheduler

ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
CLAUDE_MODEL = os.environ.get("CLAUDE_MODEL", "claude-haiku-4-5-20251001")
DB_PATH = os.environ.get("DB_PATH", os.path.join(os.path.dirname(os.path.abspath(__file__)), "radar.db"))
SWEEP_INTERVAL_HOURS = int(os.environ.get("SWEEP_INTERVAL_HOURS", "12"))
# Feeds run (RSS + NSE announcements + SEBI pages) every 2 hours at :20 UTC,
# which includes 18:20 UTC = 23:50 IST, just before NSE's daily feed resets.
FEEDS_RUN_HOURS = os.environ.get("FEEDS_RUN_HOURS", "*/2")
RSS_MAX_AGE_DAYS = int(os.environ.get("RSS_MAX_AGE_DAYS", "4"))
SOURCE_CHECK_COOLDOWN_MIN = 30
PORT = int(os.environ.get("PORT", "8080"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("radar")
app = Flask(__name__)
HEADERS = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"}
FEED_HEADERS = dict(HEADERS, Accept="application/rss+xml, application/atom+xml, application/xml;q=0.9, text/xml;q=0.9, */*;q=0.5")
sweep_running = False
sweep_lock = threading.Lock()
check_lock = threading.Lock()

# State of the run in progress (one run at a time, guarded by sweep_lock).
RUN = {}


def db():
    return sqlite3.connect(DB_PATH, timeout=30)


def norm_title(title):
    """Lower-case, publisher suffix and punctuation removed, for duplicate detection across sources."""
    t = (title or "").lower()
    t = re.sub(r"\s+[-|]\s+[^-|]{2,40}$", "", t)  # " - Mint", " | Business Standard"
    t = re.sub(r"[^a-z0-9 ]+", " ", t)
    return re.sub(r"\s+", " ", t).strip()


def init_db():
    db_dir = os.path.dirname(DB_PATH)
    if db_dir and not os.path.exists(db_dir):
        try:
            os.makedirs(db_dir, exist_ok=True)
        except OSError as e:
            logger.error("Could not create DB directory %s: %s", db_dir, e)
    conn = db()
    conn.execute("""CREATE TABLE IF NOT EXISTS judgments (
        id TEXT PRIMARY KEY, title TEXT NOT NULL, court TEXT, date_decided TEXT,
        date_fetched TEXT NOT NULL, source TEXT NOT NULL, source_url TEXT,
        full_text_snippet TEXT, categories TEXT, sections TEXT,
        relevance_score TEXT, practitioner_note TEXT, raw_classification TEXT)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS sweep_log (
        id INTEGER PRIMARY KEY AUTOINCREMENT, sweep_time TEXT NOT NULL,
        source TEXT NOT NULL, results_fetched INTEGER, results_relevant INTEGER, errors TEXT)""")
    # Every item ever classified (relevant or not), so nothing is paid for twice.
    conn.execute("""CREATE TABLE IF NOT EXISTS seen (
        id TEXT PRIMARY KEY, norm_title TEXT, source TEXT, relevant INTEGER, seen_at TEXT)""")
    # One row per sweep or feeds run.
    conn.execute("""CREATE TABLE IF NOT EXISTS runs (
        id INTEGER PRIMARY KEY AUTOINCREMENT, run_type TEXT NOT NULL, started_at TEXT NOT NULL,
        finished_at TEXT, status TEXT, total_relevant INTEGER DEFAULT 0, classified INTEGER DEFAULT 0,
        classify_errors INTEGER DEFAULT 0, classify_last_error TEXT,
        serper_ok INTEGER DEFAULT 0, serper_failed INTEGER DEFAULT 0, serper_error TEXT,
        gnews_ok INTEGER DEFAULT 0, gnews_failed INTEGER DEFAULT 0, gnews_error TEXT)""")
    # Latest result of every source, per run.
    conn.execute("""CREATE TABLE IF NOT EXISTS source_health (
        id INTEGER PRIMARY KEY AUTOINCREMENT, run_id INTEGER, run_type TEXT, checked_at TEXT NOT NULL,
        source TEXT NOT NULL, kind TEXT, ok INTEGER, items INTEGER, detail TEXT)""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_date_fetched ON judgments(date_fetched)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_categories ON judgments(categories)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_relevance ON judgments(relevance_score)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_seen_title ON seen(norm_title)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_health_source ON source_health(source, id)")
    # One-time backfill: everything already on the dashboard counts as seen.
    if conn.execute("SELECT COUNT(*) FROM seen").fetchone()[0] == 0:
        rows = conn.execute("SELECT id, title, source, date_fetched FROM judgments").fetchall()
        conn.executemany("INSERT OR IGNORE INTO seen (id, norm_title, source, relevant, seen_at) VALUES (?,?,?,1,?)",
                         [(r[0], norm_title(r[1]), r[2], r[3]) for r in rows])
        logger.info("Backfilled %d existing items into seen table", len(rows))
    # A run that was cut short by a redeploy is marked as such.
    conn.execute("UPDATE runs SET status='interrupted', finished_at=? WHERE finished_at IS NULL",
                 (datetime.utcnow().isoformat(),))
    conn.commit()
    conn.close()
    logger.info("Database initialized at %s", DB_PATH)


# ---------------------------------------------------------------------------
# Run tracking and source health
# ---------------------------------------------------------------------------

def start_run(run_type):
    RUN.clear()
    RUN.update({"type": run_type, "serper_dead": False, "serper_consecutive_fail": 0,
                "gnews_dead": False, "gnews_consecutive_fail": 0,
                "serper_ok": 0, "serper_failed": 0, "serper_error": None,
                "gnews_ok": 0, "gnews_failed": 0, "gnews_error": None,
                "classified": 0, "classify_errors": 0, "classify_last_error": None,
                "anthropic_dead": False})
    conn = db()
    cur = conn.execute("INSERT INTO runs (run_type, started_at, status) VALUES (?,?,?)",
                       (run_type, datetime.utcnow().isoformat(), "running"))
    RUN["id"] = cur.lastrowid
    conn.commit()
    conn.close()


def finish_run(status, total_relevant):
    if "id" not in RUN:
        return
    conn = db()
    conn.execute("""UPDATE runs SET finished_at=?, status=?, total_relevant=?, classified=?, classify_errors=?,
        classify_last_error=?, serper_ok=?, serper_failed=?, serper_error=?, gnews_ok=?, gnews_failed=?, gnews_error=?
        WHERE id=?""",
        (datetime.utcnow().isoformat(), status, total_relevant, RUN["classified"], RUN["classify_errors"],
         RUN["classify_last_error"], RUN["serper_ok"], RUN["serper_failed"], RUN["serper_error"],
         RUN["gnews_ok"], RUN["gnews_failed"], RUN["gnews_error"], RUN["id"]))
    conn.commit()
    conn.close()


def record_health(source, kind, ok, items, detail="", run_id=None, run_type=None):
    try:
        conn = db()
        conn.execute("""INSERT INTO source_health (run_id, run_type, checked_at, source, kind, ok, items, detail)
            VALUES (?,?,?,?,?,?,?,?)""",
            (run_id if run_id is not None else RUN.get("id"), run_type or RUN.get("type"),
             datetime.utcnow().isoformat(), source, kind, 1 if ok else 0, items, (detail or "")[:300]))
        conn.commit()
        conn.close()
    except Exception as e:
        logger.error("Health record failed for %s: %s", source, e)


CLASSIFICATION_PROMPT = """You are a classification engine for Katalyst Advisors, an M&A and transaction structuring advisory firm in India.

IMPORTANT: Be LIBERAL. If there is ANY reasonable connection to M&A, corporate restructuring, family business, corporate governance, taxation of transactions, regulatory action on companies, or deal activity, classify it as relevant. When in doubt, INCLUDE it. Missing something useful is worse than including something borderline.

HOWEVER, exclude pure procedural noise: cause lists, hearing schedules, adjournment notices, Webex/conference links, generic tribunal homepages, file download indexes, and content that has no substantive legal or commercial information. For stock exchange filings, exclude routine items such as quarterly results, dividends, trading windows, analyst meets and director appointments unless they involve a restructuring, acquisition, disposal, scheme, swap, open offer, buyback, delisting, promoter change or dispute.

CATEGORIES:
1. SCHEMES OF ARRANGEMENT: mergers, demergers, amalgamations, composite schemes, withdrawal or replacement of a scheme, share swaps, capital reductions, NCLT/NCLAT orders on schemes, appointed dates, valuation disputes
2. FAMILY ARRANGEMENT: family settlements, partitions, HUF disputes, succession, family business splits, will contests, inheritance involving business assets
3. INCOME TAX: any tax ruling on M&A, restructuring, capital gains, slump sales, demerger tax, gift tax, deemed income, firm reconstitution, trust taxation, HUF taxation
4. SEBI / SECURITIES: takeover regulations, open offers, inter se transfers, RPTs, preferential issues and share swaps by listed companies, insider trading in restructuring context, delisting, promoter reclassification
5. STAMP DUTY: stamp duty on transfers, schemes, conveyances, family arrangements
6. FEMA / CROSS-BORDER: FEMA rulings, cross-border transfers, NRI transactions, FDI in restructuring, RBI directions
7. TRUST LAW: private trusts, charitable trusts in business, trust taxation, settlor-beneficiary disputes
8. INSOLVENCY: IBC matters with promoter families, Section 29A, oppression mismanagement, resolution plans, liquidation
9. BOARDROOM / GOVERNANCE: promoter disputes, board fights, director removals, EGM battles, shareholder activism, SEBI governance enforcement, corporate governance failures
10. IND AS / ACCOUNTING: business combination accounting, Ind AS 103, common control, consolidation, fair value, purchase price allocation, EAC opinions

Respond JSON only (no markdown, no backticks):
{"relevant": true/false, "relevance_score": "high"|"medium"|"low", "categories": [numbers], "category_names": [names], "sections_engaged": [sections if mentioned], "court_or_tribunal": "source or News or Article", "date_decided": "date or null", "parties": "names or null", "summary": "One to two line summary of what this is about."}

If NOT relevant: {"relevant": false, "relevance_score": "none", "reason": "brief reason"}

TEXT:
"""


# ---------------------------------------------------------------------------
# Utilities
# ---------------------------------------------------------------------------

def safe_get(url, timeout=30):
    try:
        resp = requests.get(url, timeout=timeout, headers=HEADERS)
        if resp.status_code == 200:
            return resp
    except Exception as e:
        logger.error("HTTP error for %s: %s", url[:80], str(e)[:100])
    return None

def strip_html(text):
    text = re.sub(r'<[^>]+>', ' ', text)
    return re.sub(r'\s+', ' ', text).strip()

def fetch_google_search(query, num=10, recent_only=True):
    """Google search via Serper.dev. If Serper is unavailable (no key, out of credits,
    key rejected), the rest of the run falls back to Google News RSS search, which is
    free but covers news sites only. Every failure is counted for the health monitor."""
    serper_key = os.environ.get("SERPER_API_KEY", "")
    if not serper_key:
        RUN["serper_error"] = "SERPER_API_KEY is not set"
        RUN["serper_dead"] = True
    if not RUN.get("serper_dead"):
        results = []
        try:
            payload = {"q": query, "num": num, "gl": "in", "hl": "en"}
            if recent_only:
                payload["tbs"] = "qdr:m"  # Last month
            resp = requests.post(
                "https://google.serper.dev/search",
                headers={"X-API-KEY": serper_key, "Content-Type": "application/json"},
                json=payload,
                timeout=30,
            )
            if resp.status_code == 200:
                data = resp.json()
                for item in data.get("organic", []):
                    results.append({"title": item.get("title", ""), "url": item.get("link", ""),
                                    "snippet": item.get("snippet", ""), "source": "Google"})
                for item in data.get("news", []):
                    results.append({"title": item.get("title", ""), "url": item.get("link", ""),
                                    "snippet": item.get("snippet", ""), "source": "Google News"})
                RUN["serper_ok"] = RUN.get("serper_ok", 0) + 1
                RUN["serper_consecutive_fail"] = 0
                return results
            err = "HTTP %d: %s" % (resp.status_code, resp.text[:200])
        except Exception as e:
            err = "request failed: " + str(e)[:150]
        logger.error("Serper error: %s", err)
        RUN["serper_failed"] = RUN.get("serper_failed", 0) + 1
        RUN["serper_error"] = err
        RUN["serper_consecutive_fail"] = RUN.get("serper_consecutive_fail", 0) + 1
        if RUN["serper_consecutive_fail"] >= 3:
            RUN["serper_dead"] = True
            logger.error("Serper failed 3 times in a row; using Google News for the rest of this run.")
    return google_news_search(query, num, recent_only)


def google_news_search(query, num=10, recent_only=True):
    """Free fallback: Google News RSS search. Returns news articles only."""
    if RUN.get("gnews_dead"):
        return []
    results = []
    q = query + (" when:30d" if recent_only else "")
    url = "https://news.google.com/rss/search?q=" + quote_plus(q) + "&hl=en-IN&gl=IN&ceid=IN:en"
    try:
        resp = requests.get(url, headers=FEED_HEADERS, timeout=20)
        if resp.status_code != 200:
            raise RuntimeError("HTTP %d" % resp.status_code)
        feed = feedparser.parse(resp.content)
        for e in feed.entries[:num]:
            title, publisher = gnews_title(e)
            results.append({"title": title, "url": e.get("link", ""),
                            "snippet": title + ". Reported by " + (publisher or "Google News") + ".",
                            "source": "Google News", "no_fetch": True})
        RUN["gnews_ok"] = RUN.get("gnews_ok", 0) + 1
        RUN["gnews_consecutive_fail"] = 0
    except Exception as e:
        err = str(e)[:150]
        logger.error("Google News search error: %s", err)
        RUN["gnews_failed"] = RUN.get("gnews_failed", 0) + 1
        RUN["gnews_error"] = err
        RUN["gnews_consecutive_fail"] = RUN.get("gnews_consecutive_fail", 0) + 1
        if RUN["gnews_consecutive_fail"] >= 5:
            RUN["gnews_dead"] = True
    return results


def search_backend():
    """Which search backend served the current phase, for the health record."""
    if not RUN.get("serper_dead"):
        return "Serper"
    if not RUN.get("gnews_dead"):
        return "Google News fallback"
    return "no search backend"


def feed_problem(status, feed):
    """Why a feed gave nothing: HTTP error, an HTML page where the feed used to be, or a valid but empty feed."""
    if status != 200:
        return "HTTP %s" % status
    if feed.get("version") or feed.get("feed", {}).get("title"):
        return "HTTP 200, valid feed but empty"
    return "HTTP 200, not a feed (page moved?)"


def gnews_title(entry):
    title = entry.get("title", "")
    publisher = ""
    src = entry.get("source")
    if src and hasattr(src, "get"):
        publisher = src.get("title", "")
    if publisher and title.endswith(" - " + publisher):
        title = title[: -len(" - " + publisher)]
    return title, publisher


def gnews_site_feed(query):
    """A Google News RSS search used as a feed, for sites that no longer publish a working RSS feed."""
    return "https://news.google.com/rss/search?q=" + quote_plus(query + " when:3d") + "&hl=en-IN&gl=IN&ceid=IN:en"


def fetch_rss_feed(feed_url, source_name, prefilter=False, max_items=150):
    """Read an RSS/Atom feed with browser headers. Keeps every entry published in the last
    RSS_MAX_AGE_DAYS (not just the newest 20) and records the feed's health."""
    results = []
    status = None
    try:
        resp = requests.get(feed_url, headers=FEED_HEADERS, timeout=30)
        status = resp.status_code
        feed = feedparser.parse(resp.content)
        entries = feed.entries
        if status != 200 or not entries:
            record_health(source_name, "rss", False, 0, feed_problem(status, feed))
            return results
        cutoff = datetime.utcnow() - timedelta(days=RSS_MAX_AGE_DAYS)
        via_gnews = "news.google.com" in feed_url
        for entry in entries[:max_items]:
            published = entry.get("published_parsed") or entry.get("updated_parsed")
            if published:
                try:
                    if datetime(*published[:6]) < cutoff:
                        continue
                except (TypeError, ValueError):
                    pass
            if via_gnews:
                # Google News links redirect in the browser only; classify on the headline.
                title, publisher = gnews_title(entry)
                results.append({"title": title, "url": entry.get("link", ""),
                                "snippet": title + ". Reported by " + (publisher or source_name) + ".",
                                "source": source_name, "prefilter": prefilter, "no_fetch": True})
                continue
            results.append({
                "title": entry.get("title", ""),
                "url": entry.get("link", ""),
                "snippet": strip_html(entry.get("summary", entry.get("description", "")))[:1000],
                "source": source_name,
                "prefilter": prefilter,
            })
        record_health(source_name, "rss", True, len(entries), "%d entries, %d recent" % (len(entries), len(results)))
    except Exception as e:
        logger.error("RSS error for %s: %s", source_name, str(e)[:100])
        record_health(source_name, "rss", False, 0, "HTTP %s, error: %s" % (status, str(e)[:120]))
    return results

def scrape_links(url, source_name, min_title_len=15, href_filter=None):
    results = []
    try:
        resp = safe_get(url)
        if resp:
            for href, title_raw in re.findall(r'<a[^>]+href="([^"]*)"[^>]*>(.*?)</a>', resp.text, re.DOTALL):
                # Skip javascript pseudo-links and empty hrefs
                if href.startswith("javascript") or href.startswith("#") or not href.strip():
                    continue
                title = strip_html(title_raw).strip()
                if len(title) < min_title_len:
                    continue
                if href_filter and not href_filter(href):
                    continue
                full_url = href if href.startswith("http") else urljoin(url, href)
                results.append({"title": title[:200], "url": full_url, "snippet": "", "source": source_name})
    except Exception as e:
        logger.error("Scrape error for %s: %s", source_name, str(e)[:100])
    return results

def extract_pdf_text(pdf_bytes):
    """Extract text from PDF bytes. Tries pdfplumber first, falls back to PyPDF2."""
    import io
    try:
        import pdfplumber
        with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
            text = ""
            for page in pdf.pages[:5]:
                page_text = page.extract_text()
                if page_text:
                    text += page_text + " "
                if len(text) > 4000:
                    break
            return text[:4000].strip()
    except Exception as e:
        logger.error("pdfplumber failed, trying PyPDF2: %s", str(e)[:100])
    try:
        from PyPDF2 import PdfReader
        reader = PdfReader(io.BytesIO(pdf_bytes))
        text = ""
        for page in reader.pages[:5]:
            page_text = page.extract_text()
            if page_text:
                text += page_text + " "
            if len(text) > 4000:
                break
        return text[:4000].strip()
    except Exception as e:
        logger.error("PyPDF2 also failed: %s", str(e)[:100])
    return ""


def fetch_full_text(url):
    """Fetch text from a URL. Handles both HTML pages and PDF documents."""
    try:
        resp = requests.get(url, timeout=30, headers=HEADERS)
        if resp.status_code != 200:
            return ""
        ct = resp.headers.get("Content-Type", "").lower()
        is_pdf = url.lower().endswith(".pdf") or "pdf" in ct

        if is_pdf:
            if len(resp.content) > 5 * 1024 * 1024:
                logger.info("PDF too large (>5MB), skipping: %s", url[:60])
                return ""
            text = extract_pdf_text(resp.content)
            if text:
                logger.info("PDF extracted %d chars from: %s", len(text), url[:60])
            return text
        elif "octet-stream" in ct:
            # Could be a PDF served without proper content type. Try extraction.
            if len(resp.content) < 5 * 1024 * 1024 and resp.content[:5] == b"%PDF-":
                text = extract_pdf_text(resp.content)
                if text:
                    logger.info("PDF (octet-stream) extracted %d chars from: %s", len(text), url[:60])
                    return text
            return ""
        else:
            return strip_html(resp.text)[:4000]
    except Exception as e:
        logger.error("Full text error for %s: %s", url[:60], str(e)[:100])
    return ""

def google_multi(queries, source_name, results_per=3, delay=2):
    """Run multiple Google searches and return combined results."""
    results = []
    for q in queries:
        for r in fetch_google_search(q, results_per):
            r["source"] = source_name
            results.append(r)
        time.sleep(delay)
    logger.info("%s: %d results", source_name, len(results))
    record_health(source_name, "search", len(results) > 0, len(results),
                  "%d results from %d searches via %s" % (len(results), len(queries), search_backend()))
    return results


# ---------------------------------------------------------------------------
# RSS Feeds
# ---------------------------------------------------------------------------

# (url, name, prefilter). prefilter=True for general business news feeds: an item
# is sent to Claude only if its headline or summary contains a deal, legal or
# governance keyword. Legal, tax and deal feeds are classified in full.
RSS_FEEDS = [
    # Legal publications (LiveLaw moved its feeds to google_feeds.xml)
    ("https://www.livelaw.in/google_feeds.xml", "LiveLaw", False),
    ("https://www.livelaw.in/category/top-stories/google_feeds.xml", "LiveLaw Top Stories", False),
    ("https://www.livelaw.in/category/tax-cases/google_feeds.xml", "LiveLaw Tax", False),
    ("https://www.livelaw.in/category/corporate-law/google_feeds.xml", "LiveLaw Corporate", False),
    (gnews_site_feed("site:barandbench.com"), "Bar and Bench", False),  # own feed is empty
    ("https://www.scconline.com/blog/feed/", "SCC Online Blog", False),
    ("https://indiacorplaw.in/feed", "IndiaCorpLaw", False),
    # Tax and compliance
    ("https://www.taxmann.com/post/blog/feed/", "Taxmann", False),
    ("https://taxguru.in/feed", "TaxGuru", False),
    ("https://taxguru.in/income-tax/feed", "TaxGuru Income Tax", False),
    ("https://taxguru.in/company-law/feed", "TaxGuru Company Law", False),
    ("https://taxguru.in/sebi/feed", "TaxGuru SEBI", False),
    ("https://taxguru.in/corporate-law/feed", "TaxGuru Corporate", False),
    ("https://www.thetaxtalk.com/feed", "The Tax Talk", False),
    ("https://tax.cyrilamarchandblogs.com/feed/", "CAM Tax Blog", False),
    # Law firm blogs
    ("https://corporate.cyrilamarchandblogs.com/feed/", "CAM Blog", False),
    # Business newspapers (Business Standard renumbered its feeds)
    ("https://www.livemint.com/rss/companies", "Livemint Companies", True),
    ("https://www.livemint.com/rss/money", "Livemint Money", True),
    ("https://economictimes.indiatimes.com/rssfeedstopstories.cms", "Economic Times", True),
    ("https://economictimes.indiatimes.com/markets/rssfeeds/1977021501.cms", "ET Markets", True),
    ("https://www.business-standard.com/rss/companies-101.rss", "BS Companies", True),
    ("https://www.business-standard.com/rss/markets-106.rss", "BS Markets", True),
    (gnews_site_feed("site:moneycontrol.com business"), "Moneycontrol", True),  # own feed blocked
    (gnews_site_feed("site:financialexpress.com industry OR market"), "Financial Express", True),  # own feed 410
    ("https://www.thehindubusinessline.com/companies/feeder/default.rss", "Hindu BusinessLine", True),
    (gnews_site_feed("site:fortuneindia.com"), "Fortune India", True),  # own feed 404
    # Deal trackers and M&A news
    (gnews_site_feed("site:vccircle.com"), "VCCircle", False),  # own feed 404
    (gnews_site_feed("site:entrackr.com"), "Entrackr", False),  # own feed 404
]

NEWS_KEYWORDS = [
    "merger", "merge", "demerg", "amalgamat", "acqui", "takeover", "take over", "open offer",
    "stake", "swap", "scheme", "restructur", "reorganis", "reorganiz", "hive", "carve", "spin off",
    "spin-off", "spinoff", "slump", "divest", "buyback", "buy-back", "buy back", "delist", "promoter",
    "family", "succession", "feud", "dispute", "board", "director", "governance", "shareholder",
    "sebi", "nclt", "nclat", "court", "tribunal", "itat", "tax", "stamp duty", "fema", "rbi",
    "trust", "insolven", "ibc", "resolution plan", "valuation", "deal", "buyout", "private equity",
    "consolidat", "joint venture", "settlement", "arbitration", "probe", "penalty", "order",
    "preferential", "fund raise", "fundrais", "investor", "listing", "inheritance", "partition",
]


def passes_prefilter(result):
    text = (result.get("title", "") + " " + result.get("snippet", "")).lower()
    return any(k in text for k in NEWS_KEYWORDS)


def fetch_all_rss():
    rss = []
    for feed_url, name, prefilter in RSS_FEEDS:
        logger.info("  %s...", name)
        rss.extend(fetch_rss_feed(feed_url, name, prefilter=prefilter))
        time.sleep(0.5)
    return rss


# ---------------------------------------------------------------------------
# NSE exchange announcements (NSE's own published RSS feeds)
# ---------------------------------------------------------------------------
# The announcements feed carries every filing made since midnight IST, so the
# feeds run every 2 hours and once at 23:50 IST, before the feed resets.

NSE_FEEDS = [
    ("https://nsearchives.nseindia.com/content/RSS/Online_announcements.xml", "NSE Announcements"),
    ("https://nsearchives.nseindia.com/content/RSS/Board_Meetings.xml", "NSE Board Meetings"),
    ("https://nsearchives.nseindia.com/content/RSS/Offer_Documents.xml", "NSE Offer Documents"),
    ("https://nsearchives.nseindia.com/content/RSS/Corporate_action.xml", "NSE Corporate Actions"),
]

# Filing subjects that always go to the classifier.
EXCHANGE_SUBJECTS = [
    "scheme", "arrangement", "amalgamation", "merger", "demerger", "acquisition", "sale or disposal",
    "disposal", "restructuring", "open offer", "takeover", "buy back", "buyback", "delisting",
    "reclassification", "reduction of capital", "capital reduction", "preferential", "fund raising",
    "alteration of capital", "outcome of board meeting", "press release", "shareholders meeting",
    "postal ballot", "litigation", "orders passed", "dispute", "settlement", "agreement",
]

# For any other subject (General Updates, Updates, etc.) the filing text must contain one of these.
EXCHANGE_KEYWORDS = [
    "swap", "scheme", "amalgamat", "merger", "demerg", "acqui", "stake", "restructur", "divest",
    "slump", "business transfer", "open offer", "takeover", "delist", "buyback", "buy-back",
    "promoter", "family", "settlement", "nclt", "tribunal", "sebi", "inter se", "inter-se",
    "withdraw", "reclassif", "preferential", "hive", "spin", "joint venture", "consolidat",
]


def exchange_item_relevant(description):
    d = (description or "").lower()
    subject = d.split("|subject:")[-1] if "|subject:" in d else d
    if any(k in subject for k in EXCHANGE_SUBJECTS):
        return True
    return any(k in d for k in EXCHANGE_KEYWORDS)


def fetch_nse_feed(feed_url, source_name):
    results = []
    status = None
    try:
        resp = requests.get(feed_url, headers=FEED_HEADERS, timeout=45)
        status = resp.status_code
        feed = feedparser.parse(resp.content)
        entries = feed.entries
        if status != 200 or not entries:
            problem = feed_problem(status, feed)
            empty_ok = problem.endswith("valid feed but empty")
            record_health(source_name, "exchange", empty_ok, 0,
                          "valid feed, nothing filed yet today" if empty_ok else problem)
            return results
        picked = []
        for e in entries:
            desc = strip_html(e.get("description", e.get("summary", "")))
            if exchange_item_relevant(desc):
                picked.append((e.get("title", "").strip(), e.get("link", ""), desc))
        # Many filings come as a PDF plus an XBRL copy; keep the XBRL copy only
        # where the same company has no PDF filing in the batch.
        companies_with_pdf = {c for c, link, d in picked if not link.lower().endswith(".xml")}
        for company, link, desc in picked:
            if link.lower().endswith(".xml") and company in companies_with_pdf:
                continue
            subject = desc.split("|SUBJECT:")[-1].strip() if "|SUBJECT:" in desc else desc[:120]
            results.append({
                "title": (company + ": " + subject)[:200],
                "url": link,
                "snippet": (company + ". " + desc)[:1000] if len(desc) >= 60 else "",
                "source": source_name,
                "no_title_dedup": True,
                "always_fetch": True,  # the filing itself says what the board decided
            })
        record_health(source_name, "exchange", True, len(entries),
                      "%d filings in feed, %d matched deal/scheme filters" % (len(entries), len(results)))
    except Exception as e:
        logger.error("NSE feed error for %s: %s", source_name, str(e)[:100])
        record_health(source_name, "exchange", False, 0, "HTTP %s, error: %s" % (status, str(e)[:120]))
    return results


def fetch_nse():
    results = []
    for url, name in NSE_FEEDS:
        results.extend(fetch_nse_feed(url, name))
        time.sleep(1)
    logger.info("NSE: %d filings to classify", len(results))
    return results


# ---------------------------------------------------------------------------
# Source Fetchers (all Google-first except SEBI which scrapes well)
# ---------------------------------------------------------------------------

def fetch_indian_kanoon(query):
    results = []
    try:
        api_key = os.environ.get("INDIAN_KANOON_API_KEY", "")
        if api_key:
            params = {"formInput": query, "pagenum": 0}
            resp = requests.get("https://api.indiankanoon.org/search/", params=params,
                                headers={"Authorization": "Token " + api_key}, timeout=30)
            if resp.status_code == 200:
                for doc in resp.json().get("docs", []):
                    results.append({"title": doc.get("title", ""),
                                    "url": "https://indiankanoon.org/doc/" + str(doc.get("tid", "")) + "/",
                                    "snippet": doc.get("headline", ""), "source": "Indian Kanoon"})
            else:
                RUN["ik_error"] = "HTTP %d: %s" % (resp.status_code, resp.text[:120])
        else:
            for r in fetch_google_search("site:indiankanoon.org " + query, 5):
                if "indiankanoon.org" in r["url"]:
                    r["source"] = "Indian Kanoon"
                    results.append(r)
    except Exception as e:
        logger.error("IK error: %s", str(e)[:100])
    return results


def fetch_nclt():
    return google_multi([
        "NCLT order scheme arrangement",
        "NCLT order demerger",
        "NCLT order amalgamation",
        "NCLT order capital reduction",
        "NCLT order oppression mismanagement",
        "NCLT order company petition",
        "NCLT Mumbai bench order",
        "NCLT Delhi bench order",
        "NCLT Ahmedabad order",
        "NCLT Bengaluru order",
        "NCLT Chennai order",
        "NCLT Kolkata order",
        "NCLT Hyderabad order",
        "NCLT Chandigarh order",
        "NCLT scheme sanction order India",
        "NCLT appointed date scheme order",
        "NCLT winding up order",
        "site:livelaw.in NCLT order",
        "site:barandbench.com NCLT order",
        "site:scconline.com NCLT order",
        "site:taxguru.in NCLT order",
    ], "NCLT", results_per=5, delay=2)


def fetch_nclat():
    return google_multi([
        "NCLAT order",
        "NCLAT appeal scheme arrangement",
        "NCLAT judgment company law",
        "NCLAT order insolvency",
        "NCLAT order oppression mismanagement",
        "site:livelaw.in NCLAT",
        "site:barandbench.com NCLAT",
        "site:scconline.com NCLAT",
    ], "NCLAT", results_per=5, delay=2)


def fetch_supreme_court():
    return google_multi([
        "Supreme Court India company law judgment",
        "Supreme Court India merger demerger",
        "Supreme Court India family settlement",
        "Supreme Court India corporate dispute",
        "Supreme Court India tax appeal restructuring",
        "Supreme Court India SEBI appeal",
        "Supreme Court India insolvency IBC",
        "Supreme Court India capital gains exemption",
        "site:main.sci.gov.in judgment",
        "site:livelaw.in Supreme Court company law",
        "site:barandbench.com Supreme Court corporate",
        "site:scconline.com Supreme Court company",
    ], "Supreme Court", results_per=5, delay=2)


def fetch_high_courts():
    return google_multi([
        "Bombay High Court scheme arrangement",
        "Bombay High Court company petition",
        "Bombay High Court stamp duty scheme",
        "Bombay High Court family settlement",
        "Bombay High Court writ NCLT",
        "Delhi High Court scheme arrangement",
        "Delhi High Court family arrangement",
        "Delhi High Court company law",
        "Gujarat High Court scheme arrangement",
        "Gujarat High Court family settlement stamp duty",
        "Gujarat High Court company petition",
        "Karnataka High Court scheme arrangement",
        "Madras High Court company petition",
        "Madras High Court scheme arrangement",
        "Calcutta High Court company petition",
        "Allahabad High Court family arrangement",
        "Punjab Haryana High Court company petition",
        "Kerala High Court scheme arrangement",
        "Telangana High Court company petition",
        "High Court writ petition NCLT order",
        "High Court appeal NCLT scheme",
        "High Court capital gains merger exemption India",
        "High Court stamp duty merger exemption India",
        "High Court corporate dispute India",
        "High Court family partition property India",
    ], "High Court", results_per=3, delay=2)


def fetch_sebi_pages():
    """SEBI's orders and circulars listing pages, scraped directly (no search credits)."""
    results = []
    for sebi_url, name in [
        ("https://www.sebi.gov.in/sebiweb/home/HomeAction.do?doListing=yes&sid=1&ssid=2&smid=0", "SEBI Orders"),
        ("https://www.sebi.gov.in/sebiweb/home/HomeAction.do?doListing=yes&sid=2&ssid=9&smid=0", "SEBI Circulars"),
    ]:
        links = scrape_links(sebi_url, name, min_title_len=15)
        record_health(name, "page", len(links) > 0, len(links), "%d links on the listing page" % len(links))
        results.extend(links)
        time.sleep(1)
    return results


def fetch_sebi():
    results = fetch_sebi_pages()
    # Supplement with Google
    results.extend(google_multi([
        "SEBI order corporate governance",
        "SEBI order takeover",
        "SEBI order insider trading",
        "SEBI circular listing",
        "SEBI order related party transaction",
        "SEBI adjudication order",
        "site:sebi.gov.in order",
    ], "SEBI (Google)", results_per=3, delay=2))
    logger.info("SEBI total: %d", len(results))
    return results


def fetch_sat():
    return google_multi([
        "SAT order",
        "Securities Appellate Tribunal order",
        "SAT SEBI appeal",
        "SAT order takeover open offer",
        "SAT order insider trading",
        "site:sat.gov.in order",
        "site:livelaw.in SAT order",
    ], "SAT", results_per=3, delay=2)


def fetch_itat():
    return google_multi([
        "ITAT order demerger section 2(19AA)",
        "ITAT order slump sale section 50B",
        "ITAT order family partition HUF capital gains",
        "ITAT order trust taxation section 161",
        "ITAT order capital gains section 47 exemption",
        "ITAT order deemed gift section 56(2)(x)",
        "ITAT order reconstitution section 45(4)",
        "ITAT order dissolution section 9B",
        "ITAT order amalgamation tax",
        "ITAT order transfer pricing restructuring",
        "site:itatonline.org",
        "site:taxguru.in ITAT order",
        "site:livelaw.in ITAT order",
    ], "ITAT", results_per=3, delay=1.5)


def fetch_cci():
    return google_multi([
        "CCI combination approval order",
        "Competition Commission merger India",
        "CCI order combination review India",
        "site:cci.gov.in combination order",
    ], "CCI", results_per=5, delay=1.5)


def fetch_mca_ibbi():
    return google_multi([
        "MCA notification Companies Act",
        "MCA circular company law",
        "IBBI circular regulation",
        "IBBI valuation standard",
        "site:mca.gov.in notification",
        "site:ibbi.gov.in circular",
    ], "MCA/IBBI", results_per=3, delay=1.5)


def fetch_exchange():
    return google_multi([
        # Search for news coverage of exchange filings, not the exchange sites directly
        "BSE filing scheme of arrangement India",
        "NSE filing scheme of arrangement India",
        "BSE filing demerger India",
        "stock exchange scheme arrangement filing India",
        "company filed scheme arrangement NCLT",
        "open offer letter filed SEBI",
        "delisting offer filed stock exchange India",
        "composite scheme filed BSE NSE",
        "corporate action India demerger merger",
        "scheme of arrangement SEBI no objection",
        "SEBI observation letter scheme arrangement",
        "listed company demerger announcement India",
        "listed company merger announcement India",
        "listed company open offer announcement India",
        "promoter open offer India",
        "voluntary delisting India",
        "record date demerger India",
        "entitlement ratio demerger India",
    ], "Exchange / Deal Filings", results_per=3, delay=2)


def fetch_newspaper_governance():
    return google_multi([
        "site:livemint.com boardroom battle",
        "site:livemint.com promoter family dispute",
        "site:livemint.com demerger scheme",
        "site:livemint.com corporate governance",
        "site:livemint.com company restructuring",
        "site:livemint.com merger acquisition",
        "site:livemint.com family business succession",
        "site:economictimes.indiatimes.com promoter feud",
        "site:economictimes.indiatimes.com boardroom coup",
        "site:economictimes.indiatimes.com family business split",
        "site:economictimes.indiatimes.com M&A deal India",
        "site:economictimes.indiatimes.com corporate restructuring",
        "site:business-standard.com family business dispute",
        "site:business-standard.com promoter restructuring",
        "site:business-standard.com merger acquisition India",
        "site:business-standard.com corporate governance",
        "site:moneycontrol.com boardroom battle",
        "site:moneycontrol.com promoter dispute",
        "site:moneycontrol.com merger demerger India",
        "site:moneycontrol.com corporate restructuring",
    ], "Business News", results_per=3, delay=2)


LAW_FIRM_SITES = ["azbpartners.com", "khaitanco.com", "trilegal.com", "nishithdesai.com",
                  "cyrilamarchandblogs.com", "luthra.com", "jsalaw.com", "saarthepartners.com",
                  "argus-p.com", "desaianddiwanji.com", "samvadpartners.com", "majmudarandpartners.com"]
LAW_FIRM_TOPICS = ["scheme arrangement", "family settlement", "SEBI takeover", "M&A India",
                   "corporate restructuring", "tax restructuring", "demerger", "merger",
                   "open offer", "family governance"]


def fetch_law_firm_blogs():
    """One search per topic across all twelve firm sites (OR-ed), ten results each.
    This replaces 120 searches per sweep (one per firm per topic) with 10."""
    sites = " OR ".join("site:" + d for d in LAW_FIRM_SITES)
    return google_multi(["(" + sites + ") " + t for t in LAW_FIRM_TOPICS],
                        "Law Firm Blog", results_per=10, delay=1.5)


def fetch_taxsutra_lsi():
    """Fetch TaxSutra, LSI, and other paywalled sources via Google snippets."""
    return google_multi([
        # TaxSutra products
        "site:taxsutra.com scheme arrangement",
        "site:taxsutra.com demerger",
        "site:taxsutra.com slump sale",
        "site:taxsutra.com amalgamation",
        "site:taxsutra.com family settlement",
        "site:taxsutra.com capital gains restructuring",
        "site:taxsutra.com GAAR",
        "site:taxsutra.com trust taxation",
        "site:taxsutra.com SEBI",
        "site:taxsutra.com cross border M&A",
        "site:taxsutra.com transfer pricing restructuring",
        # LSI (Legal Services India)
        "site:legalserviceindia.com scheme arrangement",
        "site:legalserviceindia.com family settlement",
        "site:legalserviceindia.com corporate restructuring",
        "site:legalserviceindia.com oppression mismanagement",
        # itatonline.org
        "site:itatonline.org demerger",
        "site:itatonline.org slump sale",
        "site:itatonline.org capital gains exemption",
        "site:itatonline.org amalgamation",
        "site:itatonline.org family partition",
        "site:itatonline.org trust",
        # Vinod Kothari
        "site:vinodkothari.com NCLT scheme",
        "site:vinodkothari.com IBC",
        "site:vinodkothari.com corporate restructuring",
        "site:vinodkothari.com valuation",
        # IICA, RBI, CBDT
        "site:iica.nic.in corporate governance",
        "site:rbi.org.in circular FEMA",
        "site:rbi.org.in master direction",
        # Other prominent sources
        "site:scconline.com NCLT scheme arrangement",
        "site:scconline.com family settlement",
        "site:bloombergquint.com merger demerger India",
        "site:ndtvprofit.com merger acquisition India",
        "site:thecore.in corporate governance",
        "site:outlookbusiness.com M&A India",
        "site:forbesindia.com family business India",
    ], "TaxSutra/LSI/Specialist", results_per=3, delay=1.5)


def fetch_proxy_advisory():
    return google_multi([
        # Search for news coverage of proxy advisory actions, not the paywalled reports
        "IiAS opposes related party transaction India",
        "IiAS recommends against resolution India",
        "InGovern raises governance concerns India",
        "SES Governance proxy advisory India",
        "proxy advisory opposes merger India",
        "proxy advisory opposes scheme India",
        "proxy advisory flags related party India",
        "proxy advisory firm India recommendation",
        "institutional investor opposes resolution India",
        "IiAS voting advisory India",
        "proxy advisory delisting India",
        "proxy advisory open offer India",
        "minority shareholders oppose scheme India",
        "institutional shareholder concerns India governance",
    ], "Proxy Advisory", results_per=3, delay=1.5)


def fetch_indas():
    return google_multi([
        "Ind AS 103 business combination India",
        "common control transaction accounting India",
        "purchase price allocation India Ind AS",
        "deferred tax business combination India",
        "ICAI EAC opinion scheme arrangement",
        "goodwill impairment India Ind AS",
        "opening balance sheet demerger accounting",
        "accounting amalgamation India Ind AS",
        "fair value measurement Ind AS 113",
        "site:deloitte.com/in Ind AS",
        "site:pwc.in Ind AS accounting",
        "site:ey.com/en_in Ind AS",
        "site:kpmg.com/in Ind AS",
    ], "Ind AS / Accounting", results_per=3, delay=1.5)


# ---------------------------------------------------------------------------
# Search Query Lists
# ---------------------------------------------------------------------------

SEARCH_QUERIES_TECHNICAL = [
    "section 230 Companies Act scheme arrangement",
    "section 232 Companies Act amalgamation",
    "section 66 capital reduction NCLT",
    "section 2(19AA) demerger income tax",
    "section 47 exemption amalgamation transfer",
    "section 56(2)(x) deemed gift",
    "section 45(4) reconstitution firm",
    "section 9B dissolution partnership LLP",
    "section 50B slump sale",
    "section 50D fair market value",
    "section 171 HUF partition",
    "section 47(iii) gift transfer",
    "SEBI regulation 10 inter se transfer promoter",
    "SEBI regulation 23 related party transaction",
    "SEBI regulation 37 scheme listing",
    "SEBI takeover code open offer regulation 3",
    "SEBI delisting regulation",
    "section 29A IBC related party resolution",
    "section 241 oppression mismanagement Companies Act",
    "Ind AS 103 business combination",
    "Ind AS 110 consolidation",
    "Ind AS 12 deferred tax restructuring",
    "Ind AS 113 fair value measurement",
    "Ind AS 27 separate financial statements",
]

SEARCH_QUERIES_PLAIN_ENGLISH = [
    "company merger India",
    "company demerger India",
    "corporate restructuring India",
    "business restructuring India tax",
    "group restructuring India promoter",
    "family business split India",
    "family business dispute India",
    "family business succession India",
    "promoter family fight India",
    "promoter shareholding change India",
    "promoter group restructuring India",
    "listed company restructuring India",
    "business transfer agreement India",
    "slump sale India deal",
    "share swap merger India",
    "holding subsidiary restructuring India",
    "private equity buyout India",
    "open offer India SEBI",
    "delisting India promoter",
    "corporate governance India SEBI",
    "boardroom fight India",
    "independent director controversy India",
    "shareholder dispute India",
    "minority shareholder rights India",
    "related party transaction abuse India",
    "business valuation dispute India",
    "fair value dispute company India",
    "capital gains exemption merger India",
    "tax free merger India",
    "succession planning wealthy family India",
    "insolvency promoter family India",
    "IBC resolution plan India",
    "NRI property transfer FEMA India",
    "family trust India tax",
    "wealth planning India trust",
    "stamp duty merger India",
    "composite scheme India",
    "appointed date scheme India",
    "company acquisition India",
    "takeover India SEBI",
]

SEARCH_QUERIES_GOVERNANCE = [
    "boardroom battle India promoter family",
    "promoter family feud listed company India",
    "corporate governance failure SEBI India",
    "SEBI penalty governance India",
    "independent director removal India",
    "shareholder activism India",
    "proxy advisory India governance",
    "promoter reclassification SEBI India",
    "EGM requisition India promoter dispute",
    "board coup India company",
    "family succession corporate dispute India",
    "pledge enforcement promoter shares India",
]


# ---------------------------------------------------------------------------
# Classification and Storage
# ---------------------------------------------------------------------------

def classify_judgment(text, title=""):
    if not ANTHROPIC_API_KEY:
        logger.error("No ANTHROPIC_API_KEY set.")
        RUN["classify_errors"] = RUN.get("classify_errors", 0) + 1
        RUN["classify_last_error"] = "ANTHROPIC_API_KEY is not set"
        RUN["anthropic_dead"] = True
        return None
    combined = ("TITLE: " + title + "\n\nTEXT:\n" + text) if title else text
    err = None
    try:
        resp = requests.post("https://api.anthropic.com/v1/messages",
            headers={"Content-Type": "application/json", "x-api-key": ANTHROPIC_API_KEY, "anthropic-version": "2023-06-01"},
            json={"model": CLAUDE_MODEL, "max_tokens": 512, "messages": [{"role": "user", "content": CLASSIFICATION_PROMPT + combined}]},
            timeout=60)
        if resp.status_code == 200:
            RUN["anthropic_consecutive_fail"] = 0
            content = resp.json().get("content", [{}])[0].get("text", "").strip().strip(chr(96)).strip()
            if content.startswith("json"):
                content = content[4:].strip()
            m = re.search(r"\{.*\}", content, re.DOTALL)
            return json.loads(m.group(0) if m else content)
        err = "Claude API HTTP %d: %s" % (resp.status_code, resp.text[:200])
        logger.error(err)
    except json.JSONDecodeError as e:
        logger.error("JSON parse error: %s", e)
        return {"relevant": False, "relevance_score": "none", "reason": "unparseable classifier output"}
    except Exception as e:
        err = "Classification error: " + str(e)[:150]
        logger.error(err)
    RUN["classify_errors"] = RUN.get("classify_errors", 0) + 1
    RUN["classify_last_error"] = err
    RUN["anthropic_consecutive_fail"] = RUN.get("anthropic_consecutive_fail", 0) + 1
    if RUN["anthropic_consecutive_fail"] >= 5:
        RUN["anthropic_dead"] = True
        logger.error("Claude API failed 5 times in a row; skipping classification for the rest of this run.")
    return None

def generate_id(title, url):
    return hashlib.sha256((title + "|" + url).encode()).hexdigest()[:16]

def is_already_processed(jid, ntitle=None):
    """True if this exact item, or (for news) the same headline from another source,
    has already been classified, relevant or not."""
    conn = db()
    exists = conn.execute("SELECT 1 FROM seen WHERE id = ?", (jid,)).fetchone() is not None
    if not exists and ntitle and len(ntitle) >= 25:
        exists = conn.execute("SELECT 1 FROM seen WHERE norm_title = ?", (ntitle,)).fetchone() is not None
    if not exists:
        exists = conn.execute("SELECT 1 FROM judgments WHERE id = ?", (jid,)).fetchone() is not None
    conn.close()
    return exists


def mark_seen(jid, ntitle, source, relevant):
    conn = db()
    conn.execute("INSERT OR REPLACE INTO seen (id, norm_title, source, relevant, seen_at) VALUES (?,?,?,?,?)",
                 (jid, ntitle, source, relevant, datetime.utcnow().isoformat()))
    conn.commit()
    conn.close()

def save_judgment(jid, raw, cls):
    conn = db()
    conn.execute("""INSERT OR REPLACE INTO judgments
        (id,title,court,date_decided,date_fetched,source,source_url,full_text_snippet,
         categories,sections,relevance_score,practitioner_note,raw_classification)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (jid, raw.get("title","Unknown"), cls.get("court_or_tribunal",""),
         cls.get("date_decided",""), datetime.utcnow().isoformat(),
         raw.get("source",""), raw.get("url",""), raw.get("snippet","")[:500],
         json.dumps(cls.get("categories",[]),separators=(",",":")), json.dumps(cls.get("sections_engaged",[]),separators=(",",":")),
         cls.get("relevance_score",""), cls.get("summary", cls.get("practitioner_note","")),
         json.dumps(cls)))
    conn.commit()
    conn.close()

def log_sweep(source, fetched, relevant, errors=""):
    conn = db()
    conn.execute("INSERT INTO sweep_log (sweep_time,source,results_fetched,results_relevant,errors) VALUES (?,?,?,?,?)",
        (datetime.utcnow().isoformat(), source, fetched, relevant, errors))
    conn.commit()
    conn.close()

# Title prefixes that mark navigation or procedural pages. (Bare tribunal names are
# handled by exact match in is_garbage; as prefixes they used to drop every headline
# beginning "SEBI ...", "NCLT ..." or "Sat...".)
GARBAGE_TITLES = [
    "petitioner/respondent search", "cause list", "causelist",
    "cisco webex", "video conference", "hybrid mode",
    "objections list", "read all latest updates",
    "javascript", "login", "sign in", "forgot password",
    "home page", "search results",
]

GARBAGE_PDF_KEYWORDS = [
    "cause list", "causelist", "cause-list",
    "webex", "video conference", "hybrid mode",
    "notice board", "schedule", "adjournment",
    "court 1", "court 2", "court 3", "court 4", "court 5",
    "objections list", "daily order",
]

def is_garbage(title, url):
    """Filter out navigation elements, cause lists, and non-substantive results."""
    t = title.lower().strip()
    # Too short to be meaningful
    if len(t) < 15:
        return True
    # Title is just a tribunal/court name with nothing else
    bare_names = ["nclt", "nclat", "itat", "sat", "sebi", "cci", "mca",
                  "supreme court", "high court", "national company law tribunal",
                  "national company law appellate tribunal",
                  "in the national company law tribunal",
                  "in the national company law appellate tribunal"]
    if t in bare_names:
        return True
    # Starts with known garbage patterns
    for g in GARBAGE_TITLES:
        if t.startswith(g):
            return True
    # Spreadsheet files
    if t.endswith(".xlsx") or t.endswith(".xls") or t.endswith(".csv"):
        return True
    # PDF with procedural/junk keywords in title
    if url.lower().endswith(".pdf"):
        for kw in GARBAGE_PDF_KEYWORDS:
            if kw in t:
                return True
    # Garbled text (non-ASCII garbage from PDFs)
    ascii_ratio = sum(1 for c in t if ord(c) < 128) / max(len(t), 1)
    if ascii_ratio < 0.7:
        return True
    return False


def process_results(results, label):
    count = 0
    seen_urls, seen_titles = set(), set()
    unique = []
    for r in results:
        if not r.get("url") or r["url"] in seen_urls:
            continue
        nt = "" if r.get("no_title_dedup") else norm_title(r.get("title", ""))
        if nt and len(nt) >= 25 and nt in seen_titles:
            continue
        seen_urls.add(r["url"])
        if nt:
            seen_titles.add(nt)
        unique.append(r)
    # Pre-filter garbage before classification
    clean = [r for r in unique if not is_garbage(r.get("title", ""), r.get("url", ""))]
    skipped = len(unique) - len(clean)
    if skipped > 0:
        logger.info("%s: %d unique, %d skipped as garbage, %d to check", label, len(unique), skipped, len(clean))
    else:
        logger.info("%s: %d unique to check", label, len(clean))
    new_items = 0
    for result in clean:
        if RUN.get("anthropic_dead"):
            break  # left unseen, so the next run picks them up
        jid = generate_id(result["title"], result["url"])
        ntitle = "" if result.get("no_title_dedup") else norm_title(result["title"])
        if is_already_processed(jid, ntitle):
            continue
        new_items += 1
        if result.get("prefilter") and not passes_prefilter(result):
            mark_seen(jid, ntitle, result.get("source", ""), -1)
            continue
        text = result.get("snippet", "")
        if (not text or len(text) < 80 or result.get("always_fetch")) and not result.get("no_fetch"):
            fetched = fetch_full_text(result["url"])
            time.sleep(0.5)
            if fetched:
                text = (text + "\n" + fetched) if text else fetched
        if not text or len(text) < 30:
            text = result["title"] if len(result["title"]) >= 30 else ""
        if not text:
            mark_seen(jid, ntitle, result.get("source", ""), 0)
            continue
        cls = classify_judgment(text, result["title"])
        if cls is None:
            continue  # API error: retried next run
        RUN["classified"] = RUN.get("classified", 0) + 1
        if cls.get("relevant"):
            save_judgment(jid, result, cls)
            mark_seen(jid, ntitle, result.get("source", ""), 1)
            count += 1
            logger.info("  RELEVANT: %s [%s]", result["title"][:80], cls.get("relevance_score", ""))
        else:
            mark_seen(jid, ntitle, result.get("source", ""), 0)
        time.sleep(0.3)
    log_sweep(label, len(clean), count, "" if new_items else "no new items")
    return count


# ---------------------------------------------------------------------------
# Sweep
# ---------------------------------------------------------------------------

def _guarded(run_type, fn):
    global sweep_running
    acquired = sweep_lock.acquire(blocking=False)
    if not acquired:
        logger.info("A run is already in progress, skipping %s.", run_type)
        return
    sweep_running = True
    start_run(run_type)
    total, status = 0, "complete"
    try:
        total = fn()
    except Exception as e:
        logger.exception("%s failed", run_type)
        status = "failed: " + str(e)[:150]
    finally:
        finish_run(status, total)
        sweep_running = False
        sweep_lock.release()


def run_sweep():
    _guarded("full", _do_sweep)


def run_feeds():
    _guarded("feeds", _do_feeds)


def _feeds_phases():
    """The cheap, frequent part: RSS feeds, NSE filings and SEBI's own pages. No search credits."""
    total = 0
    logger.info("--- RSS Feeds (%d feeds) ---", len(RSS_FEEDS))
    total += process_results(fetch_all_rss(), "RSS Feeds")
    logger.info("--- NSE exchange filings ---")
    total += process_results(fetch_nse(), "NSE Filings")
    return total


def _do_feeds():
    logger.info("=== FEEDS RUN at %s ===", datetime.utcnow().isoformat())
    total = _feeds_phases()
    total += process_results(fetch_sebi_pages(), "SEBI Pages")
    logger.info("=== FEEDS RUN COMPLETE. Total relevant: %d ===", total)
    return total


def _do_sweep():
    logger.info("=== v6 FULL SWEEP at %s ===", datetime.utcnow().isoformat())
    total = 0

    logger.info("--- Phase 1: RSS Feeds and NSE filings ---")
    total += _feeds_phases()

    logger.info("--- Phase 2: Indian Kanoon (technical queries) ---")
    ik = []
    RUN.pop("ik_error", None)
    for q in SEARCH_QUERIES_TECHNICAL:
        ik.extend(fetch_indian_kanoon(q))
        time.sleep(1.5)
    record_health("Indian Kanoon", "search", len(ik) > 0, len(ik),
                  RUN.get("ik_error") or "%d results from %d queries" % (len(ik), len(SEARCH_QUERIES_TECHNICAL)))
    total += process_results(ik, "Indian Kanoon")

    logger.info("--- Phase 3: Courts via Google ---")
    total += process_results(fetch_nclt(), "NCLT")
    total += process_results(fetch_nclat(), "NCLAT")
    total += process_results(fetch_supreme_court(), "Supreme Court")
    total += process_results(fetch_high_courts(), "High Courts")

    logger.info("--- Phase 4: Regulators ---")
    total += process_results(fetch_sebi(), "SEBI")
    total += process_results(fetch_sat(), "SAT")
    total += process_results(fetch_itat(), "ITAT")
    total += process_results(fetch_cci(), "CCI")
    total += process_results(fetch_mca_ibbi(), "MCA/IBBI")
    total += process_results(fetch_exchange(), "Exchanges")

    logger.info("--- Phase 5: Plain English Google (%d queries) ---", len(SEARCH_QUERIES_PLAIN_ENGLISH))
    total += process_results(google_multi(SEARCH_QUERIES_PLAIN_ENGLISH, "Plain English", results_per=3, delay=2),
                             "Plain English")

    logger.info("--- Phase 6: Ind AS / Accounting ---")
    total += process_results(fetch_indas(), "Ind AS")

    logger.info("--- Phase 7: Governance ---")
    total += process_results(google_multi(SEARCH_QUERIES_GOVERNANCE, "Governance", results_per=3, delay=2),
                             "Governance")
    total += process_results(fetch_newspaper_governance(), "Newspaper Governance")
    total += process_results(fetch_proxy_advisory(), "Proxy Advisory")

    logger.info("--- Phase 8: Law Firm Blogs ---")
    total += process_results(fetch_law_firm_blogs(), "Law Firm Blogs")

    logger.info("--- Phase 9: TaxSutra / LSI / Specialist Sources ---")
    total += process_results(fetch_taxsutra_lsi(), "TaxSutra/LSI/Specialist")

    record_health("Google search (Serper)", "search-backend", RUN.get("serper_ok", 0) > 0, RUN.get("serper_ok", 0),
                  "%d searches succeeded, %d failed%s" % (RUN.get("serper_ok", 0), RUN.get("serper_failed", 0),
                  (". Last error: " + RUN["serper_error"]) if RUN.get("serper_error") else ""))
    if RUN.get("serper_dead"):
        record_health("Google News (fallback search)", "search-backend", RUN.get("gnews_ok", 0) > 0,
                      RUN.get("gnews_ok", 0), "%d searches succeeded, %d failed%s" % (
                      RUN.get("gnews_ok", 0), RUN.get("gnews_failed", 0),
                      (". Last error: " + RUN["gnews_error"]) if RUN.get("gnews_error") else ""))

    logger.info("=== SWEEP COMPLETE. Total relevant: %d ===", total)
    return total


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static", "index.html")
    with open(p, "r") as f:
        return f.read(), 200, {"Content-Type": "text/html; charset=utf-8"}

@app.route("/api/judgments")
def get_judgments():
    category = request.args.get("category", "")
    score = request.args.get("score", "")
    days = int(request.args.get("days", "365"))
    search = request.args.get("search", "")
    date_from = request.args.get("date_from", "")
    date_to = request.args.get("date_to", "")
    page = int(request.args.get("page", "1"))
    per_page = 50
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    wc, params = [], []
    if date_from and date_to:
        wc.append("date_fetched >= ?")
        params.append(date_from + "T00:00:00")
        wc.append("date_fetched <= ?")
        params.append(date_to + "T23:59:59")
    elif date_from:
        wc.append("date_fetched >= ?")
        params.append(date_from + "T00:00:00")
    else:
        wc.append("date_fetched >= ?")
        params.append((datetime.utcnow() - timedelta(days=days)).isoformat())
    if category:
        wc.append("(categories LIKE ? OR categories LIKE ? OR categories LIKE ? OR categories LIKE ? OR categories LIKE ? OR categories LIKE ?)")
        params.extend([
            "[" + category + "]",
            "[" + category + ",",
            "," + category + ",",
            "," + category + "]",
            ", " + category + ",",
            ", " + category + "]",
        ])
    if score:
        wc.append("relevance_score = ?"); params.append(score)
    if search:
        wc.append("(title LIKE ? OR practitioner_note LIKE ? OR sections LIKE ?)")
        params.extend(["%" + search + "%"] * 3)
    w = " AND ".join(wc) if wc else "1=1"
    offset = (page - 1) * per_page
    total = conn.execute("SELECT COUNT(*) as cnt FROM judgments WHERE " + w, params).fetchone()["cnt"]
    rows = conn.execute("SELECT * FROM judgments WHERE " + w + " ORDER BY date_fetched DESC LIMIT ? OFFSET ?", params + [per_page, offset]).fetchall()
    conn.close()
    jlist = []
    for row in rows:
        jlist.append({"id": row["id"], "title": row["title"], "court": row["court"],
            "date_decided": row["date_decided"], "date_fetched": row["date_fetched"],
            "source": row["source"], "source_url": row["source_url"],
            "categories": json.loads(row["categories"]) if row["categories"] else [],
            "sections": json.loads(row["sections"]) if row["sections"] else [],
            "relevance_score": row["relevance_score"], "practitioner_note": row["practitioner_note"]})
    return jsonify({"judgments": jlist, "total": total, "page": page, "per_page": per_page, "total_pages": (total + per_page - 1) // per_page})

@app.route("/api/stats")
def get_stats():
    conn = db()
    conn.row_factory = sqlite3.Row
    total = conn.execute("SELECT COUNT(*) as cnt FROM judgments").fetchone()["cnt"]
    high = conn.execute("SELECT COUNT(*) as cnt FROM judgments WHERE relevance_score = 'high'").fetchone()["cnt"]
    ls = conn.execute("SELECT sweep_time FROM sweep_log ORDER BY id DESC LIMIT 1").fetchone()
    cats = {}
    for row in conn.execute("SELECT categories FROM judgments").fetchall():
        for c in (json.loads(row["categories"]) if row["categories"] else []):
            cats[str(c)] = cats.get(str(c), 0) + 1
    lf = conn.execute("SELECT started_at FROM runs WHERE run_type='full' ORDER BY id DESC LIMIT 1").fetchone()
    conn.close()
    return jsonify({"total_judgments": total, "high_relevance": high, "last_sweep": ls["sweep_time"] if ls else None,
                    "last_full_sweep": lf["started_at"] if lf else None, "running": sweep_lock.locked(),
                    "category_distribution": cats})


# ---------------------------------------------------------------------------
# Source health
# ---------------------------------------------------------------------------

BACKEND_SOURCES = ("Google search (Serper)", "Google News (fallback search)")


def _age_hours(iso):
    try:
        return (datetime.utcnow() - datetime.fromisoformat(iso)).total_seconds() / 3600.0
    except (TypeError, ValueError):
        return None


def build_health():
    conn = db()
    conn.row_factory = sqlite3.Row
    runs = {}
    for rt in ("full", "feeds"):
        r = conn.execute("SELECT * FROM runs WHERE run_type=? ORDER BY id DESC LIMIT 1", (rt,)).fetchone()
        runs[rt] = dict(r) if r else None
    rows = conn.execute("""SELECT h.* FROM source_health h
        JOIN (SELECT source, MAX(id) AS mid FROM source_health GROUP BY source) m ON h.id = m.mid
        ORDER BY h.kind, h.source""").fetchall()
    conn.close()
    configured = {name for _, name, _ in RSS_FEEDS} | {name for _, name in NSE_FEEDS}
    sources = [dict(r) for r in rows if (_age_hours(r["checked_at"]) or 0) <= 72
               and (r["kind"] not in ("rss", "exchange") or r["source"] in configured)]
    warnings = []

    def warn(level, msg):
        warnings.append({"level": level, "message": msg})

    by_name = {s["source"]: s for s in sources}
    serper = by_name.get("Google search (Serper)")
    gnews = by_name.get("Google News (fallback search)")
    if serper and not serper["ok"]:
        if gnews and not gnews["ok"]:
            warn("error", "Search is down: Serper failed (" + (serper["detail"] or "no detail") +
                 ") and the Google News fallback also returned nothing. Only RSS feeds, NSE filings and SEBI pages are being read.")
        elif "credit" in (serper["detail"] or "").lower():
            warn("error", "Google search (Serper) has run out of credits. Searches are running on the free Google News "
                 "fallback, which finds news coverage but not court, tribunal, regulator or law-firm pages. "
                 "Top up the Serper account to restore them.")
        else:
            warn("error", "Google search (Serper) is not working: " + (serper["detail"] or "no detail") +
                 ". Searches are running on the free Google News fallback, which finds news coverage but not court, "
                 "tribunal, regulator or law-firm pages. Top up Serper credits or check SERPER_API_KEY on Railway.")

    feeds_down = [s["source"] for s in sources if s["kind"] in ("rss", "exchange", "page") and not s["ok"]]
    feeds_total = len([s for s in sources if s["kind"] in ("rss", "exchange", "page")])
    if feeds_down:
        warn("error" if any(n.startswith("NSE") for n in feeds_down) else "warning",
             "%d of %d feeds returned nothing at the last check: %s." % (len(feeds_down), feeds_total, ", ".join(feeds_down)))

    search_empty = [s["source"] for s in sources if s["kind"] == "search" and not s["ok"]]
    if search_empty and not (serper and not serper["ok"]):
        warn("warning", "These searches returned nothing in the last sweep: " + ", ".join(search_empty) + ".")

    for rt, label in (("full", "full sweep"), ("feeds", "feeds run")):
        r = runs.get(rt)
        if not r:
            continue
        if r.get("finished_at") and r.get("classify_errors") and not r.get("classified"):
            warn("error", "Claude classification failed in the last %s, so nothing new was added: %s" %
                 (label, r.get("classify_last_error") or "no detail"))
        elif r.get("classify_errors"):
            warn("warning", "%d classification calls failed in the last %s (they are retried next run): %s" %
                 (r["classify_errors"], label, r.get("classify_last_error") or "no detail"))
        if r.get("status") and r["status"].startswith("failed"):
            warn("error", "The last %s stopped with an error: %s" % (label, r["status"]))

    full = runs.get("full")
    age = _age_hours(full["started_at"]) if full else None
    if age is None:
        warn("warning", "No full sweep has been recorded since the health monitor was installed.")
    elif age > SWEEP_INTERVAL_HOURS * 2 + 1:
        warn("error", "No full sweep has started for %d hours (expected every %d)." % (age, SWEEP_INTERVAL_HOURS))
    feeds = runs.get("feeds")
    fage = _age_hours(feeds["started_at"]) if feeds else None
    if fage is not None and fage > 6:
        warn("warning", "The 2-hourly feeds run last started %d hours ago." % fage)

    status = "error" if any(w["level"] == "error" for w in warnings) else ("warning" if warnings else "ok")
    return {"status": status, "warnings": warnings, "runs": runs, "sources": sources,
            "running": sweep_lock.locked(), "checked_at": datetime.utcnow().isoformat()}


@app.route("/api/health")
def get_health():
    return jsonify(build_health())


LAST_SOURCE_CHECK = {"at": None}


def _probe_feed(url, name, kind):
    try:
        resp = requests.get(url, headers=FEED_HEADERS, timeout=30)
        parsed = feedparser.parse(resp.content)
        n = len(parsed.entries)
        ok = resp.status_code == 200 and n > 0
        detail = "HTTP %d, %d entries" % (resp.status_code, n) if n else feed_problem(resp.status_code, parsed)
        if not ok and kind == "exchange" and detail.endswith("valid feed but empty"):
            ok, detail = True, "valid feed, nothing filed yet today"
    except Exception as e:
        ok, n, detail = False, 0, "error: " + str(e)[:150]
    record_health(name, kind, ok, n, "source check: " + detail, run_id=0, run_type="check")
    return {"source": name, "kind": kind, "ok": ok, "items": n, "detail": detail}


def run_source_check():
    """Probe every feed and both search backends from the server's own network.
    No classification, no Claude cost; one Serper credit."""
    out = []
    for url, name, _ in RSS_FEEDS:
        out.append(_probe_feed(url, name, "rss"))
    for url, name in NSE_FEEDS:
        out.append(_probe_feed(url, name, "exchange"))
    key = os.environ.get("SERPER_API_KEY", "")
    if not key:
        ok, n, detail = False, 0, "SERPER_API_KEY is not set"
    else:
        try:
            r = requests.post("https://google.serper.dev/search",
                              headers={"X-API-KEY": key, "Content-Type": "application/json"},
                              json={"q": "NCLT order scheme arrangement", "num": 3, "gl": "in", "hl": "en"}, timeout=30)
            n = len(r.json().get("organic", [])) if r.status_code == 200 else 0
            ok = r.status_code == 200
            detail = "HTTP %d%s" % (r.status_code, "" if ok else ": " + r.text[:200])
        except Exception as e:
            ok, n, detail = False, 0, "error: " + str(e)[:150]
    record_health("Google search (Serper)", "search-backend", ok, n, "source check: " + detail, run_id=0, run_type="check")
    out.append({"source": "Google search (Serper)", "kind": "search-backend", "ok": ok, "items": n, "detail": detail})
    try:
        r = requests.get("https://news.google.com/rss/search?q=" + quote_plus("NCLT scheme of arrangement when:30d") +
                         "&hl=en-IN&gl=IN&ceid=IN:en", headers=FEED_HEADERS, timeout=20)
        n = len(feedparser.parse(r.content).entries)
        ok, detail = r.status_code == 200 and n > 0, "HTTP %d, %d results" % (r.status_code, n)
    except Exception as e:
        ok, n, detail = False, 0, "error: " + str(e)[:150]
    record_health("Google News (fallback search)", "search-backend", ok, n, "source check: " + detail,
                  run_id=0, run_type="check")
    out.append({"source": "Google News (fallback search)", "kind": "search-backend", "ok": ok, "items": n, "detail": detail})
    return out


def _source_check_thread():
    try:
        results = run_source_check()
        LAST_SOURCE_CHECK["results"] = results
        LAST_SOURCE_CHECK["finished"] = datetime.utcnow()
    finally:
        check_lock.release()


@app.route("/api/sourcecheck")
def source_check():
    """Starts a check of every source in the background (it takes a minute or two, longer
    than the web worker's timeout). Limited to once every 30 minutes; results are shown
    here once finished, and in /api/health and on the dashboard."""
    last = LAST_SOURCE_CHECK["at"]
    if check_lock.locked():
        return jsonify({"status": "running", "started_at": last.isoformat() if last else None}), 202
    if last and (datetime.utcnow() - last) < timedelta(minutes=SOURCE_CHECK_COOLDOWN_MIN):
        res = LAST_SOURCE_CHECK.get("results") or []
        return jsonify({"status": "done", "started_at": last.isoformat(),
                        "finished_at": LAST_SOURCE_CHECK["finished"].isoformat() if LAST_SOURCE_CHECK.get("finished") else None,
                        "total": len(res), "failing": len([r for r in res if not r["ok"]]), "results": res})
    check_lock.acquire()
    LAST_SOURCE_CHECK["at"] = datetime.utcnow()
    LAST_SOURCE_CHECK["results"] = None
    threading.Thread(target=_source_check_thread, daemon=True).start()
    return jsonify({"status": "started", "started_at": LAST_SOURCE_CHECK["at"].isoformat()}), 202

@app.route("/api/export")
def export_doc():
    """Export current filtered results as a Word document."""
    from docx import Document as DocxDocument
    from docx.shared import Pt, Inches, RGBColor
    from docx.enum.text import WD_ALIGN_PARAGRAPH
    from io import BytesIO

    category = request.args.get("category", "")
    score = request.args.get("score", "")
    days = int(request.args.get("days", "365"))
    search = request.args.get("search", "")
    date_from = request.args.get("date_from", "")
    date_to = request.args.get("date_to", "")

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    wc, params = [], []
    if date_from and date_to:
        wc.append("date_fetched >= ?")
        params.append(date_from + "T00:00:00")
        wc.append("date_fetched <= ?")
        params.append(date_to + "T23:59:59")
    elif date_from:
        wc.append("date_fetched >= ?")
        params.append(date_from + "T00:00:00")
    else:
        wc.append("date_fetched >= ?")
        params.append((datetime.utcnow() - timedelta(days=days)).isoformat())
    if category:
        wc.append("(categories LIKE ? OR categories LIKE ? OR categories LIKE ? OR categories LIKE ? OR categories LIKE ? OR categories LIKE ?)")
        params.extend(["[" + category + "]", "[" + category + ",", "," + category + ",", "," + category + "]", ", " + category + ",", ", " + category + "]"])
    if score:
        wc.append("relevance_score = ?"); params.append(score)
    if search:
        wc.append("(title LIKE ? OR practitioner_note LIKE ? OR sections LIKE ?)")
        params.extend(["%" + search + "%"] * 3)
    w = " AND ".join(wc) if wc else "1=1"
    rows = conn.execute("SELECT * FROM judgments WHERE " + w + " ORDER BY date_fetched DESC LIMIT 200", params).fetchall()
    conn.close()

    cat_names = {1:"Schemes",2:"Family Arrangement",3:"Income Tax",4:"SEBI",5:"Stamp Duty",6:"FEMA",7:"Trust Law",8:"Insolvency",9:"Boardroom",10:"Ind AS"}

    doc = DocxDocument()
    style = doc.styles["Normal"]
    style.font.name = "Calibri"
    style.font.size = Pt(10)

    title = doc.add_paragraph()
    title.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = title.add_run("Katalyst Judgment Radar")
    run.bold = True
    run.font.size = Pt(18)
    run.font.color.rgb = RGBColor(139, 37, 0)

    subtitle = doc.add_paragraph()
    subtitle.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run2 = subtitle.add_run("Generated: " + datetime.utcnow().strftime("%d %B %Y") + " | Results: " + str(len(rows)))
    run2.font.size = Pt(10)
    run2.font.color.rgb = RGBColor(107, 101, 96)

    doc.add_paragraph("")

    for row in rows:
        # Title
        p = doc.add_paragraph()
        t_run = p.add_run(row["title"] or "Untitled")
        t_run.bold = True
        t_run.font.size = Pt(11)
        t_run.font.color.rgb = RGBColor(26, 26, 26)

        # Meta line
        meta_parts = []
        if row["court"]:
            meta_parts.append(row["court"])
        if row["source"]:
            meta_parts.append(row["source"])
        if row["date_fetched"]:
            try:
                dt = datetime.fromisoformat(row["date_fetched"])
                meta_parts.append(dt.strftime("%d %b %Y"))
            except:
                pass
        relevance = (row["relevance_score"] or "").upper()
        if relevance:
            meta_parts.append("Relevance: " + relevance)
        if meta_parts:
            mp = doc.add_paragraph()
            mr = mp.add_run(" | ".join(meta_parts))
            mr.font.size = Pt(9)
            mr.font.color.rgb = RGBColor(107, 101, 96)

        # Categories and sections
        tags = []
        try:
            for c in json.loads(row["categories"] or "[]"):
                tags.append(cat_names.get(c, "Cat " + str(c)))
        except:
            pass
        try:
            for s in json.loads(row["sections"] or "[]"):
                tags.append(str(s))
        except:
            pass
        if tags:
            tp = doc.add_paragraph()
            tr = tp.add_run(", ".join(tags))
            tr.font.size = Pt(9)
            tr.italic = True
            tr.font.color.rgb = RGBColor(71, 85, 105)

        # Summary
        if row["practitioner_note"]:
            sp = doc.add_paragraph()
            sr = sp.add_run(row["practitioner_note"])
            sr.font.size = Pt(10)

        # Link
        if row["source_url"]:
            lp = doc.add_paragraph()
            lr = lp.add_run(row["source_url"])
            lr.font.size = Pt(8)
            lr.font.color.rgb = RGBColor(139, 37, 0)

        doc.add_paragraph("_" * 60)

    buf = BytesIO()
    doc.save(buf)
    buf.seek(0)

    from flask import send_file
    return send_file(buf, as_attachment=True,
                     download_name="Katalyst_Radar_" + datetime.utcnow().strftime("%Y%m%d") + ".docx",
                     mimetype="application/vnd.openxmlformats-officedocument.wordprocessingml.document")

@app.route("/api/sweep", methods=["POST"])
def trigger_sweep():
    if sweep_lock.locked():
        return jsonify({"status": "Sweep already running. Please wait."}), 409
    threading.Thread(target=run_sweep).start()
    return jsonify({"status": "Sweep started", "time": datetime.utcnow().isoformat()})

@app.route("/api/feeds", methods=["POST"])
def trigger_feeds():
    if sweep_lock.locked():
        return jsonify({"status": "A run is already in progress. Please wait."}), 409
    threading.Thread(target=run_feeds).start()
    return jsonify({"status": "Feeds run started", "time": datetime.utcnow().isoformat()})


init_db()
scheduler = BackgroundScheduler(timezone="UTC")
scheduler.add_job(run_sweep, "interval", hours=SWEEP_INTERVAL_HOURS, id="main_sweep",
                  next_run_time=datetime.utcnow() + timedelta(minutes=2))
scheduler.add_job(run_feeds, "cron", hour=FEEDS_RUN_HOURS, minute=20, id="feeds_run")
scheduler.start()
logger.info("v6 started. Full sweep every %d hours; feeds run at hours %s, minute 20 UTC.",
            SWEEP_INTERVAL_HOURS, FEEDS_RUN_HOURS)

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=PORT, debug=False)
