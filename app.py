import json
import os
import re
import secrets
from datetime import date, datetime, timezone
import threading
import time
from collections import Counter, defaultdict, deque
from contextlib import closing
from email.utils import format_datetime
from urllib.parse import quote, quote_plus, urlencode, urlsplit

from flask import Flask, render_template, request, jsonify, make_response, abort, redirect, url_for
from markupsafe import escape

import db

app = Flask(__name__)


@app.before_request
def _pick_up_synced_db():
    # Before any cache is consulted: a sync swaps reviews.db in place.
    db._check_db_replaced()


# --- Abuse protection for the email-sending /subscribe endpoint ------------
# Single gunicorn worker (see Dockerfile), so a per-process in-memory limiter
# is sufficient. Guards against using the verification-email sender as an open
# relay to spam arbitrary addresses / burn the Gmail send quota.
_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def _valid_email(addr):
    """Strict-enough validation that also rejects CRLF (header-injection)."""
    return (
        bool(addr) and len(addr) <= 254
        and "\r" not in addr and "\n" not in addr
        and bool(_EMAIL_RE.match(addr))
    )


class _RateLimiter:
    """Thread-safe in-memory sliding-window rate limiter."""

    def __init__(self):
        self._hits = defaultdict(deque)
        self._lock = threading.Lock()

    def allow(self, key, limit, window_s):
        now = time.time()
        with self._lock:
            dq = self._hits[key]
            while dq and dq[0] <= now - window_s:
                dq.popleft()
            if len(dq) >= limit:
                return False
            dq.append(now)
            if len(self._hits) > 10000:  # bound memory
                for k in [k for k, d in self._hits.items()
                          if not d or d[-1] <= now - 86400]:
                    del self._hits[k]
            return True


_rate_limiter = _RateLimiter()


# --- Crawler throttle --------------------------------------------------------
# One crawler walking the book pages at four requests a second (GPTBot,
# December 2026) used up the machine's CPU allowance and slowed the site for
# everyone. Crawlers come from many addresses, so they are counted by name.
_CRAWLER_RE = re.compile(r"([\w.-]*(?:bot|spider|crawl)[\w.-]*)", re.I)
_CRAWLER_LIMIT = 60       # requests ...
_CRAWLER_WINDOW = 60      # ... per this many seconds, per crawler
_CRAWLER_EXEMPT = ("/robots.txt", "/sitemap", "/health", "/static/")


# A scraper that hides behind made-up browsers and a new address for every
# request took the site down on 2026-12-21. It claimed Chrome 86 to 89, years out
# of date; the last Chrome for Windows 7 is 109, so hardly any reader has one
# that old. All such visits share one crawler's allowance.
_OLD_CHROME_RE = re.compile(r"\bChrome/(\d+)\.")
_OLDEST_CHROME = 100


def _crawler_name(user_agent):
    ua = user_agent or ""
    m = _CRAWLER_RE.search(ua)
    if m:
        return m.group(1).lower()
    m = _OLD_CHROME_RE.search(ua)
    if m and int(m.group(1)) < _OLDEST_CHROME:
        return "outdated-chrome"
    return None


@app.before_request
def _throttle_crawlers():
    if request.path.startswith(_CRAWLER_EXEMPT):
        return None
    name = _crawler_name(request.headers.get("User-Agent"))
    if name and not _rate_limiter.allow(f"crawler:{name}", _CRAWLER_LIMIT, _CRAWLER_WINDOW):
        resp = make_response("Too many requests. Please slow down.\n", 429)
        resp.headers["Retry-After"] = str(_CRAWLER_WINDOW)
        resp.headers["Content-Type"] = "text/plain"
        return resp
    return None


def _client_ip():
    """Real client IP behind Fly's proxy (X-Forwarded-For), else remote_addr."""
    xff = request.headers.get("X-Forwarded-For", "")
    if xff:
        return xff.split(",")[0].strip()
    return request.remote_addr or "unknown"

SUBFIELD_NAMES = {
    "ethics": "Ethics & Moral Philosophy",
    "applied-ethics": "Applied & Professional Ethics",
    "political": "Political & Social Philosophy",
    "legal": "Philosophy of Law",
    "epistemology": "Epistemology & Philosophy of Mind",
    "metaphysics": "Metaphysics & Logic",
    "science": "Philosophy of Science",
    "aesthetics": "Aesthetics & Philosophy of Art",
    "religion": "Philosophy of Religion & Theology",
    "history": "History of Philosophy",
    "ancient": "Ancient & Medieval Philosophy",
    "modern": "Early Modern Philosophy",
    "continental": "Continental & Phenomenological",
    "feminist": "Feminist Philosophy",
    "non-western": "Non-Western & Comparative",
}

BASE_URL = "https://philreviews.org"


@app.context_processor
def inject_globals():
    return {"SUBFIELD_NAMES": SUBFIELD_NAMES, "BASE_URL": BASE_URL}


@app.template_filter("strip_the")
def strip_the_filter(s):
    """Remove leading 'The ' from journal names for display."""
    return s[4:] if s.startswith("The ") else s


@app.template_filter("url_encode")
def url_encode_filter(s):
    return quote(s, safe="")


def _search_link(title, reviewer, author, journal):
    """A public 'find this review' Google search, used in place of links that
    resolve to a subscription database the public can't reach."""
    parts = []
    if title:
        parts.append('"%s"' % title)
    parts.append(reviewer or author)
    if journal:
        parts.append(journal)
    if not reviewer:
        parts.append("review")
    q = " ".join(p for p in parts if p).strip()
    return "https://www.google.com/search?q=" + quote_plus(q)


def _is_database_link(link):
    """True for a link into a subscription database the public cannot open."""
    return bool(link) and "ebsco.com" in link


_NO_PAGE = {"", "-", "0", "x"}


def citation_text(date, cite):
    """'vol. 33, no. 2 (1971), pp. 385–388' from a staged volume/issue/pages.

    Empty unless there is a volume, an issue or a page to print: the year on
    its own is already on the row.
    """
    if not cite:
        return ""
    where = []
    if cite.get("volume"):
        where.append("vol. " + cite["volume"])
    if cite.get("issue"):
        where.append("no. " + cite["issue"].replace("-", "–"))
    start, end = (cite.get("page_start") or "").strip(), (cite.get("page_end") or "").strip()
    pages = ""
    if start.lower() not in _NO_PAGE:
        pages = f"pp. {start}–{end}" if end and end != start else f"p. {start}"
    if not where and not pages:
        return ""
    text = ", ".join(where)
    year = (date or "")[:4]
    if year.isdigit():
        text = f"{text} ({year})" if text else f"({year})"
    return ", ".join(p for p in (text, pages) if p)


def publication_date(value):
    """Return a display label and a valid full date for structured data, if known."""
    raw = (value or "").strip()
    if not raw:
        return "", None
    today = date.today()
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", raw):
        try:
            day = date.fromisoformat(raw)
        except ValueError:
            pass
        else:
            return (raw + " (future issue)" if day > today else raw), raw
    if not re.match(r"[0-9]{4}", raw) or raw.startswith("0000"):
        return "", None
    year = int(raw[:4])
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}(-00)?", raw) and 1 <= int(raw[5:7]) <= 12:
        month = date(year, int(raw[5:7]), 1)
        label = month.strftime("%B ") + raw[:4]
        return (label + " (future issue)" if month > today else label), None
    return (raw[:4] + " (future issue)" if year > today.year else raw[:4]), None


def normalize(record, cite=None):
    """Convert a DB row dict to the API response format.

    `cite` is the row's entry from db.citations_for_links(), if it has one.
    """
    author = " ".join(
        filter(None, [record.get("book_author_first_name", ""),
                      record.get("book_author_last_name", "")])
    )
    reviewer = " ".join(
        filter(None, [record.get("reviewer_first_name", ""),
                      record.get("reviewer_last_name", "")])
    )
    link = record.get("review_link") or ""
    # Some older records store the fallback search itself.
    link_search = bool(re.match(r"^https?://(?:www\.)?google\.com/search(?:[/?#]|$)", link, re.I))
    citation = ""
    if _is_database_link(link):
        # These links resolve to a subscription database (no public access):
        # never expose the original link in the UI or the raw API. Print where
        # the review appeared instead, or failing that offer a Google search.
        citation = citation_text(record.get("publication_date", ""), cite)
        if citation:
            link = ""
        else:
            link = _search_link(record.get("book_title", ""), reviewer, author,
                                record.get("publication_source", ""))
            link_search = True
    elif not link and record.get("doi"):
        link = f"https://doi.org/{record['doi']}"

    return {
        "id": record.get("id"),
        "title": record.get("book_title", ""),
        "work_title": db.split_symposium_label(record.get("book_title"))[0],
        "contribution": record.get("contribution_title") or "",
        "author": author,
        "reviewer": reviewer,
        "journal": record.get("publication_source", ""),
        "date": record.get("publication_date", ""),
        "date_label": publication_date(record.get("publication_date"))[0],
        "link": link,
        "link_search": link_search,
        "citation": citation,
        "summary": record.get("review_summary", ""),
        "access": db.display_access(record.get("access_type")),
        "type": db.display_type(record.get("entry_type")),
        "symposium_group": record.get("symposium_group", ""),
        "subfield": record.get("subfield_primary") or "",
        "subfield2": record.get("subfield_secondary") or "",
    }


@app.template_filter("review_link_kind")
def review_link_kind(item):
    if item["link_search"]:
        return "lookup"
    return "symposium" if item["type"] == "symposium" else "review"


def normalize_rows(rows):
    """normalize() a list of rows, looking up citations for the ones that need them."""
    cites = db.citations_for_links(
        [r.get("review_link") for r in rows if _is_database_link(r.get("review_link") or "")])
    return [normalize(r, cites.get(r.get("review_link") or "")) for r in rows]


#: A book page gets a count badge, is listed in the sitemap and left open to
#: indexing only when the book has at least this many reviews. Search Console
#: on 2026-10-11 showed none of 155,000 book pages indexed after three weeks:
#: nothing linked to them, and four in five were a single review restated.
BOOK_PAGE_MIN_REVIEWS = 2


def count_label(entries, contributions=0):
    """"13 reviews, 11 symposium contributions": the two are never added together."""
    reviews = entries - contributions
    parts = []
    if reviews or not contributions:
        parts.append(f"{reviews:,} review{'' if reviews == 1 else 's'}")
    if contributions:
        parts.append(f"{contributions:,} symposium contribution{'' if contributions == 1 else 's'}")
    return ", ".join(parts)


def reviewer_parts(printed, links):
    """The reviewer field cut into [text, page or None], to link each person in it.

    The words stay exactly as printed. A name that cannot be found in them is
    left unlinked.
    """
    def letters(text):
        return re.sub(r"[\W_]+", "", text).casefold()
    if len(links) == 1 and letters(links[0][0]) == letters(printed):
        return [[printed, links[0][1]]]
    parts, rest = [], printed
    for shown, page in links:
        m = re.search(r"[\W_]*".join(map(re.escape, re.findall(r"[^\W_]+", shown))) + r"(?![^\W_])\.?", rest)
        if m:
            parts += [[rest[:m.start()], None], [m.group(0), page]]
            rest = rest[m.end():]
    return [p for p in [*parts, [rest, None]] if p[0]]


#: Languages a reviewed edition can be in; translations.json uses these codes.
EDITION_LANGUAGES = {
    "tr": "Turkish", "ro": "Romanian", "sl": "Slovenian", "sr": "Serbian", "el": "Greek",
    "en": "English", "de": "German", "fr": "French", "es": "Spanish", "it": "Italian", "pt": "Portuguese",
    "nl": "Dutch", "la": "Latin", "pl": "Polish", "cs": "Czech", "sk": "Slovak", "hr": "Croatian",
    "lt": "Lithuanian", "ru": "Russian", "sv": "Swedish", "da": "Danish", "no": "Norwegian",
    "fi": "Finnish", "hu": "Hungarian", "ca": "Catalan", "ja": "Japanese", "zh": "Chinese",
    "he": "Hebrew", "gl": "Galician", "bg": "Bulgarian", "sh": "Serbo-Croatian",
}


def with_book_links(rows):
    """normalize() a page of rows and attach each row's book page, if it has one."""
    links = db.book_links_for_reviews([r.get("book_key") for r in rows],
                                      min_reviews=1)
    people = db.reviewer_links([r.get("id") for r in rows])
    editions = db.editions_of([r.get("book_key") for r in rows if r.get("edition_key")])
    out = []
    for r, item in zip(rows, normalize_rows(rows)):
        item["reviewer_parts"] = reviewer_parts(item["reviewer"], people.get(r.get("id"), []))
        slug, n, contributions = links.get(r.get("book_key") or "", (None, 0, 0))
        item["work_slug"] = slug  # navigation and alerts include singletons
        item["book_slug"] = slug if n >= BOOK_PAGE_MIN_REVIEWS else None
        item["book_reviews"] = n
        item["book_counts"] = count_label(n, contributions)
        # The name of the work, where this review is of a translation of it.
        main = editions.get(r.get("book_key"), [None])[0]
        own = next((e for e in editions.get(r.get("book_key"), []) if e["key"] == r["edition_key"]), None)
        item["translation_of"] = main["title"] if own and own["language"] != main["language"] else ""
        out.append(item)
    return out


def review_page(result):
    """Use the same public fields, book links and symposium peers in HTML and JSON."""
    reviews = with_book_links(result["reviews"])

    groups = {r["symposium_group"] for r in reviews
              if r["type"] == "symposium" and r["symposium_group"]}
    peers = db.get_symposium_peers_batch(groups)
    contributions = {g: normalize_rows(rows) for g, rows in peers.items()}
    for rev in reviews:
        group = rev["symposium_group"]
        if rev["type"] == "symposium" and group in contributions:
            rev["peers"] = [p for p in contributions[group] if p["id"] != rev["id"]]
    # As on the book page: a contribution is one of several on the same book.
    on_book = Counter((r["symposium_group"], r["book_key"])
                      for rows in peers.values() for r in rows)
    for raw, rev in zip(result["reviews"], reviews):
        rev["contributes"] = (rev["type"] == "symposium" and
                              on_book[(raw.get("symposium_group"), raw.get("book_key"))] > 1)

    return {
        "reviews": reviews,
        "total": result["total"],
        "page": result["page"],
        "per_page": result["per_page"],
        "total_pages": result["total_pages"],
        **({"review_total": result["review_total"]} if "review_total" in result else {}),
    }


# --- Main pages ---

@app.route("/")
def index():
    meta = db.get_metadata()
    # Server-render the first page of recent reviews so the homepage has
    # crawlable, no-JS-usable content (the JS re-renders on load).
    result = db.search_reviews(sort="date", sort_dir="desc", page=1, per_page=25)
    initial = review_page(result)
    return render_template(
        "index.html",
        total=meta["total"],
        journal_count=len(meta["journals"]),
        min_year=meta["min_year"],
        max_year=meta["max_year"],
        initial_reviews=initial["reviews"], initial_page=initial,
        question=_with_week_label(db.get_current_question()),
    )


def _with_week_label(q):
    if q:
        from datetime import date
        q["week_label"] = date.fromisoformat(q["week_of"]).strftime("%B %-d, %Y")
    return q


@app.route("/question/<int:qid>")
def question_page(qid):
    """One Question of the Week. Picking a choice (?pick=N) reveals the answer;
    ?pick=-1 reveals it without a guess."""
    q = _with_week_label(db.get_question(qid))
    if not q:
        abort(404)
    picked = request.args.get("pick", type=int)
    if picked is not None and not -1 <= picked <= 3:
        picked = -1
    return render_template("question.html", q=q, picked=picked)


@app.route("/questions")
def questions_archive():
    return render_template("question.html", q=None, picked=None,
                           questions=[_with_week_label(x) for x in db.get_published_questions()])


def _year_before(day):
    return (day.replace(day=28) if (day.month, day.day) == (2, 29) else day).replace(year=day.year - 1)


def _byline(row):
    return " ".join(x for x in ((row.get("author_first") or "").strip(),
                                (row.get("author_last") or "").strip()) if x)


def _symposium_rows(rows):
    return [{**r, "author": _byline(r), "date": _month_label(r["first_date"]),
             "anchor": db.symposium_anchor(r["symposium_group"])} for r in rows]


@app.route("/discover")
def discover():
    """What is being discussed now, for a reader without a title in mind."""
    subfield = request.args.get("subfield", "")
    if subfield and subfield not in SUBFIELD_NAMES:
        abort(404)
    language = "en" if request.args.get("language") == "en" else ""
    today = date.today()
    until = today.isoformat()
    books = [{**b, "author": _byline(b)}
             for b in db.most_reviewed(_year_before(today).isoformat(), until, subfield, language)]
    resp = make_response(render_template(
        "discover.html", books=books, subfield=subfield, language=language, subfields=SUBFIELD_NAMES,
        subfield_name=SUBFIELD_NAMES.get(subfield, ""),
        symposia=_symposium_rows(db.new_symposia(
            until, subfield, language, since=today.replace(day=1, year=today.year - 5).isoformat())),
        open_reviews=with_book_links(db.recent_open(until, subfield, language)), BASE_URL=BASE_URL))
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


SYMPOSIA_PER_PAGE = 50


@app.route("/symposia")
def symposia_index():
    """Every book symposium, by journal, subfield and year."""
    args = request.args
    q, journal, subfield = (args.get(k, "").strip() for k in ("q", "journal", "subfield"))
    if subfield and subfield not in SUBFIELD_NAMES:
        abort(404)
    lo, hi = args.get("from", type=int), args.get("to", type=int)
    everything = db.all_symposia()
    journals = Counter(s["publication_source"] for s in everything)
    subfields = Counter(c for s in everything for c in s["subfields"])
    years = [int(s["first_date"][:4]) for s in everything if s["first_date"]]
    words = db.book_words(q).split()

    def wanted(s):
        year = int(s["first_date"][:4]) if s["first_date"] else None
        return ((not journal or s["publication_source"] == journal)
                and (not subfield or subfield in s["subfields"])
                and (lo is None or (year is not None and year >= lo))
                and (hi is None or (year is not None and year <= hi))
                and all(w in s["words"] for w in words))

    found = [s for s in everything if wanted(s)]
    pages = max(1, -(-len(found) // SYMPOSIA_PER_PAGE))
    page = min(max(1, args.get("page", 1, type=int)), pages)
    chosen = {k: v for k, v in (("q", q), ("journal", journal), ("subfield", subfield), ("from", lo), ("to", hi))
              if v not in ("", None)}
    resp = make_response(render_template(
        "symposia.html", page_url=lambda n: "/symposia?" + urlencode({**chosen, "page": n}), total=len(found), page=page, total_pages=pages, chosen=chosen,
        symposia=_symposium_rows(found[(page - 1) * SYMPOSIA_PER_PAGE:page * SYMPOSIA_PER_PAGE]),
        journals=sorted(journals.items(), key=lambda j: re.sub(r"^The ", "", j[0]).lower()),
        subfields=[(c, name, subfields[c]) for c, name in SUBFIELD_NAMES.items() if subfields[c]],
        first_year=min(years, default=""), last_year=max(years, default=""), BASE_URL=BASE_URL))
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


def _symposium_count(**which):
    """How many symposia a journal or subfield page can point to."""
    return sum(all(v in s["subfields"] if k == "subfield" else s["publication_source"] == v
                   for k, v in which.items()) for s in db.all_symposia())


def _feed(title, page, items):
    """RSS 2.0. Text outside XML's character set would make the feed unreadable."""
    def x(text):
        return escape(re.sub(r"[^\t\n\r\x20-\uD7FF\uE000-\uFFFD\U00010000-\U0010FFFF]", "", str(text or "")))
    out = ['<?xml version="1.0" encoding="UTF-8"?>',
           '<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom"><channel>',
           f"<title>{x(title)}</title><link>{x(BASE_URL + page)}</link>",
           f'<atom:link href="{x(BASE_URL + quote(request.path))}" rel="self" type="application/rss+xml"/>',
           "<description>Reviews of philosophy books, as PhilReviews indexes them.</description>",
           "<language>en</language><ttl>1440</ttl>"]
    for guid, heading, link, text, added in items:
        try:
            when = format_datetime(datetime.fromisoformat(added).replace(tzinfo=timezone.utc))
        except (TypeError, ValueError):
            when = ""
        out.append(f'<item><title>{x(heading)}</title><link>{x(link)}</link>'
                   f'<guid isPermaLink="false">{x(guid)}</guid><description>{x(text)}</description>'
                   + (f"<pubDate>{when}</pubDate>" if when else "") + "</item>")
    out.append("</channel></rss>")
    resp = make_response("\n".join(out))
    resp.headers["Content-Type"] = "application/rss+xml; charset=utf-8"
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


def _review_feed(title, page, **which):
    rows = db.feed_reviews(_year_before(date.today()).isoformat(), **which)
    items = []
    for raw, r in zip(rows, with_book_links(rows)):
        link = r["link"] if r["link"] and not r["link_search"] else \
            BASE_URL + (f"/book/{r['work_slug']}" if r["work_slug"] else "/")
        by = f"Reviewed by {r['reviewer']} in {r['journal']}" if r["reviewer"] else f"Reviewed in {r['journal']}"
        text = ", ".join(x for x in (by, r["date_label"]) if x)
        if r["contribution"]:
            text += f". “{r['contribution']}”"
        items.append((f"philreviews-{r['id']}", r["title"] + (f", by {r['author']}" if r["author"] else ""),
                      link, text, raw.get("created_at")))
    return _feed(title, page, items)


@app.route("/feed.xml")
def feed_all():
    return _review_feed("PhilReviews: new reviews", "/")


@app.route("/feed/subfield/<code>.xml")
def feed_subfield(code):
    if code not in SUBFIELD_NAMES:
        abort(404)
    return _review_feed(f"PhilReviews: {SUBFIELD_NAMES[code]}", f"/subfield/{code}", subfield=code)


@app.route("/feed/journal/<path:name>.xml")
def feed_journal(name):
    if name not in {j["name"] for j in db.get_metadata()["journals"]}:
        abort(404)
    return _review_feed(f"PhilReviews: {name}", f"/journal/{quote(name, safe='')}", journal=name)


@app.route("/feed/symposia.xml")
def feed_symposia():
    rows = _symposium_rows(db.new_symposia(date.today().isoformat(), limit=30))
    return _feed("PhilReviews: new book symposia", "/discover", [
        (f"philreviews-{r['anchor']}-{r['slug']}", f"Symposium on {r['title']}" + (f", by {r['author']}" if r["author"] else ""),
         f"{BASE_URL}/book/{r['slug']}#{r['anchor']}",
         f"{r['publication_source']}, {r['date']}. {r['pieces']} contributions so far.", r["added"]) for r in rows])


@app.route("/about")
def about():
    meta = db.get_metadata()
    return render_template("about.html", total=meta["total"], sources=len(meta["journals"]))


@app.route("/changelog")
def changelog():
    return render_template("changelog.html")


# --- Redirects for old GitHub Pages URLs ---

@app.route("/index.html")
@app.route("/docs/")
@app.route("/docs/index.html")
def old_index():
    return redirect("/", code=301)


@app.route("/docs/changelog.html")
def old_changelog():
    return redirect("/changelog", code=301)


@app.route("/docs/static/<path:filename>")
def old_static(filename):
    return redirect(f"/static/{filename}", code=301)


# --- Subscription endpoints ---

def _looks_automated(form):
    """Cheap bot checks for the signup forms.

    A flood of ~67 signups/day in Aug 2026 — none ever verified, mostly Gmail
    addresses with dots sprinkled through the local part — burned 80% of the
    daily Resend quota on verification emails nobody asked for. Both forms
    already submit via fetch(), so requiring JS costs real users nothing.

    Returns a short reason string if the submission looks automated, else "".
    """
    # 1. Honeypot: a field hidden from humans; only a bot fills it in.
    if (form.get("website") or "").strip():
        return "honeypot"
    # 2. Proof the page ran our JS and a human paused over the form.
    ts = (form.get("ts") or "").strip()
    if not ts.isdigit():
        return "no-js"
    elapsed = time.time() * 1000 - int(ts)
    if elapsed < 2000:
        return "too-fast"
    if elapsed > 6 * 3600 * 1000:
        return "stale-form"
    return ""


# Backstop so a flood can never exhaust the mail quota again. Resend's free
# tier allows 100/day; the digest needs ~25 of those once a week.
_VERIFY_SEND_CAP_PER_DAY = 40


def _send_confirmation(token=None):
    request_row = db.claim_confirmation(_VERIFY_SEND_CAP_PER_DAY, token)
    if not request_row:
        return False
    kind, reference, email, description = request_row
    try:
        from notify import send_follow_verification_email, send_verification_email
        if kind == "subscriber":
            sent = send_verification_email(email, reference)
        else:
            sent = send_follow_verification_email(email, reference, description)
    except Exception as exc:
        app.logger.error("Confirmation delivery failed (%s)", type(exc).__name__)
        sent = False
    db.finish_confirmation(reference, bool(sent))
    return bool(sent)


def _confirmation_response(token, label):
    if not _send_confirmation(token):
        return jsonify(error="We couldn’t send the confirmation right now. "
                       "Your request is saved for retry. Please try again tomorrow "
                       "if no email arrives."), 503
    return jsonify(ok=True, message=f"Check your email to confirm your {label}. "
                   "If you don't see it, check spam and add updates@philreviews.org to your contacts.")


# Fly runs one threaded worker. Retry on traffic, without delaying a response
# or starting threads at import in the preloaded Gunicorn master.
_retry_lock = threading.Lock()
_next_retry = 0.0


def _retry_confirmation():
    try:
        _send_confirmation()
    except Exception as exc:
        app.logger.error("Could not process pending confirmations (%s)", type(exc).__name__)
    finally:
        _retry_lock.release()


@app.after_request
def _schedule_retry(response):
    global _next_retry
    if (not app.testing and os.environ.get("RETRY_CONFIRMATIONS") == "1" and time.monotonic() >= _next_retry
            and _retry_lock.acquire(blocking=False)):
        _next_retry = time.monotonic() + 60
        try:
            threading.Thread(target=_retry_confirmation, daemon=True).start()
        except RuntimeError:
            _retry_lock.release()
            app.logger.exception("Could not schedule confirmation retry")
    return response


@app.route("/subscribe", methods=["POST"])
def subscribe():
    email = (request.form.get("email") or "").strip().lower()
    if not _valid_email(email):
        return jsonify({"error": "Valid email required"}), 400

    bot = _looks_automated(request.form)
    if bot:
        app.logger.info("subscribe rejected (%s)", bot)
        return jsonify(error="Please reload the page and try again."), 400

    # Rate-limit before generating a token / sending mail: max 5 attempts per IP
    # per hour, and per address max 2 verification emails/hour and 5/day.
    ip = _client_ip()
    if not _rate_limiter.allow(f"sub_ip:{ip}", 5, 3600):
        return jsonify({"error": "Too many requests. Please try again later."}), 429
    if not _rate_limiter.allow(f"sub_email_hr:{email}", 2, 3600) \
            or not _rate_limiter.allow(f"sub_email_day:{email}", 5, 86400):
        return jsonify({"error": "Too many requests for this address. Please try again later."}), 429

    selected = request.form.getlist("subfields")
    if not selected or "all" in selected:
        subfields = "all"
    else:
        valid = set(SUBFIELD_NAMES.keys())
        subfields = ",".join(s for s in selected if s in valid)
        if not subfields:
            subfields = "all"

    token = secrets.token_urlsafe(32)
    db.add_subscriber(email, subfields, token)

    return _confirmation_response(token, "subscription")


@app.route("/verify", methods=["GET", "POST"])
def verify():
    """Two-step confirmation. A GET only renders a page with a confirm button;
    the subscription is activated solely by the POST that button submits.

    Why: corporate mail-security scanners fetch every link in an inbound email,
    which silently completed the old one-click GET flow and produced 'verified'
    subscribers who never opted in (found 2026-08-04 — e.g. addresses at
    valvesoftware.com, wsjbuilding.com). Scanners follow links; they do not
    submit forms.
    """
    token = (request.form.get("token") if request.method == "POST"
             else request.args.get("token", "")) or ""
    if not token:
        abort(404)
    if request.method == "GET":
        if not db.pending_token_exists(token, "subscriber"):
            if db.already_confirmed(token, "subscriber"):
                return render_template("subscribe_ok.html", action="verified")
            abort(404)
        return render_template("confirm.html", token=token, kind="subscription",
                               action_url=url_for("verify"))
    if db.verify_subscriber(token) or db.already_confirmed(token, "subscriber"):
        return render_template("subscribe_ok.html", action="verified")
    abort(404)


@app.route("/unsubscribe")
def unsubscribe():
    token = request.args.get("token", "")
    if token and db.unsubscribe(token):
        return render_template("subscribe_ok.html", action="unsubscribed")
    abort(404)


@app.route("/follow", methods=["POST"])
def follow():
    """Register an alert for new reviews of a specific book or author."""
    email = (request.form.get("email") or "").strip().lower()
    ftype = (request.form.get("type") or "").strip()
    value = (request.form.get("value") or "").strip()
    if not _valid_email(email):
        return jsonify({"error": "Valid email required"}), 400
    slug = (request.form.get("book_slug") or "").strip() if ftype == "book" else ""
    if ftype not in ("book", "author") or (not slug and not (2 < len(value) < 300)):
        return jsonify({"error": "Invalid follow request"}), 400

    bot = _looks_automated(request.form)
    if bot:
        app.logger.info("follow rejected (%s)", bot)
        return jsonify(error="Please reload the page and try again."), 400

    ip = _client_ip()
    if not _rate_limiter.allow(f"fol_ip:{ip}", 10, 3600):
        return jsonify({"error": "Too many requests. Please try again later."}), 429
    if not _rate_limiter.allow(f"fol_email_hr:{email}", 5, 3600) \
            or not _rate_limiter.allow(f"fol_email_day:{email}", 15, 86400):
        return jsonify({"error": "Too many requests for this address. Please try again later."}), 429

    token = secrets.token_urlsafe(32)
    if slug:
        slug = db.get_book_redirect(slug) or slug
        result = db.get_book(slug)
        if not result:
            return jsonify({"error": "Book unavailable. Please refresh your search."}), 400
        book = result["book"]
        author = " ".join(filter(None, (book["author_first"], book["author_last"])))
        value = book["title"] + (f" by {author}" if author else "")
        what = f"reviews of {value}"
    else:
        what = (f"reviews of “{value}” (title match only)" if ftype == "book"
                else f"new reviews of books by {value}")
    status = db.add_follow(email, ftype, value, token, book_slug=slug, description=what)
    if status == "exists":
        return jsonify({"ok": True, "message": f"You're already following {what}."})
    return _confirmation_response(token, "alert")


@app.route("/follow/verify", methods=["GET", "POST"])
def follow_verify():
    """Same two-step confirmation as /verify — see the note there."""
    token = (request.form.get("token") if request.method == "POST"
             else request.args.get("token", "")) or ""
    if not token:
        abort(404)
    if request.method == "GET":
        if not db.pending_token_exists(token, "follow"):
            if db.already_confirmed(token, "follow"):
                return render_template("subscribe_ok.html", action="follow_verified")
            abort(404)
        return render_template("confirm.html", token=token, kind="alert",
                               action_url=url_for("follow_verify"))
    if db.verify_follow(token) or db.already_confirmed(token, "follow"):
        return render_template("subscribe_ok.html", action="follow_verified")
    abort(404)


@app.route("/unfollow")
def unfollow():
    token = request.args.get("token", "")
    if token and db.unfollow(token):
        return render_template("subscribe_ok.html", action="unfollowed")
    abort(404)


# --- Corrections and missing reviews from readers ---
# Saved beside the subscriptions and collected by the laptop's review app
# (scripts/submissions.py). Nothing sent here is published without a decision.
SUGGESTION_KINDS = [
    ("details", "Title, author, reviewer or date"), ("link", "Broken or wrong link"), ("not_review", "Not a review"),
    ("translation", "It is a translation, or has been translated"),
    ("same_book", "The same book is listed twice"), ("open_copy", "A free copy is available"),
    ("people", "Credited to the wrong person, or two people combined"), ("other", "Something else")]
_SUGGESTION_FIELDS = ("book_title", "book_author_first_name", "book_author_last_name", "reviewer_first_name",
                      "reviewer_last_name", "publication_source", "publication_date", "link", "other_book", "relation",
                      "other_language",
                      "source", "comment")
_DOI = re.compile(r"\b(10\.\d{4,9}/[^\s\"<>?#]+)", re.I)


def _entry_option(r, item):
    who = " ".join(filter(None, (r["reviewer_first_name"], r["reviewer_last_name"]))) or "Reviewer not recorded"
    return {"id": r["id"], "first": r["reviewer_first_name"] or "", "last": r["reviewer_last_name"] or "",
            "date": r["publication_date"] or "", "title": r["book_title"] or "",
            "label": f"{who}, {r['publication_source'] or ''}" + (f", {item['date_label']}" if item["date_label"] else "")}


@app.route("/suggest")
def suggest():
    """The correction form for one book or reviewer page."""
    book = person = None
    if request.args.get("book"):
        slug = request.args["book"]
        book = db.get_book(db.get_book_redirect(slug) or slug)
    elif request.args.get("reviewer"):
        person = db.get_person(request.args["reviewer"])
    data = book or person
    if not data or "moved" in data:
        abort(404)
    rows = data["reviews"]
    entries = [_entry_option(r, i) for r, i in zip(rows, normalize_rows(rows))]
    if person:
        for e in entries:
            e["label"] = f"{e['title']} ({e['label'].split(', ', 1)[1]})"
    return render_template("suggest.html", form="correction", kinds=SUGGESTION_KINDS, entries=entries,
                           book=book["book"] if book else None, person=person["person"] if person else None,
                           chosen="translation" if book and request.args.get("about") == "translation" else "",
                           languages=sorted(EDITION_LANGUAGES.items(), key=lambda x: x[1]))


@app.route("/add-review")
def add_review():
    data = db.get_book(request.args.get("book", ""))
    return render_template("suggest.html", form="review", book=data["book"] if data else None, person=None)


@app.route("/suggest", methods=["POST"])
def submit_suggestion():
    form = request.form
    bot = _looks_automated(form)
    if bot:
        app.logger.info("suggestion rejected (%s)", bot)
        return jsonify(error="Please reload the page and try again."), 400
    kind = form.get("kind", "")
    if kind != "add" and kind not in dict(SUGGESTION_KINDS):
        return jsonify(error="Please choose what is wrong."), 400
    email = (form.get("email") or "").strip().lower()
    if email and not _valid_email(email):
        return jsonify(error="That email address doesn’t look right. You can also leave it empty."), 400
    content = {}
    for name in _SUGGESTION_FIELDS:
        value = " ".join((form.get(name) or "").split())
        if len(value) > (2000 if name == "comment" else 500):
            return jsonify(error="One of the answers is too long."), 400
        if value:
            content[name] = value
    link = content.get("link", "")
    doi = _DOI.search(link)
    doi = doi.group(1).rstrip(".,;)").lower() if doi else ""
    if doi and not link.lower().startswith("http"):
        link = content["link"] = "https://doi.org/" + doi
    for name in ("link", "source"):
        if content.get(name) and not re.match(r"https?://[^\s/]+\.[^\s/]+", content[name], re.I):
            return jsonify(error="Links should start with https://" + (" (a DOI is fine too)." if name == "link" else ".")), 400
    if kind in ("add", "link", "open_copy") and not link:
        return jsonify(error="Please give the link" + (" or DOI of the review." if kind == "add" else ".")), 400
    if kind == "translation":
        kind, content["relation"] = "same_book", "translation"
    if content.get("other_language") and content["other_language"] not in EDITION_LANGUAGES:
        return jsonify(error="Please choose the language from the list."), 400
    needed = {"same_book": "other_book", "people": "comment", "other": "comment"}.get(kind)
    if needed and not content.get(needed):
        return jsonify(error="Please give the title of the other one." if needed == "other_book" else "Please tell us what is wrong."), 400
    review_id = form.get("entry", "")
    review_id = int(review_id) if review_id.isdigit() and len(review_id) < 12 else None
    if kind in ("link", "not_review", "open_copy") and not review_id:
        return jsonify(error="Please choose which review you mean."), 400
    if kind == "details" and not any(content.get(n) for n in _SUGGESTION_FIELDS[:-1]) and not content.get("comment"):
        return jsonify(error="Please make the correction in the boxes, or describe it."), 400

    if not _rate_limiter.allow(f"sug_ip:{_client_ip()}", 10, 3600) or not _rate_limiter.allow(f"sug_day:{_client_ip()}", 30, 86400):
        return jsonify(error="That’s a lot of suggestions at once. Please try again later."), 429
    if kind == "add":
        known = db.find_listed(doi, link)
        if known:
            slug = db.book_slug_of(known["book_key"])
            return jsonify(ok=True, message="Good news: we already list that review.", known=f"/book/{slug}" if slug else "")
    where = (form.get("page") or "")[:300]
    if not db.add_submission(kind, content, review_id, where, email):
        return jsonify(error="We’ve had too many suggestions today. Please try again tomorrow."), 429
    return jsonify(ok=True, message="Thank you. Every suggestion is checked by a person before anything changes on the site.")


# --- SEO pages ---

def journal_coverage(held):
    """The years a journal page draws, and what to say about them."""
    years = held["years"]
    if not years:
        return None
    lo, hi = min(years), max(years)
    span = hi - lo + 1
    top = max(sum(v) for v in years.values())
    bars = [{"year": y, "reviews": years.get(y, (0, 0))[0], "contributions": years.get(y, (0, 0))[1],
             "height": round(100 * sum(years.get(y, (0, 0))) / top, 1),
             "label": f"{y}: " + (count_label(sum(years[y]), years[y][1]) if y in years else "nothing indexed")}
            for y in range(lo, hi + 1)]
    decades = Counter()
    for y, v in years.items():
        decades[y // 10 * 10] += sum(v)
    # A few stray early entries make a span look like coverage it is not.
    dated, running, mostly = sum(map(sum, years.values())), 0, lo
    for y in sorted(years):
        running += sum(years[y])
        if running > dated * 0.05:
            mostly = y
            break
    step = next(s for s in (1, 2, 5, 10, 20, 50) if span / s <= 9)
    return {"bars": bars, "top": top, "first": lo, "last": hi, "decades": sorted(decades.items()),
            "ticks": [(y, round(100 * (y - lo + 0.5) / span, 2)) for y in range(lo, hi + 1) if y % step == 0],
            "tick_gap": step, "mostly": mostly if mostly - lo > 15 else None,
            "empty": span - len(years), "span": span}


@app.route("/journal/<path:name>")
def journal_page(name):
    held = db.journal_years(name)
    if held is None:
        abort(404)
    first, last = request.args.get("from", type=int), request.args.get("to", type=int)
    if first is not None or last is not None:
        first, last = (max(1, min(y, 9998)) if y is not None else None for y in (first, last))
    chosen = {k: v for k, v in (("from", first), ("to", last)) if v is not None}
    result = db.get_journal_reviews(name, page=max(1, request.args.get("page", 1, type=int)),
                                    per_page=50, first=first, last=last)
    coverage = journal_coverage(held)
    resp = make_response(render_template(
        "journal.html",
        journal_name=name, journal_id=db.journal_id(name), symposia=_symposium_count(journal=name),
        reviews=with_book_links(result["reviews"]), coverage=coverage, undated=held["undated"],
        counts=count_label(held["reviews"] + held["contributions"], held["contributions"]),
        years=f"{coverage['first']}–{coverage['last']}" if coverage and coverage["span"] > 1 else
              str(coverage["first"]) if coverage else "",
        first=first, last=last, chosen=chosen, total=result["total"],
        page=result["page"], total_pages=result["total_pages"],
        page_url=lambda n: "?" + urlencode({**chosen, "page": n}),
    ))
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


@app.route("/subfield/<code>")
def subfield_page(code):
    if code not in SUBFIELD_NAMES:
        abort(404)
    page = max(1, request.args.get("page", 1, type=int))
    result = db.get_subfield_reviews(code, page=page, per_page=50)
    if result is None:
        abort(404)
    reviews = with_book_links(result["reviews"])
    # Top journals for this subfield
    meta = db.get_metadata()
    top_journals = []
    for j in meta["journals"]:
        if len(top_journals) >= 10:
            break
        top_journals.append(j)
    resp = make_response(render_template(
        "subfield.html",
        subfield_code=code,
        subfield_name=SUBFIELD_NAMES[code], symposia=_symposium_count(subfield=code),
        reviews=reviews,
        total=result["total"],
        page=result["page"],
        total_pages=result["total_pages"],
        top_journals=top_journals,
    ))
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


@app.route("/search")
def search_page():
    """Server-rendered search, so a query has a crawlable, shareable URL.

    The JS front end stays as-is for interactive filtering; this exists so a
    result set can be linked to and indexed, which a fragment (#q=) cannot be.
    """
    q = (request.args.get("q") or "").strip()[:200]
    page = max(1, request.args.get("page", 1, type=int))
    if not q:
        return redirect("/", code=302)

    result = db.search_reviews(q=q, sort="relevance", page=page, per_page=50)
    reviews = with_book_links(result["reviews"])

    total = result["total"]
    total_pages = max(1, (total + 49) // 50)
    heading = f'Reviews matching \u201c{q}\u201d'
    return render_template(
        "search.html", q=q, heading=heading, reviews=reviews, total=total,
        page=min(page, total_pages), total_pages=total_pages,
        corpus=db.get_total_reviews(), sources=db.count_sources(),
        BASE_URL=BASE_URL)


def _month_of(rows, items):
    """When a symposium began."""
    ids = {e["id"] for e in items}
    return _month_label(min((r.get("publication_date") or "" for r in rows if r["id"] in ids), default=""))


def _month_label(raw):
    """"July 2014". January 1 is how a bare year is stored."""
    m = re.match(r"(\d{4})(?:-(\d\d))?(?:-(\d\d))?", raw)
    if not m:
        return ""
    year, month, day = m.groups()
    if not month or not 1 <= int(month) <= 12 or (month, day) == ("01", "01"):
        return year
    return f"{date(int(year), int(month), 1):%B} {year}"


def _contribution_order(entry):
    """Introduction, précis, the contributors, then the author's replies."""
    role = entry["role"]
    rank = (0 if "Introduction" in role or role == "Symposium" else 1 if role in ("Précis", "Precis")
            else 3 if "Reply" in role else 4 if role else 2)
    return rank, entry["id"]


@app.route("/book/<slug>")
def book_page(slug):
    """Every review of one book.

    This is the unit people actually search for ("reviews of X"), and unlike a
    per-review page it has real content: we hold no review text, so 227k
    one-line review pages would read as thin/doorway content (audit 2026-09-21).
    """
    data = db.get_book(slug)
    if not data:
        moved = db.get_book_redirect(slug)
        if moved:
            # The address of a translation opens on the reviews of that translation.
            language = db.edition_language(slug)
            return redirect(f"/book/{moved}" + (f"#edition-{language}" if language else ""), code=301)
        abort(404)
    book, rows = data["book"], data["reviews"]
    editions = db.editions_of([book["book_key"]]).get(book["book_key"], [])
    main_language = editions[0]["language"] if editions else ""
    edition_of = {e["key"]: e for e in editions}
    languages = Counter()

    entries, seen_subfields, groups = [], [], {}
    people = db.reviewer_links([r["id"] for r in rows])
    for r, item in zip(rows, normalize_rows(rows)):
        reviewer = " ".join(x for x in ((r.get("reviewer_first_name") or "").strip(),
                                        (r.get("reviewer_last_name") or "").strip()) if x)
        entry = {
            "reviewer": reviewer,
            "reviewer_parts": reviewer_parts(reviewer, people.get(r["id"], [])),
            "journal": r.get("publication_source") or "",
            "date": item["date_label"],
            "access": item["access"],
            # normalize() never hands back a subscription-database link
            "link": item["link"],
            "link_search": item["link_search"],
            "type": item["type"],
            "citation": item["citation"],
            "role": db.split_symposium_label(r.get("book_title"))[1],
            "title": item["contribution"],
            "id": r["id"],
        }
        if editions:
            language = edition_of[r["edition_key"]]["language"]
            languages[language] += 1
            entry["language"] = language
            if language != main_language:
                entry["edition"] = {"name": EDITION_LANGUAGES.get(language, language),
                                    "title": item["work_title"]}
        entries.append(entry)
        if item["type"] == "symposium" and r.get("symposium_group"):
            groups.setdefault(r["symposium_group"], []).append(entry)
        for code in (r.get("subfield_primary"), r.get("subfield_secondary")):
            if code and code in SUBFIELD_NAMES and code not in seen_subfields:
                seen_subfields.append(code)

    # One contribution is not a symposium on this book: list it with the reviews.
    symposia = [{"anchor": db.symposium_anchor(g), "journal": items[0]["journal"],
                 "date": _month_of(rows, items), "entries": sorted(items, key=_contribution_order), "size": len(items)}
                for g, items in groups.items() if len(items) > 1]
    grouped = {e["id"] for s in symposia for e in s["entries"]}
    reviews = [e for e in entries if e["id"] not in grouped]

    byline = " ".join(x for x in ((book.get("author_first") or "").strip(),
                                  (book.get("author_last") or "").strip()) if x)
    parts = []
    if reviews or not symposia:
        parts.append(f"{len(reviews):,} review{'' if len(reviews) == 1 else 's'}")
    if symposia:
        k = len(grouped)
        parts.append(("1 symposium" if len(symposia) == 1 else f"{len(symposia)} symposia")
                     + f" ({k} contributions)")
    review_count_text = " and ".join(parts)
    lo, hi = (book.get("first_year") or ""), (book.get("last_year") or "")
    years = lo if lo and lo == hi else (f"{lo}–{hi}" if lo and hi else "")

    also_by, namesakes = [], []
    if book.get("author_last"):
        first, last = book.get("author_first"), book["author_last"]
        also_by = db.get_books_by_author(first, last, exclude_slug=slug)
        namesakes = db.other_authors(first, last)

    jsonld = {
        "@context": "https://schema.org",
        "@type": "Book",
        "name": book["title"],
        "url": f"{BASE_URL}/book/{book['slug']}",
    }
    # One title for each other language, the most reviewed.
    also_as = {}
    for e in editions[1:]:
        if e["language"] != main_language:
            also_as.setdefault(e["language"], (EDITION_LANGUAGES.get(e["language"], e["language"]), e["title"]))
    if also_as:
        jsonld["alternateName"] = [title for _, title in also_as.values()]
    if byline:
        jsonld["author"] = {"@type": "Person", "name": byline}
    # Not schema.org "Review": Google reads that as a star-rating snippet and
    # reports every page as broken, since these reviews carry no ratings.
    graph = []
    for r, raw in zip(entries, rows):
        node = {
            "@type": "Article",
            "isPartOf": {"@type": "Periodical", "name": r["journal"]},
        }
        if r["title"]:
            node["name"] = r["title"]
        if r["reviewer"]:
            node["author"] = {"@type": "Person", "name": r["reviewer"]}
        _, iso = publication_date(raw.get("publication_date"))
        if iso:
            node["datePublished"] = iso
        if r["link"] and not r["link_search"]:
            node["url"] = r["link"]
        graph.append(node)
    if graph:
        jsonld["subjectOf"] = graph

    return render_template(
        "book.html", book=book, reviews=reviews, symposia=symposia, byline=byline,
        # Offered only where it would change what is shown.
        open_count=(n_open if 0 < (n_open := sum(e["access"] == "Open" for e in entries)) < len(entries) else 0),
        review_count_text=review_count_text, years=years,
        subfields=[(c, SUBFIELD_NAMES[c]) for c in seen_subfields],
        also_as=list(also_as.values()),
        also_titles={code: title for code, (_, title) in also_as.items()},
        languages=[(code, EDITION_LANGUAGES.get(code, code), n) for code, n in
                   sorted(languages.items(), key=lambda x: (x[0] != main_language, -x[1]))]
        if len(languages) > 1 else [],
        also_by=also_by, namesakes=namesakes, jsonld=json.dumps(jsonld, ensure_ascii=False),
        indexable=len(entries) >= BOOK_PAGE_MIN_REVIEWS,
        count_label=count_label, BASE_URL=BASE_URL)


@app.route("/reviewer/<slug>")
def reviewer_page(slug):
    """What was published under one printed name. Not a claim about who that is."""
    data = db.get_person(slug)
    if not data:
        abort(404)
    if "moved" in data:   # temporary: which spelling leads can change
        return redirect(f"/reviewer/{data['moved']}", code=302)
    person, reviews, contributions, own = data["person"], [], [], []
    for raw, item in zip(data["reviews"], with_book_links(data["reviews"])):
        item["role"] = db.split_symposium_label(raw["book_title"])[1]
        (own if raw["own"] else contributions if item["type"] == "symposium" else reviews).append(item)
    years = person["first_year"]
    if years and person["last_year"] != years:
        years += "–" + person["last_year"]
    bare = re.sub(r" \(to \d{4}\)$", "", person["name"])
    fields = Counter(r["subfield_primary"] for r in data["reviews"] if r["subfield_primary"] in SUBFIELD_NAMES)
    resp = make_response(render_template(
        "reviewer.html", person=person, name=f"{bare} ({years})" if bare != person["name"] else bare, bare=bare,
        reviews=reviews, contributions=contributions, own=own, years=years,
        also=[n["shown"] for n in data["names"] if n["shown"] != person["name"]],
        similar=db.similar_people(slug, data["names"]),
        counts=count_label(len(reviews) + len(contributions), len(contributions)),
        fields=[(c, SUBFIELD_NAMES[c]) for c, _ in fields.most_common(4)],
        indexable=len(reviews) + len(contributions) >= REVIEWER_SITEMAP_MIN, BASE_URL=BASE_URL))
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


#: Names with fewer reviews have a page but are not offered to search engines.
REVIEWER_SITEMAP_MIN = 3


def _lastmod(day):
    """The day a page last gained something, so a crawler knows which to visit again."""
    return f"<lastmod>{day}</lastmod>" if re.fullmatch(r"\d{4}-\d{2}-\d{2}", day or "") else ""


@app.route("/sitemap-reviewers.xml")
def sitemap_reviewers():
    urls = "".join(f"<url><loc>{BASE_URL}/reviewer/{quote(slug)}</loc>{_lastmod(day)}<priority>0.5</priority></url>"
                   for slug, day in db.people_for_sitemap(REVIEWER_SITEMAP_MIN))
    resp = make_response('<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
                         + urls + "</urlset>")
    resp.headers["Content-Type"] = "application/xml"
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


@app.route("/journals")
def journals_index():
    meta = db.get_metadata()
    journals = sorted(meta["journals"], key=lambda j: j["name"].replace("The ", "").lower())
    resp = make_response(render_template("journals_index.html", journals=journals))
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


@app.route("/subfields")
def subfields_index():
    meta = db.get_metadata()
    subfields = meta["subfields"]
    resp = make_response(render_template("subfields_index.html", subfields=subfields))
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


@app.route("/robots.txt")
def robots_txt():
    resp = make_response("User-agent: *\nDisallow: /suggest\nDisallow: /add-review\nAllow: /\n\nSitemap: https://philreviews.org/sitemap.xml\n")
    resp.headers["Content-Type"] = "text/plain"
    return resp


# One sitemap file holds 50,000 URLs; there are ~155k book pages, so
# /sitemap.xml is now an index and the URLs live in the files it names.
SITEMAP_PAGE_SIZE = 45000


@app.route("/sitemap.xml")
def sitemap_index():
    n_books = db.count_books(min_reviews=BOOK_PAGE_MIN_REVIEWS)
    pages = (n_books + SITEMAP_PAGE_SIZE - 1) // SITEMAP_PAGE_SIZE
    xml = ['<?xml version="1.0" encoding="UTF-8"?>',
           '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">',
           f'<sitemap><loc>{BASE_URL}/sitemap-pages.xml</loc></sitemap>',
           f'<sitemap><loc>{BASE_URL}/sitemap-reviewers.xml</loc></sitemap>']
    for i in range(1, pages + 1):
        xml.append(f'<sitemap><loc>{BASE_URL}/sitemap-books-{i}.xml</loc></sitemap>')
    xml.append('</sitemapindex>')
    resp = make_response("\n".join(xml))
    resp.headers["Content-Type"] = "application/xml"
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


@app.route("/sitemap-books-<int:part>.xml")
def sitemap_books(part):
    """Book pages, most-reviewed first so crawl budget lands on the best ones."""
    if part < 1:
        abort(404)
    rows = db.get_books_for_sitemap(
        min_reviews=BOOK_PAGE_MIN_REVIEWS,
        limit=SITEMAP_PAGE_SIZE, offset=(part - 1) * SITEMAP_PAGE_SIZE)
    if not rows:
        abort(404)
    xml = ['<?xml version="1.0" encoding="UTF-8"?>',
           '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">']
    for r in rows:
        # a book reviewed many times is a better landing page than a singleton
        priority = "0.7" if r["review_count"] >= 3 else "0.6"
        xml.append(f'<url><loc>{BASE_URL}/book/{escape(r["slug"])}</loc>{_lastmod(r["changed"])}'
                   f'<changefreq>monthly</changefreq><priority>{priority}</priority></url>')
    xml.append('</urlset>')
    resp = make_response("\n".join(xml))
    resp.headers["Content-Type"] = "application/xml"
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


@app.route("/sitemap-pages.xml")
def sitemap():
    meta = db.get_metadata()
    xml = ['<?xml version="1.0" encoding="UTF-8"?>']
    xml.append('<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">')
    # Homepage
    xml.append(f'<url><loc>{BASE_URL}/</loc><changefreq>daily</changefreq><priority>1.0</priority></url>')
    # Index pages
    xml.append(f'<url><loc>{BASE_URL}/journals</loc><changefreq>weekly</changefreq><priority>0.8</priority></url>')
    xml.append(f'<url><loc>{BASE_URL}/subfields</loc><changefreq>weekly</changefreq><priority>0.8</priority></url>')
    xml.append(f'<url><loc>{BASE_URL}/discover</loc><changefreq>weekly</changefreq><priority>0.8</priority></url>')
    xml.append(f'<url><loc>{BASE_URL}/symposia</loc><changefreq>weekly</changefreq><priority>0.8</priority></url>')
    xml.append(f'<url><loc>{BASE_URL}/about</loc><changefreq>monthly</changefreq></url>')
    xml.append(f'<url><loc>{BASE_URL}/changelog</loc><changefreq>weekly</changefreq><priority>0.3</priority></url>')
    # Subfield pages
    for code in SUBFIELD_NAMES:
        xml.append(f'<url><loc>{BASE_URL}/subfield/{escape(code)}</loc><changefreq>weekly</changefreq><priority>0.7</priority></url>')
    # Journal pages
    for j in meta["journals"]:
        encoded = quote(j["name"], safe="")
        xml.append(f'<url><loc>{BASE_URL}/journal/{encoded}</loc><changefreq>weekly</changefreq><priority>0.6</priority></url>')
    xml.append('</urlset>')
    resp = make_response("\n".join(xml))
    resp.headers["Content-Type"] = "application/xml"
    resp.headers["Cache-Control"] = "public, max-age=3600"
    return resp


# --- API ---

# Generous enough that no human — or our own front end, which fires a request
# per filter change — will ever reach it, but it turns "pull the whole database
# in ~910 requests" into a crawl. The limiter is per-process and we run a single
# gunicorn worker; this becomes per-worker if that ever changes.
_API_RATE_LIMIT = 120
_API_RATE_WINDOW = 60


@app.route("/api/reviews", methods=["GET", "POST"])
def api_reviews():
    if not _rate_limiter.allow(f"api:{_client_ip()}", _API_RATE_LIMIT, _API_RATE_WINDOW):
        resp = jsonify({"error": "Too many requests. Please slow down."})
        resp.status_code = 429
        resp.headers["Retry-After"] = str(_API_RATE_WINDOW)
        return resp

    # Large selections use a form body to respect the HTTP request-line limit.
    args = request.form if request.method == "POST" else request.args
    q = args.get("q", "").strip() or None
    title = args.get("title", "").strip() or None
    author = args.get("author", "").strip() or None
    reviewer = args.get("reviewer", "").strip() or None

    journals = None
    exclude = "omit" in args
    if "j" in args or exclude or "journals" in args:
        sources = db.get_metadata()["journals"]
        names = {j["id"]: j["name"] for j in sources}
        if "j" in args or exclude:
            ids = list(dict.fromkeys(args.getlist("omit" if exclude else "j")))
            if exclude and "j" in args:
                return jsonify(error="Conflicting journal filters"), 400
            journals = [names[i] for i in ids if i in names]
            if len(journals) != len(ids):
                journals, exclude = [], False
        else:
            journals = db.legacy_journals(args.get("journals", "").strip(), set(names.values()))

    subfield_str = args.get("subfield", "").strip()
    subfields = [s for s in subfield_str.split(",") if s] if subfield_str else None

    language_str = args.get("language", "").strip()
    languages = [x for x in language_str.split(",") if x] if language_str else None

    year_from = args.get("year_from", type=int)
    year_to = args.get("year_to", type=int)
    if year_from is not None:
        year_from = max(1800, min(year_from, 2100))
    if year_to is not None:
        year_to = max(1800, min(year_to, 2100))
    access = args.get("access", "").strip() or None
    entry_type = args.get("type", "").strip() or None

    sort = args.get("sort", "date")
    if sort not in ("relevance", "added", "date", "title", "author", "reviewer", "journal"):
        sort = "date"
    sort_dir = args.get("sort_dir", "desc")
    if sort_dir not in ("asc", "desc"):
        sort_dir = "desc"
    page = max(1, args.get("page", 1, type=int))
    per_page = max(1, min(args.get("per_page", 25, type=int), 250))

    grouped = args.get("group") == "book"
    if journals == [] or subfield_str == "-" or language_str == "-" or entry_type == "-":
        return jsonify(reviews=[], total=0, page=1, per_page=per_page, total_pages=1,
                       **({"review_total": 0} if grouped else {}))

    result = db.search_reviews(
        group_by_book=grouped, exclude_journals=exclude, q=q, title=title, author=author, reviewer=reviewer,
        journals=journals, subfields=subfields,
        year_from=year_from, year_to=year_to,
        access=access, entry_type=entry_type, languages=languages,
        sort=sort, sort_dir=sort_dir, page=page, per_page=per_page,
    )

    resp = jsonify(review_page(result))
    resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.route("/api/metadata")
def api_metadata():
    meta = db.get_metadata()
    resp = jsonify(meta)
    resp.headers["Cache-Control"] = "public, max-age=600"
    return resp


@app.route("/health")
def health():
    try:
        count, release_id = db.catalog_status()
        try:
            subs = db.get_verified_subscriber_count()
        except Exception:
            subs = None
        resp = jsonify(status="ok", reviews=count, release_id=release_id, subscribers=subs)
        resp.headers["Cache-Control"] = "no-store"
        return resp
    except Exception:
        app.logger.exception("Catalog readiness check failed")
        return jsonify(status="error"), 503


# Content-Security-Policy, assembled from what the pages actually load:
#   scripts  — our own /static/app.js, GoatCounter's counter, inline blocks
#   styles   — our own stylesheet, Google Fonts, inline style="" attributes
#   fonts    — Google's font CDN
#   connect  — our own /api/*, plus GoatCounter's hit endpoint
# Shipped report-only on 2026-09-21 and enforced on 2026-09-28, after a week's
# reports showed one legitimate gap (GoatCounter's image fallback, now allowed)
# and otherwise only browser extensions: eval, wasm-eval, data: fonts and
# scite.ai's icon font. report-uri stays, so anything enforcement breaks still
# shows up at /csp-status.
_CSP = "; ".join([
    "default-src 'self'",
    "script-src 'self' 'unsafe-inline' https://gc.zgo.at",
    "style-src 'self' 'unsafe-inline' https://fonts.googleapis.com",
    "font-src 'self' https://fonts.gstatic.com",
    # GoatCounter falls back to an image request when sendBeacon is missing
    "img-src 'self' data: https://philreviews.goatcounter.com",
    "connect-src 'self' https://philreviews.goatcounter.com",
    "form-action 'self'",
    "frame-ancestors 'none'",
    "base-uri 'self'",
    "object-src 'none'",
    "report-uri /csp-report",
])
_CSP_HEADER = "Content-Security-Policy"   # was ...-Report-Only until 2026-09-28

_SECURITY_HEADERS = {
    # 1 year; no preload — that list is painful to leave
    "Strict-Transport-Security": "max-age=31536000; includeSubDomains",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "strict-origin-when-cross-origin",
    "Permissions-Policy": "geolocation=(), camera=(), microphone=(), payment=(), usb=()",
    "Cross-Origin-Opener-Policy": "same-origin",
}


# Violations are tallied on the persistent volume, not just the app log. Fly's
# logs rotate, and the weekly sync replaces reviews.db wholesale — so neither
# survives the week we need to watch before enforcing the policy.
CSP_DB_PATH = os.environ.get(
    "CSP_DB_PATH", os.path.join(os.path.dirname(db.SUBSCRIBERS_DB_PATH), "csp_reports.db"))


def _report_location(raw):
    """Exclude query strings, fragments, user info and inline payloads."""
    if not isinstance(raw, str):
        return ""
    if raw in {"inline", "eval", "wasm-eval", "data", "blob", "self"}:
        return raw
    try:
        url = urlsplit(raw)
        if url.scheme in {"https", "http"} and url.hostname:
            return f"{url.scheme}://{url.hostname}{url.path}"[:300]
    except ValueError:
        pass
    return "other"


def _report_directive(raw):
    value = str(raw or "").split()
    return value[0] if value and re.fullmatch(r"[a-zA-Z0-9-]{1,64}", value[0]) else ""


def _csp_store(blocked, directive, document):
    """Record one violation, keeping a count per distinct (directive, blocked)."""
    import sqlite3
    conn = sqlite3.connect(CSP_DB_PATH, timeout=5)
    try:
        conn.execute("""CREATE TABLE IF NOT EXISTS csp_violations (
            directive TEXT NOT NULL, blocked TEXT NOT NULL,
            hits INTEGER NOT NULL DEFAULT 0,
            first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
            sample_document TEXT,
            PRIMARY KEY (directive, blocked))""")
        now = datetime.now(timezone.utc).replace(tzinfo=None).isoformat(timespec="seconds")
        conn.execute("DELETE FROM csp_violations WHERE last_seen < "
                     "strftime('%Y-%m-%dT%H:%M:%S','now','-30 days')")
        conn.execute("""INSERT INTO csp_violations
              (directive, blocked, hits, first_seen, last_seen, sample_document)
              VALUES (?,?,1,?,?,?)
            ON CONFLICT(directive, blocked) DO UPDATE SET
              hits = hits + 1, last_seen = excluded.last_seen""",
            (directive, blocked, now, now, document))
        conn.commit()
    finally:
        conn.close()


@app.route("/csp-report", methods=["POST"])
def csp_report():
    """Collect CSP violation reports (kept after enforcement, via report-uri).

    Rate limited per IP: a report endpoint is an open write path, and browsers
    send one report per blocked resource per page view.
    """
    if not _rate_limiter.allow(f"csp:{_client_ip()}", 20, 3600):
        return "", 204
    try:
        payload = request.get_json(force=True, silent=True) or {}
        report = payload.get("csp-report", payload)
        if isinstance(report, dict) and report.get("violated-directive"):
            _csp_store(_report_location(report.get("blocked-uri")),
                       _report_directive(report.get("violated-directive")),
                       _report_location(report.get("document-uri")))
    except Exception as exc:
        app.logger.error("could not record CSP violation (%s)", type(exc).__name__)
    return "", 204


@app.route("/csp-status")
def csp_status():
    """Summary of collected violations, so the policy can be judged remotely."""
    import sqlite3
    enforcing = _CSP_HEADER == "Content-Security-Policy"
    try:
        with closing(sqlite3.connect(CSP_DB_PATH, timeout=5)) as conn:
            conn.row_factory = sqlite3.Row
            rows = [dict(r) for r in conn.execute(
                "SELECT * FROM csp_violations WHERE last_seen >= "
                "strftime('%Y-%m-%dT%H:%M:%S','now','-30 days') ORDER BY hits DESC LIMIT 50")]
    except Exception:
        rows = []
    # Also scrub reports saved by older releases before returning them.
    for row in rows:
        row["sample_document"] = _report_location(row.get("sample_document"))
        row["blocked"] = _report_location(row.get("blocked"))
        row["directive"] = _report_directive(row.get("directive"))
    return jsonify({
        "mode": "enforcing" if enforcing else "report-only",
        "distinct_violations": len(rows),
        "total_hits": sum(r["hits"] for r in rows),
        "violations": rows,
        "verdict": (("Enforcing. Nothing blocked so far." if not rows else
                     "Enforcing. Check the entries below for anything legitimate being blocked;"
                     " extension noise (eval, wasm-eval, data: fonts) is expected.")
                    if enforcing else
                    ("No violations recorded — safe to enforce." if not rows
                     else "Review the entries below before enforcing.")),
    })


@app.after_request
def add_cache_headers(response):
    if request.path.startswith("/static/"):
        response.headers["Cache-Control"] = "public, max-age=86400"
    for header, value in _SECURITY_HEADERS.items():
        response.headers.setdefault(header, value)
    # HTML only: a CSP on a JSON body or a font buys nothing
    if response.mimetype == "text/html":
        response.headers.setdefault(_CSP_HEADER, _CSP)
    return response


if __name__ == "__main__":
    app.run(debug=os.environ.get("FLASK_DEBUG") == "1")
