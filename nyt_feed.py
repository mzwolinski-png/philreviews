#!/usr/bin/env python3
"""New Times book reviews from its public Books feeds.

Replaces the weekly Article Search ingest (nyt_backfill.run), whose API the
Times is closing. The feeds hold only the last week or so of items, so this
runs daily from scripts/nyt_daily_backfill.py rather than in the weekly run.

A review is an item headed "Book Review: ‘Title,’ by Author"; roundups, book
club pieces, profiles and videos share the feed and are skipped. Each new
review goes through the same philosophy gate as the other mainstream sources.
"""
import argparse
import json
import os
import re
import xml.etree.ElementTree as ET
from datetime import date
from email.utils import parsedate_to_datetime

import requests

import db
from nyt_backfill import _split_name
from nyt_sweep import rows_at

FEEDS = (
    "https://rss.nytimes.com/services/xml/rss/nyt/Books/Review.xml",
    "https://rss.nytimes.com/services/xml/rss/nyt/Books.xml",
)
UA = "PhilReviews/2.0 (+https://philreviews.org; mailto:mzwolinski@sandiego.edu)"
STATE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                     "scripts", "nyt_feed_state.json")
KEEP_SEEN = 600
DC_CREATOR = "{http://purl.org/dc/elements/1.1/}creator"

_REVIEW = re.compile(r"^\s*Book Reviews?:\s*", re.I)
# ‘Title,’ by Author — the closing mark is sometimes a stray double quote, and
# a title ending in ? or ! has no comma.
_PAIR = re.compile(r"[‘“\"'](.+?)(?:,|(?<=[?!]))[’”\"'] by (.+?)(?=(?:,? and|;|,) [‘“]|$)")


def parse(xml_bytes):
    """Feed XML -> one dict per item."""
    items = []
    for it in ET.fromstring(xml_bytes).iter("item"):
        tags = {}
        for c in it.findall("category"):
            kind = (c.get("domain") or "").rsplit("/", 1)[-1]
            tags.setdefault(kind, []).append((c.text or "").strip())
        items.append({
            "headline": (it.findtext("title") or "").strip(),
            "link": (it.findtext("link") or "").split("?")[0].split("#")[0].strip(),
            "description": (it.findtext("description") or "").strip(),
            "creator": (it.findtext(DC_CREATOR) or "").strip(),
            "pub_date": (it.findtext("pubDate") or "").strip(),
            "books": [re.sub(r"\s*\(Book\)\s*$", "", t) for t in tags.get("nyt_ttl", [])
                      if t.endswith("(Book)")],
            "people": tags.get("nyt_per", []),
        })
    return items


def _author(name, people):
    """(first, last) of the first author named in the headline. The feed's own
    "Last, First" keyword settles where a compound surname begins."""
    name = re.split(r"\s+and\s+|,\s+", name.strip())[0].strip(" .")
    for person in people:
        last, _, first = re.sub(r"\s*\(.*?\)", "", person).partition(",")
        last, first = last.strip(), first.strip()
        if last and name.lower().endswith(last.lower()):
            return (name[:len(name) - len(last)].strip() or first), name[-len(last):]
    parts = name.split()
    return (" ".join(parts[:-1]), parts[-1]) if len(parts) > 1 else ("", name)


def books_reviewed(item):
    """[(title, author_first, author_last)] when the item is a book review."""
    if not _REVIEW.match(item["headline"]):
        return []
    link = item["link"]
    if not re.match(r"https://www\.nytimes\.com/\d{4}/\d{2}/\d{2}/", link):
        return []
    out = []
    for title, by in _PAIR.findall(_REVIEW.sub("", item["headline"])):
        # Headlines give the short title; the keyword has the subtitle too.
        full = [b for b in item["books"] if b.lower().startswith(title.strip().lower())]
        first, last = _author(by, item["people"])
        out.append(((full[0] if full else title).strip(), first, last))
    if not out and 1 <= len(item["books"]) <= 3:
        # A review headed some other way: the keywords still name the books.
        out = [(title, "", "") for title in item["books"]]
    return out


def review_date(item):
    m = re.search(r"/(\d{4})/(\d{2})/(\d{2})/", item["link"])
    if m:
        return "-".join(m.groups())
    try:
        return parsedate_to_datetime(item["pub_date"]).date().isoformat()
    except (TypeError, ValueError):
        return ""


def rows_for(item, gate):
    """Rows to insert for one feed item ([] when it is not a philosophy review)."""
    rows = []
    reviewer_first, reviewer_last = _split_name(item["creator"])
    for title, first, last in books_reviewed(item):
        relevant, primary, secondary = gate(title, f"{first} {last}".strip(),
                                            item["description"])
        if not relevant:
            continue
        rows.append({
            "book_title": title,
            "book_author_first_name": first, "book_author_last_name": last,
            "reviewer_first_name": reviewer_first, "reviewer_last_name": reviewer_last,
            "publication_source": ("The New York Times Book Review"
                                   if "/books/review/" in item["link"]
                                   else "The New York Times"),
            "publication_date": review_date(item),
            "review_link": item["link"] + (f"#book{len(rows) + 1}" if rows else ""),
            "access_type": "Restricted", "entry_type": "review",
            "subfield_primary": primary, "subfield_secondary": secondary,
        })
    return rows


def _load_state():
    try:
        with open(STATE) as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def fetch(url, session=None):
    resp = (session or requests).get(url, headers={"User-Agent": UA}, timeout=30)
    resp.raise_for_status()
    return resp.content


def run(dry_run=False, gate=None, fetch=fetch, log=print):
    if gate is None:
        import anthropic  # noqa: F401 — without it the gate calls everything irrelevant
        from atlantic_scraper import relevance_gate as gate
    state = _load_state()
    seen = list(state.get("seen", []))
    known = set(seen)
    st = {"items": 0, "reviews": 0, "new": 0, "gate_pass": 0, "inserted": 0, "failed_feeds": 0}
    items = {}
    for url in FEEDS:
        try:
            for item in parse(fetch(url)):
                items.setdefault(item["link"], item)
        except (requests.RequestException, ET.ParseError) as e:
            st["failed_feeds"] += 1
            log(f"Times feed {url.rsplit('/', 1)[-1]} failed: {type(e).__name__}: {e}")
    st["items"] = len(items)
    for link, item in items.items():
        if not books_reviewed(item):
            continue
        st["reviews"] += 1
        if link in known or rows_at(link):
            continue
        st["new"] += 1
        rows = rows_for(item, gate)   # a dead gate raises: nothing is marked seen
        if rows:
            st["gate_pass"] += len(rows)
            for r in rows:
                log(f'  + {r["book_title"]} ({r["book_author_last_name"]}), rev. '
                    f'{r["reviewer_first_name"]} {r["reviewer_last_name"]} [{r["publication_date"]}]')
            if not dry_run:
                db.insert_reviews(rows)
                st["inserted"] += len(rows)
        seen.append(link)
        known.add(link)
    if not dry_run:
        state["seen"] = seen[-KEEP_SEEN:]
        if st["failed_feeds"] < len(FEEDS):
            state["last_ok"] = date.today().isoformat()
        with open(STATE, "w") as f:
            json.dump(state, f)
    return st


def days_since_ok(today=None):
    """Days since a feed was last read, or None if it never has been."""
    last = _load_state().get("last_ok")
    if not last:
        return None
    return ((today or date.today()) - date.fromisoformat(last)).days


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--dry-run", action="store_true")
    print(run(dry_run=ap.parse_args().dry_run))
