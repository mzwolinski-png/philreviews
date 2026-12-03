#!/usr/bin/env python3
"""Search the Times for every well-reviewed book before its API closes.

The Times is shutting its developer APIs; keys stop working when accounts are
deleted from 4 January 2027. Until then scripts/nyt_daily_backfill.py runs this
each night: it takes the next books (most reviewed first) that have never been
searched on the Times and looks each one up, a night's worth at a time.

It differs from the weekly per-book search in mainstream_review_scraper in
three ways, all because there is no second pass:
  - a hit is inserted as soon as it is found, so a killed run loses nothing;
  - a book is only marked searched when the Times actually answered;
  - only books that already have a Times review are left out (the weekly
    search also skips books reviewed in any other mainstream venue).

Once the key is dead this file and its call in the daily job can be deleted.
"""
import argparse
import os
import re
import sqlite3
import time
from datetime import date, datetime

import db
import mainstream_review_scraper as m
from crossref_scraper import name_case

SOURCES = ("The New York Times", "The New York Times Book Review")
MIN_REVIEWS = 3
DEADLINE = date(2027, 1, 4)

# The key allows about 500 requests a day and 5 a minute. Sunday's 5 AM weekly
# run needs some of the day's allowance for its own Times steps.
NIGHTLY_QUERIES = 460
SUNDAY_QUERIES = 340
QUERY_GAP = 12.5
THROTTLE_WAIT = 65
MAX_ERRORS = 5

# A Times review appears around publication; our earliest academic review
# follows within a few years. A piece dated outside this window around that
# first review may be about another book by or on the same author.
YEARS_BEFORE, YEARS_AFTER = 4, 3

# Roundups carry the same "Review" label as reviews and list each book they
# mention as a keyword, so they pass verification. They are not reviews.
ROUNDUP = re.compile(
    r"\d+ (new|best|notable|great) books|books we (love|loved|recommend)|"
    r"books our editors|editors[’'] choice|paperback row|new (&|and) noteworthy|"
    r"(best|notable) books of|^book club:|gift guide|holiday gift|books to give|"
    r"newly published", re.I)


def nightly_budget(today=None):
    today = today or date.today()
    return SUNDAY_QUERIES if today.weekday() == 6 else NIGHTLY_QUERIES


def remaining_books():
    """Books still to search, most reviewed first."""
    done = set(m.load_state().get("nyt_completed", []))
    books = m.get_candidate_books(MIN_REVIEWS, exclude_venues=SOURCES)
    return [b for b in books if b["key"] not in done]


def _norm(text):
    return re.sub(r"[^a-z0-9]", "", (text or "").lower())


def _same_book(a, b):
    a, b = _norm(a), _norm(b)
    if not a or not b:
        return False
    # One side often carries the subtitle and the other does not.
    return a == b or (min(len(a), len(b)) >= 8 and (a.startswith(b) or b.startswith(a)))


def rows_at(url):
    """(book_title, review_link) of every row at this article, whatever form
    its link was stored in (www or not, with or without a #book fragment)."""
    target = m.normalize_url(url)
    tail = target.split("://", 1)[-1].split("/", 1)[-1][:80]
    if not tail:
        return []
    conn = sqlite3.connect(db.DB_PATH)
    try:
        rows = conn.execute(
            "SELECT book_title, review_link FROM reviews WHERE review_link LIKE ?",
            ("%" + tail + "%",)).fetchall()
    finally:
        conn.close()
    return [r for r in rows if m.normalize_url(r[1] or "") == target]


def place_link(url, book_title):
    """Link to store for this book's review at this article: None when the
    book is already listed there, a #bookN link when the article is already
    listed for other books."""
    here = rows_at(url)
    if not here:
        return m.normalize_url(url)
    if any(_same_book(title, book_title) for title, _ in here):
        return None
    taken = {link for _, link in here}
    n = len(here) + 1
    while f"{m.normalize_url(url)}#book{n}" in taken:
        n += 1
    return f"{m.normalize_url(url)}#book{n}"


def first_review_year(book):
    """Year of our earliest review of the book, ignoring a stray early date:
    one mislabelled row (a 1942 review filed under a 1985 book) would otherwise
    put every real Times review outside the window."""
    conn = sqlite3.connect(db.DB_PATH)
    try:
        years = sorted(int(y) for (y,) in conn.execute(
            "SELECT SUBSTR(publication_date, 1, 4) FROM reviews "
            "WHERE LOWER(book_title) = ? AND LOWER(book_author_last_name) = ? "
            "AND publication_source NOT IN (?, ?)",
            (book["book_title"].lower(), book["book_author_last_name"].lower()) + SOURCES)
            if (y or "").isdigit())
    finally:
        conn.close()
    for i, y in enumerate(years[:-1]):
        if years[i + 1] - y <= YEARS_AFTER:
            return str(y)
    return str(years[0]) if years else (book.get("first_year") or "")


def date_looks_off(book, review_date):
    """True when the piece is dated far from our first review of the book."""
    first, year = first_review_year(book), (review_date or "")[:4]
    if not (first.isdigit() and year.isdigit()):
        return bool(book.get("needs_attribution_check"))
    return not (int(first) - YEARS_BEFORE <= int(year) <= int(first) + YEARS_AFTER)


def _flag(link, book, review_date):
    note = (f'Attribution check: found by searching the Times for "{book["book_title"]}" '
            f'({book["book_author_last_name"]}). The piece is dated '
            f'{(review_date or "")[:4] or "?"}; our first review of the book is from '
            f'{first_review_year(book) or "?"}. Confirm it reviews this book and not '
            f'another by or about the same author.')
    conn = db._connect()
    try:
        row = conn.execute("SELECT id FROM reviews WHERE review_link = ?", (link,)).fetchone()
        if row:
            conn.execute("INSERT INTO review_flags (review_id, note, resolved) VALUES (?,?,0)",
                         (row[0], note))
            conn.commit()
    finally:
        conn.close()
    return bool(row)


def _mark_searched(key, found):
    # Re-read the file each time: the weekly run keeps its own progress there.
    state = m.load_state()
    done = set(state.get("nyt_completed", []))
    done.add(key)
    state["nyt_completed"] = list(done)
    state["total_reviews_found"] = state.get("total_reviews_found", 0) + found
    state["last_run"] = datetime.now().isoformat()
    m.save_state(state)


def _search(searcher, book, pause):
    """Docs for one book; None when the Times will not answer tonight."""
    for attempt in range(3):
        docs = searcher.search(book["book_title"], book["book_author_last_name"])
        if docs is not None or searcher.last_status != 429 or attempt == 2:
            return docs
        pause(THROTTLE_WAIT)   # 429 is also the per-minute limit; wait it out


def run(api_key, max_queries=None, dry_run=False, log=print, pause=time.sleep, searcher=None):
    searcher = searcher or m.NYTSearcher(api_key)
    books = remaining_books()
    budget = nightly_budget() if max_queries is None else max_queries
    st = {"remaining_before": len(books), "searched": 0, "found": 0, "inserted": 0,
          "flagged": 0, "errors": 0, "stopped": ""}
    run_of_errors = 0
    for book in books[:budget]:
        docs = _search(searcher, book, pause)
        if docs is None:
            st["stopped"] = {401: "the key was rejected", 429: "rate limit",
                             403: "daily allowance used up"}.get(
                                 searcher.last_status, f"HTTP {searcher.last_status}")
            break
        if not docs and searcher.last_error:
            # No answer: leave the book for another night.
            st["errors"] += 1
            run_of_errors += 1
            if run_of_errors >= MAX_ERRORS:
                st["stopped"] = f"{MAX_ERRORS} failed requests in a row ({searcher.last_error})"
                break
            pause(QUERY_GAP)
            continue
        run_of_errors = 0
        st["searched"] += 1
        found = 0
        for doc in docs:
            hit = searcher.verify_and_extract(
                doc, book["book_title"], book["book_author_last_name"])
            if not hit or ROUNDUP.search(hit.get("headline") or ""):
                continue
            st["found"] += 1
            link = place_link(hit["review_link"], book["book_title"])
            if not link:
                continue
            log(f'  FOUND "{book["book_title"]}" ({book["book_author_last_name"]}): '
                f'{hit["publication_date"]} {link}')
            if dry_run:
                continue
            db.insert_reviews([{
                "book_title": book["book_title"],
                "book_author_first_name": book["book_author_first_name"],
                "book_author_last_name": book["book_author_last_name"],
                "reviewer_first_name": name_case(hit["reviewer_first_name"]),
                "reviewer_last_name": name_case(hit["reviewer_last_name"]),
                "publication_source": "The New York Times",
                "publication_date": hit["publication_date"],
                "review_link": link,
                "review_summary": "",
                "access_type": "Restricted",
                "doi": "",
                "entry_type": "review",
                "symposium_group": "",
            }])
            found += 1
            if date_looks_off(book, hit["publication_date"]) and \
                    _flag(link, book, hit["publication_date"]):
                st["flagged"] += 1
        st["inserted"] += found
        if not dry_run:
            _mark_searched(book["key"], found)
        pause(QUERY_GAP)
    st["remaining_after"] = st["remaining_before"] - (0 if dry_run else st["searched"])
    return st


def summary(st, today=None):
    days = (DEADLINE - (today or date.today())).days
    text = (f"Times sweep: searched {st['searched']}, inserted {st['inserted']} "
            f"({st['flagged']} flagged), {st['remaining_after']} books left, "
            f"{days} days to the deadline")
    if st["errors"]:
        text += f", {st['errors']} failed requests"
    if st["stopped"]:
        text += f"; stopped early: {st['stopped']}"
    return text


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--limit", type=int, help="books to search (default: a night's worth)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--status", action="store_true", help="count the books left and exit")
    a = ap.parse_args()
    if a.status:
        print(f"{len(remaining_books())} books left; {(DEADLINE - date.today()).days} days to the deadline")
        raise SystemExit
    key = os.environ.get("NYT_API_KEY")
    if not key:
        raise SystemExit("NYT_API_KEY not set")
    print(summary(run(key, max_queries=a.limit, dry_run=a.dry_run)))
