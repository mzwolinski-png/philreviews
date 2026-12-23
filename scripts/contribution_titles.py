"""Record what each symposium contribution is itself called.

A row's book_title names the book under discussion, so "Kant after Virtue" and
the other pieces in one symposium all read the same. Publishers' records carry
the article's own title; keep it in reviews.contribution_title. "" means the
record was checked and adds nothing ("Précis", the book's own title).
"""
from contextlib import closing
import html
import os
import re
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import requests
import db
import openalex

_PLAIN = re.compile(r"^(?:book |author s |a )?(?:symposium|precis|summary|synopsis|introduction|repl(?:y|ies)|response|"
                    r"comments?|review|discussion)s?(?: symposium)?$")

_SMALL = {"a", "an", "and", "as", "at", "by", "for", "from", "in", "of", "on", "or", "the", "to", "with"}


def clean(raw, book_title):
    """The contribution's title, or "" when it says no more than the row does."""
    text = html.unescape(html.unescape(raw or ""))
    text = re.sub(r"<sup>\s*[\d*†‡]+\s*</sup>", "", text)
    text = re.sub(r"\s+", " ", re.sub(r"</?[a-zA-Z][^>]*>", "", text)).strip()
    # A footnote mark left on the end ("...and Speech1"), never a year.
    text = re.sub(r"(?<=[^\W\d])[*†‡]+$|(?<=[a-z])1$", "", text).strip()
    if text.isupper() and " " in text:
        first, rest = text.split(" ", 1)
        text = first.capitalize() + " " + " ".join(
            w.lower() if w.lower() in _SMALL else w.capitalize() for w in rest.split())
    words = db.book_words(text)
    book = db.book_words(db.split_symposium_label(book_title)[0])
    short = db.book_words(re.split(r"[:?]", db.split_symposium_label(book_title)[0])[0])
    if not words or _PLAIN.match(words):
        return ""
    # A citation of the book, or "Précis of <book>": the role label says that.
    rest = re.sub(r"^(?:book symposium |symposium |a )?(?:precis|summary|synopsis)(?: of)? ", "", words)
    if rest in (book, short) or rest.startswith(book) or (rest != words and rest.startswith(short)):
        return ""
    return text[:300]


def ensure_column(conn):
    if "contribution_title" not in [r[1] for r in conn.execute("PRAGMA table_info(reviews)")]:
        conn.execute("ALTER TABLE reviews ADD COLUMN contribution_title TEXT")


def fill(limit=None):
    """Look up symposium rows that have a DOI and no recorded title. Returns (checked, titled)."""
    with closing(db._connect(timeout=60)) as conn, conn:
        ensure_column(conn)
        rows = conn.execute("""SELECT id, lower(doi), book_title FROM reviews
            WHERE entry_type='symposium' AND contribution_title IS NULL
            AND coalesce(doi,'') != '' ORDER BY id DESC""").fetchall()[:limit]
    checked = titled = 0
    for start in range(0, len(rows), 50):
        batch = [r for r in rows[start:start + 50] if not set("|,") & set(r[1])]
        if not batch:
            continue
        params = {"filter": "doi:" + "|".join(r[1] for r in batch), "per-page": 100, "select": "doi,title"}
        if os.environ.get("OPENALEX_API_KEY"):
            params["api_key"] = os.environ["OPENALEX_API_KEY"]
        try:
            resp = requests.get("https://api.openalex.org/works", params=params, timeout=60,
                                headers={"User-Agent": "PhilReviews/2.0 (+https://philreviews.org)"})
            resp.raise_for_status()
            found = {(w.get("doi") or "").lower().replace("https://doi.org/", ""): w.get("title") or ""
                     for w in resp.json()["results"]}
        except (requests.RequestException, ValueError, KeyError) as exc:
            # Never print the exception: its URL carries the API key.
            print("contribution titles: lookup failed", type(exc).__name__)
            break
        updates = [(clean(found[doi], title), rid) for rid, doi, title in batch if found.get(doi)]
        with closing(db._connect(timeout=60)) as conn, conn:
            conn.executemany("UPDATE reviews SET contribution_title=? WHERE id=?", updates)
        checked += len(updates)
        titled += sum(1 for t, _ in updates if t)
        time.sleep(0.2)
    return checked, titled


if __name__ == "__main__":
    from dotenv import load_dotenv
    load_dotenv(os.path.join(ROOT, ".env"))
    print("checked %d, titled %d" % fill())
