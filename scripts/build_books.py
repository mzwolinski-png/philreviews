"""Materialise a `books` table: one row per distinct book, many reviews each.

The schema has no book entity — a book exists only as (title, author) repeated
across review rows. Grouping at request time over 227k rows is too slow for a
page, so the grouping is materialised here and rebuilt after each weekly run.

Identity is the normalised full title plus the author's surname. Subtitles are
deliberately NOT dropped: doing so merges "Collected Papers: Volume 1" with
"Volume 2". Under-merging costs a duplicate page; over-merging puts reviews of
one book on the page of another, which is a correctness bug. Title variants of
the same book are handled by reconcile_titles.py, which is human-reviewed.
"""
from contextlib import closing
import os
import re
import sqlite3
import sys
import unicodedata

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
if __package__:
    from . import assign_languages
else:
    import assign_languages

_SCHEMA = """
CREATE TABLE IF NOT EXISTS books (
    book_key     TEXT PRIMARY KEY,
    slug         TEXT NOT NULL UNIQUE,
    title        TEXT NOT NULL,
    author_first TEXT,
    author_last  TEXT,
    review_count INTEGER NOT NULL DEFAULT 0,
    first_year   TEXT,
    last_year    TEXT
);
CREATE INDEX IF NOT EXISTS idx_books_count ON books(review_count DESC);
-- A slug whose book merged into another (a key change). Served as a 301 so
-- links and Google's index follow the book instead of hitting a 404.
CREATE TABLE IF NOT EXISTS book_slug_redirects (
    old_slug TEXT PRIMARY KEY,
    new_slug TEXT NOT NULL
);
"""

_STOP_SLUG = {"the", "a", "an", "of", "and", "or", "in", "on", "to", "for", "with"}


def _fold(s):
    s = unicodedata.normalize("NFKD", s or "")
    return "".join(ch for ch in s if not unicodedata.combining(ch))


def book_key(title, author_last):
    """Stable identity for a book. Empty title -> None (never grouped)."""
    # "&" is "and": "Violence, Domination, & the Ethics..." and "...and the
    # Ethics..." are one book (154 such pairs were split, 2026-10-25).
    t = re.sub(r"[^a-z0-9]+", " ", _fold(title).lower().replace("&", " and ")).strip()
    a = re.sub(r"[^a-z0-9]+", " ", _fold(author_last or "").lower()).strip()
    if not t:
        return None
    a = a.split()[-1] if a else ""
    return f"{t[:120]}|{a}"


def _key_before_ampersand(title, author_last):
    """book_key as it was before 2026-10-25, to find the slugs stored under it."""
    t = re.sub(r"[^a-z0-9]+", " ", _fold(title).lower()).strip()
    a = re.sub(r"[^a-z0-9]+", " ", _fold(author_last or "").lower()).strip()
    if not t:
        return None
    a = a.split()[-1] if a else ""
    return f"{t[:120]}|{a}"


def make_slug(title, author_last, taken):
    """Readable, unique, URL-safe. Collisions get a numeric suffix."""
    words = [w for w in re.split(r"[^a-z0-9]+", _fold(title).lower()) if w]
    kept, out = 0, []
    for w in words:
        if kept >= 9:
            break
        if w in _STOP_SLUG and out:
            out.append(w)
            continue
        out.append(w)
        kept += 1
    base = "-".join(out).strip("-")[:80].strip("-")
    surname = re.sub(r"[^a-z0-9]+", "", _fold(author_last or "").lower())
    if surname:
        base = f"{base}-{surname}"[:96].strip("-")
    base = base or "untitled"
    slug, n = base, 2
    while slug in taken:
        slug = f"{base}-{n}"
        n += 1
    taken.add(slug)
    return slug


def rebuild(verbose=False, *, snapshot=None):
    assign_languages.assign()   # new rows get their language before the sync
    with closing(db._connect(timeout=60)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.executescript(_SCHEMA)
        conn.execute("BEGIN IMMEDIATE")
        stats = _rebuild(conn, verbose)
        # Other connections cannot write during BEGIN IMMEDIATE. The
        # connection's own commit does not increment its data_version.
        version = conn.execute("PRAGMA data_version").fetchone()[0]
        conn.commit()
        db.invalidate_caches()
        if snapshot:
            snapshot(conn)
            if conn.execute("PRAGMA data_version").fetchone()[0] != version:
                raise RuntimeError("Catalog changed during snapshot, retry publication")
    return stats


def _rebuild(conn, verbose):

    # Keep slugs stable across rebuilds — a changing URL loses its ranking.
    existing = {r["book_key"]: r["slug"] for r in conn.execute("SELECT book_key, slug FROM books")}
    taken = set(existing.values())

    # "Author"/"Editor" in the author field are parse residue, not people; a
    # book page for them would be nonsense.
    role_words = ("author", "authors", "editor", "editors", "eds", "ed")

    cols = [c[1] for c in conn.execute("PRAGMA table_info(reviews)")]
    if "book_key" not in cols:
        conn.execute("ALTER TABLE reviews ADD COLUMN book_key TEXT")
    updates = []
    groups = {}
    for r in conn.execute("""SELECT id, book_key, book_title t, book_author_first_name f,
                                    book_author_last_name l, publication_date d
                             FROM reviews"""):
        role = (r["l"] or "").strip().lower() in role_words
        key = None if role else book_key(r["t"], r["l"])
        if key != r["book_key"]:
            updates.append((key, r["id"]))
        if not key:
            continue
        g = groups.get(key)
        year = (r["d"] or "")[:4]
        old_key = _key_before_ampersand(r["t"], r["l"])
        if g is None:
            g = groups[key] = {"title": r["t"], "f": r["f"] or "", "l": r["l"] or "",
                               "n": 1, "lo": year, "hi": year, "old": {}}
            g["old"][old_key] = 1
        else:
            g["old"][old_key] = g["old"].get(old_key, 0) + 1
            g["n"] += 1
            # keep the longest title seen — usually the one with its subtitle
            if len(r["t"]) > len(g["title"]):
                g["title"], g["f"], g["l"] = r["t"], r["f"] or "", r["l"] or ""
            if year:
                g["lo"] = min(g["lo"] or year, year)
                g["hi"] = max(g["hi"] or year, year)

    rows, redirects = [], []
    for key, g in groups.items():
        # Slugs stored under this key or under keys that now merge into it;
        # the best-reviewed one survives, the rest redirect to it.
        prior = [existing[k] for k in sorted(g["old"], key=g["old"].get, reverse=True)
                 if k in existing and k != key]
        if key in existing:
            prior.insert(0, existing[key])
        slug = prior[0] if prior else make_slug(g["title"], g["l"], taken)
        redirects += [(old, slug) for old in prior[1:]]
        rows.append((key, slug, g["title"], g["f"], g["l"], g["n"], g["lo"], g["hi"]))

    # Stamp the key onto each review: the page must be one indexed lookup,
    # not a scan and re-normalise of 227k rows per request.
    conn.executemany("UPDATE reviews SET book_key = ? WHERE id = ?", updates)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_reviews_book_key ON reviews(book_key)")

    live = {r[1] for r in rows}
    conn.executemany("INSERT OR REPLACE INTO book_slug_redirects VALUES (?, ?)",
                     [(o, n) for o, n in redirects if o not in live])
    conn.execute("DELETE FROM books")
    conn.executemany("""INSERT INTO books
        (book_key, slug, title, author_first, author_last, review_count, first_year, last_year)
        VALUES (?,?,?,?,?,?,?,?)""", rows)
    # A redirect never shadows a live page or points at one that's gone
    conn.execute("DELETE FROM book_slug_redirects WHERE old_slug IN (SELECT slug FROM books)"
                 " OR new_slug NOT IN (SELECT slug FROM books)")
    stats = {
        "redirects_added": len(redirects),
        "books": len(rows),
        "multi_review": sum(1 for r in rows if r[5] > 1),
        "slugs_reused": sum(1 for k in groups if k in existing),
        "reviews_keyed": sum(g["n"] for g in groups.values()),
    }
    if verbose:
        print(stats)
    return stats


if __name__ == "__main__":
    print(rebuild(verbose=True))
