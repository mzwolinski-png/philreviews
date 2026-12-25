"""Materialise a `books` table: one row per distinct book, many reviews each.

The schema has no book entity — a book exists only as (title, author) repeated
across review rows. Grouping at request time over 227k rows is too slow for a
page, so the grouping is materialised here and rebuilt after each weekly run.

Identity is the normalised full title plus the author's surname. Subtitles are
deliberately NOT dropped: doing so merges "Collected Papers: Volume 1" with
"Volume 2". Under-merging costs a duplicate page; over-merging puts reviews of
one book on the page of another, which is a correctness bug. Title variants of
the same book are handled by reconcile_titles.py, which is human-reviewed.

Translations cannot be recognised by title, so they are listed by hand in
translations.json. Every edition listed there gets the key of the first one:
reviews.book_key is the work, reviews.edition_key the edition reviewed. Take a
work out of the file and the next rebuild gives each edition its page back.
"""
from contextlib import closing
import hashlib
import json
import os
import re
import sqlite3
import sys
import unicodedata

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
if __package__:
    from . import assign_languages, build_people
else:
    import assign_languages
    import build_people

_SCHEMA = """
CREATE TABLE IF NOT EXISTS books (
    book_key     TEXT PRIMARY KEY,
    slug         TEXT NOT NULL UNIQUE,
    title        TEXT NOT NULL,
    author_first TEXT,
    author_last  TEXT,
    review_count INTEGER NOT NULL DEFAULT 0,  -- every entry, contributions included
    contribution_count INTEGER NOT NULL DEFAULT 0,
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
-- The editions of works reviewed in more than one language. slug is the page an
-- edition had before it joined the others.
CREATE TABLE IF NOT EXISTS editions (
    edition_key  TEXT PRIMARY KEY,
    book_key     TEXT NOT NULL,
    language     TEXT NOT NULL,
    title        TEXT NOT NULL,
    review_count INTEGER NOT NULL,
    slug         TEXT
);
CREATE INDEX IF NOT EXISTS idx_editions_book ON editions(book_key);
"""

TRANSLATIONS = os.path.join(os.path.dirname(os.path.abspath(__file__)), "translations.json")

_STOP_SLUG = {"the", "a", "an", "of", "and", "or", "in", "on", "to", "for", "with"}


def _fold(s):
    s = unicodedata.normalize("NFKD", s or "")
    return "".join(ch for ch in s if not unicodedata.combining(ch))


# "Moore Jr", "Congar, O.P.", "Miller, Jr.", "Wills III": the surname is what
# comes before. Religious orders are recognised only after a comma.
_NAME_SUFFIX = re.compile(r"(?:,?\s+(?:[JS]r\.?|II|III|IV)|,\s*(?:(?:[A-Z][a-z]{0,2}\.\s?){2,5}|SJ|OP|OSB|OFM|CSC))\s*$")


def book_key(title, author_last):
    """Stable identity for a book. Empty title -> None (never grouped)."""
    # A précis or an author's reply belongs to the book it discusses.
    title, _ = db.split_symposium_label(title)
    # "&" is "and": "Violence, Domination, & the Ethics..." and "...and the
    # Ethics..." are one book (154 such pairs were split, 2026-10-25).
    t = db.book_words((title or "").replace("&", " and "))
    # Last word of the surname only: journals give the same author as "de Sousa"
    # and "Sousa", "Ansell Pearson" and "Pearson", or put the whole name in this
    # field. Comparing whole surnames split 453 books and separated no two that
    # really differ (checked 2026-12-22).
    a = db.book_words(_NAME_SUFFIX.sub("", author_last or "")).split() or \
        db.book_words(author_last).split()
    return f"{t}|{a[-1] if a else ''}" if t else None


def load_translations(path=None):
    """[{edition key: language}] per work, the edition that names the page first."""
    with open(path or TRANSLATIONS, encoding="utf-8") as f:
        listed = json.load(f)["works"]
    works, seen = [], set()
    for work in listed:
        keys = {book_key(e["title"], e["author"]): e["language"] for e in work["editions"]}
        clash = seen & set(keys)
        if None in keys or clash:
            raise ValueError(f"translations.json: {clash or work['editions']} is unusable or listed twice")
        seen |= set(keys)
        works.append(keys)
    return works


def joined_on():
    """The day each edition was joined to its translations: its page changed then without a new review."""
    with open(TRANSLATIONS, encoding="utf-8") as f:
        return {book_key(e["title"], e["author"]): w.get("decided", "") for w in json.load(f)["works"] for e in w["editions"]}


def work_keys(works, present):
    """Edition key -> work key, for works with at least two editions in the index."""
    out = {}
    for work in works:
        here = [k for k in work if k in present]
        if len(here) > 1:
            out.update(dict.fromkeys(here, here[0]))
    return out


# How those labels looked in the keys built before 2026-12-23.
_LABELLED = re.compile(r" (?:precis|author s reply(?: to .+)?|reviewer s rejoinder"
                       r"|(?:symposium )?introduction|symposium)$")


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
    if not base:
        key = book_key(title, author_last) or ""
        base = "work-" + hashlib.blake2s(key.encode(), digest_size=8).hexdigest()
    if surname:
        base = f"{base}-{surname}"[:96].strip("-")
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
        if "contribution_count" not in [r[1] for r in conn.execute("PRAGMA table_info(books)")]:
            conn.execute("ALTER TABLE books ADD COLUMN contribution_count INTEGER NOT NULL DEFAULT 0")
        if "changed" not in [r[1] for r in conn.execute("PRAGMA table_info(books)")]:
            conn.execute("ALTER TABLE books ADD COLUMN changed TEXT")   # the day, for the sitemap
        conn.execute("BEGIN IMMEDIATE")
        stats = _rebuild(conn, verbose)
        stats.update(build_people.rebuild(conn))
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


def _correct_rawls(conn):
    # Angner's CV lists "Revisiting Rawls" as part of the article title.
    # Keep the source reading and the decision about inclusion in the review queue.
    for row in conn.execute("""
            SELECT id FROM reviews WHERE doi = '10.1111/j.1755-2567.2004.tb00977.x'
            AND book_title = 'A Theory of Justice' AND book_author_first_name = 'Revisiting'
            AND book_author_last_name = 'Rawls'
            AND NOT EXISTS (SELECT 1 FROM review_holds WHERE review_id = reviews.id)"""):
        conn.execute("INSERT INTO review_holds(review_id, note, suggest, fix) VALUES (?,?,?,?)",
                     (row["id"], 'Original book author: Revisiting Rawls. Corrected to John Rawls. '
                      'Angner article title includes “Revisiting Rawls”. Is this a book review?',
                      '', ''))
        conn.execute("UPDATE reviews SET book_author_first_name = 'John' WHERE id=?", (row["id"],))


def _rebuild(conn, verbose):
    db.ensure_fts_update_trigger(conn)
    _correct_rawls(conn)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_added_id ON reviews(created_at DESC, id DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_books_author ON books("
                 "lower(author_last), lower(rtrim(trim(author_first),'.')), review_count DESC, title)")

    # Keep slugs stable across rebuilds — a changing URL loses its ranking.
    existing = {r["book_key"]: r["slug"] for r in conn.execute("SELECT book_key, slug FROM books")}
    aliases = dict(conn.execute("SELECT old_slug, new_slug FROM book_slug_redirects"))
    taken = set(existing.values()) | set(aliases)
    # For a split, prefer a surviving exact key, then the largest subgroup.
    owners = {}

    # "Author"/"Editor" in the author field are parse residue, not people; a
    # book page for them would be nonsense.
    role_words = ("author", "authors", "editor", "editors", "eds", "ed")

    cols = [c[1] for c in conn.execute("PRAGMA table_info(reviews)")]
    for name in ("book_key", "edition_key"):
        if name not in cols:
            conn.execute(f"ALTER TABLE reviews ADD COLUMN {name} TEXT")
    works, joins = load_translations(), joined_on()
    listed = {k: lang for work in works for k, lang in work.items()}
    # The page each edition had, or would get back.
    own_slug = dict(conn.execute("SELECT edition_key, slug FROM editions WHERE slug IS NOT NULL"))
    updates = []
    groups, editions = {}, {}
    entries = conn.execute("""SELECT id, book_key, edition_key, book_title t, book_author_first_name f,
                                    book_author_last_name l, publication_date d, substr(created_at, 1, 10) added,
                                    CASE WHEN entry_type='symposium' THEN symposium_group END s
                             FROM reviews""").fetchall()
    own_keys = [None if (r["l"] or "").strip().lower() in role_words else book_key(r["t"], r["l"])
                for r in entries]
    joined = work_keys(works, set(own_keys))
    for r, own in zip(entries, own_keys):
        key = joined.get(own, own)
        edition = own if own in joined else None
        if (key, edition) != (r["book_key"], r["edition_key"]):
            updates.append((key, edition, r["id"]))
        if not key:
            continue
        g = groups.get(key)
        title, _ = db.split_symposium_label(r["t"])
        year = (r["d"] or "")[:4]
        old_key = r["book_key"]
        added = max(r["added"] or "", joins.get(own, "") if edition else "")
        if edition:
            e = editions.setdefault(edition, {"title": title, "n": 0})
            e["n"] += 1
            if len(title) > len(e["title"]):
                e["title"] = title
        if g is None:
            g = groups[key] = {"title": title, "f": r["f"] or "", "l": r["l"] or "", "main": own == key,
                               "n": 1, "lo": year, "hi": year, "old": {}, "sym": {}, "changed": added}
            g["old"][old_key] = 1
        else:
            g["old"][old_key] = g["old"].get(old_key, 0) + 1
            g["n"] += 1
            g["changed"] = max(g["changed"], added)
            # keep the longest title seen — usually the one with its subtitle
            # -- of the edition that names the page, if there are several
            if (own == key, len(title)) > (g["main"], len(g["title"])):
                g["title"], g["f"], g["l"], g["main"] = title, r["f"] or "", r["l"] or "", own == key
            if year:
                g["lo"] = min(g["lo"] or year, year)
                g["hi"] = max(g["hi"] or year, year)
        if r["s"]:
            g["sym"][r["s"]] = g["sym"].get(r["s"], 0) + 1

    for key, group in groups.items():
        for old, count in group["old"].items():
            if old in existing:
                owners[old] = max(owners.get(old, (False, 0, "")), (old == key, count, key))

    rows, redirects = [], []
    for key, g in groups.items():
        # Slugs stored under this key or under keys that now merge into it;
        # the best-reviewed one survives, the rest redirect to it.
        prior = [existing[k] for k in sorted(g["old"], key=g["old"].get, reverse=True)
                 if k in owners and k not in groups and owners[k][2] == key]
        if key in existing:
            prior.insert(0, existing[key])
        if prior and key not in existing and all(
                _LABELLED.match(old.split("|")[0][len(key.split("|")[0]):]) for old in g["old"] if old):
            # Only labelled contributions so far: "...-precis-soames" is no
            # address for the book, so give it its own and redirect the others.
            prior.insert(0, make_slug(g["title"], g["l"], taken))
        if not prior and own_slug.get(key):
            prior = [own_slug[key]]   # an edition separated from its work again
        slug = prior[0] if prior else make_slug(g["title"], g["l"], taken)
        redirects += [(old, slug) for old in prior[1:]]
        rows.append((key, slug, g["title"], g["f"], g["l"], g["n"],
                     # One contribution alone is listed with the reviews, as on the book page.
                     sum(n for n in g["sym"].values() if n > 1), g["lo"], g["hi"], g["changed"]))

    # Stamp the key onto each review: the page must be one indexed lookup,
    # not a scan and re-normalise of 227k rows per request.
    conn.executemany("UPDATE reviews SET book_key = ?, edition_key = ? WHERE id = ?", updates)
    conn.execute("DELETE FROM editions")
    conn.executemany("INSERT INTO editions VALUES (?,?,?,?,?,?)", [
        (k, joined[k], listed[k], e["title"], e["n"], existing.get(k) or own_slug.get(k))
        for k, e in editions.items()])
    conn.execute("CREATE INDEX IF NOT EXISTS idx_reviews_book_key ON reviews(book_key)")

    # A merged page may itself already be the target of historical links.
    moved = dict(redirects)
    redirects.extend((old, moved[target]) for old, target in aliases.items() if target in moved)
    live = {r[1] for r in rows}
    conn.executemany("INSERT OR REPLACE INTO book_slug_redirects VALUES (?, ?)",
                     [(o, n) for o, n in redirects if o not in live])
    conn.execute("DELETE FROM books")
    conn.executemany("""INSERT INTO books
        (book_key, slug, title, author_first, author_last, review_count, contribution_count, first_year, last_year, changed)
        VALUES (?,?,?,?,?,?,?,?,?,?)""", rows)
    # A redirect never shadows a live page or points at one that's gone
    conn.execute("DELETE FROM book_slug_redirects WHERE old_slug IN (SELECT slug FROM books)"
                 " OR new_slug NOT IN (SELECT slug FROM books)")
    stats = {
        "redirects_added": len(redirects),
        "books": len(rows),
        "multi_review": sum(1 for r in rows if r[5] > 1),
        "works_joined": len(set(joined.values())),
        "slugs_reused": len(live.intersection(existing.values())),
        "reviews_keyed": sum(g["n"] for g in groups.values()),
    }
    if verbose:
        print(stats)
    return stats


if __name__ == "__main__":
    print(rebuild(verbose=True))
