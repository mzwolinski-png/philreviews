"""
PhilReviews SQLite database interface.
Single module for all database operations — replaces Airtable.
"""

from contextlib import closing
from pathlib import Path
import hashlib
import json
import re
import sqlite3
import threading
import unicodedata
import os
import time

DB_PATH = os.environ.get(
    "DB_PATH",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "reviews.db"),
)

# Subscribers live in a separate DB so they survive reviews.db syncs
SUBSCRIBERS_DB_PATH = os.environ.get(
    "SUBSCRIBERS_DB_PATH",
    os.path.join(os.path.dirname(DB_PATH), "subscribers.db"),
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS reviews (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    book_title TEXT,
    book_author_first_name TEXT,
    book_author_last_name TEXT,
    reviewer_first_name TEXT,
    reviewer_last_name TEXT,
    publication_source TEXT,
    publication_date TEXT,
    review_link TEXT,
    review_summary TEXT,
    access_type TEXT,
    doi TEXT,
    entry_type TEXT DEFAULT 'review',
    symposium_group TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_doi
    ON reviews(doi) WHERE doi IS NOT NULL AND doi != '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_review_link
    ON reviews(review_link) WHERE review_link IS NOT NULL AND review_link != '';
-- Links rejected in the weekly review. excluded_dois only covers items that have
-- a DOI; journals scraped from their own sites (Cosmos + Taxis, the magazines)
-- have none, so without this a rejection came straight back the next Sunday.
CREATE TABLE IF NOT EXISTS excluded_links (
    review_link TEXT PRIMARY KEY,
    reason TEXT,
    excluded_at TEXT DEFAULT CURRENT_TIMESTAMP
);
-- Reviews added by hand from a filtered journal (New Blackfriars, Utopian
-- Studies...). The weekly tier-1 sweep leaves these alone; without this it
-- deleted them again the following Sunday.
CREATE TABLE IF NOT EXISTS filter_exempt_links (
    review_link TEXT PRIMARY KEY,
    reason TEXT,
    added_at TEXT DEFAULT CURRENT_TIMESTAMP
);
"""


def open_catalog(*, writable=False, timeout=5):
    """Never create a replacement if a mount or a database goes missing."""
    # A fresh WAL copy on macOS may need SQLite to create its shared-memory
    # files on first read. Neither mode creates the catalog itself.
    mode = "rw" if writable or os.access(DB_PATH, os.W_OK) else "ro"
    uri = Path(DB_PATH).absolute().as_uri() + "?mode=" + mode
    # SQLite's busy timeout bounds retries for lock contention. Propagate
    # errors (including I/O failures) without moving files or removing WALs.
    conn = sqlite3.connect(uri, uri=True, timeout=timeout)
    if not writable:
        conn.execute("PRAGMA query_only=ON")
    return conn


def _connect(*, create=False, timeout=5):
    conn = sqlite3.connect(DB_PATH, timeout=timeout) if create else open_catalog(
        writable=True, timeout=timeout)
    try:
        if not create:
            conn.execute("SELECT 1 FROM reviews LIMIT 1")
        conn.execute("PRAGMA journal_mode=WAL")
        return conn
    except Exception:
        conn.close()
        raise


def catalog_status():
    """Read count and generation from the same file, even across a swap."""
    with closing(open_catalog(timeout=2)) as conn:
        conn.execute("BEGIN")
        count = conn.execute("SELECT count(*) FROM reviews").fetchone()[0]
        if not count or not conn.execute("SELECT 1 FROM books LIMIT 1").fetchone():
            raise ValueError("catalog is empty")
        conn.execute("SELECT rowid FROM reviews_fts WHERE reviews_fts MATCH 'ethics' LIMIT 1")
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                            "AND name='catalog_release'").fetchone():
            return count, None  # existing catalog during the first web rollout
        row = conn.execute("SELECT release_id, review_count FROM catalog_release").fetchone()
        if not row or not row[0] or row[1] != count:
            raise ValueError("catalog release mismatch")
        return count, row[0]


# One read-only connection per thread. A single shared connection used to
# serve gunicorn's two threads at once, and concurrent use of one sqlite3
# connection fails ("bad parameter or other API misuse", or a fetchone() that
# comes back None) -- the 5xx errors Search Console reported 2026-10-15.
_read_local = threading.local()
_read_generation = 0   # bumped by invalidate_caches(); stale connections reopen


_db_file_id = None     # (inode, device) of the file the caches were built from


def _check_db_replaced():
    """A sync renames a new reviews.db into place without restarting the app
    (restarts refused connections; Search Console counted those as 5xx,
    2026-10-22). Open connections still read the old file, so when the name
    points at a different file, drop the caches and reopen everywhere."""
    global _db_file_id
    try:
        st = os.stat(DB_PATH)
    except OSError:
        return
    file_id = (st.st_ino, st.st_dev)
    if _db_file_id is None:
        _db_file_id = file_id
    elif file_id != _db_file_id:
        _db_file_id = file_id
        invalidate_caches()


def _get_read_conn():
    """Return this thread's read connection, creating it if needed."""
    _check_db_replaced()
    conn = getattr(_read_local, "conn", None)
    if conn is not None and _read_local.generation != _read_generation:
        try:
            conn.close()
        except Exception:
            pass
        conn = None
    if conn is None:
        # No journal_mode pragma: a reader follows the file's own mode. Setting
        # WAL here wrote to the freshly synced file and left -wal/-shm beside
        # it, which a later swap would pair with the next file.
        conn = open_catalog()
        # Set once here: journal and subfield pages call dict(row) and used to
        # rely on some earlier query having set it, so a fresh connection's
        # first request 500'd if it was one of those pages.
        conn.row_factory = sqlite3.Row
        _read_local.conn = conn
        _read_local.generation = _read_generation
    return conn


def close_read_conn():
    """Close this thread's read connection, if it has one."""
    conn = getattr(_read_local, "conn", None)
    if conn is not None:
        _read_local.conn = None
        try:
            conn.close()
        except Exception:
            pass


_REVIEW_FLAGS_SCHEMA = """
CREATE TABLE IF NOT EXISTS review_flags (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    review_id INTEGER,
    note TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    resolved INTEGER DEFAULT 0
);
"""


# Rows Claude could not settle, queued for the review app with a note and,
# where there is one, a proposed correction (JSON {column: value}).
_REVIEW_HOLDS_SCHEMA = """
CREATE TABLE IF NOT EXISTS review_holds (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    review_id INTEGER,
    note TEXT,
    suggest TEXT,
    fix TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    resolved INTEGER DEFAULT 0
);
"""


_QUESTIONS_SCHEMA = """
CREATE TABLE IF NOT EXISTS weekly_questions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    question TEXT NOT NULL,
    choices TEXT NOT NULL,
    answer INTEGER NOT NULL,
    explanation TEXT,
    status TEXT DEFAULT 'pending',
    week_of TEXT,
    note TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""


_REJECTION_LOG_SCHEMA = """
CREATE TABLE IF NOT EXISTS rejection_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    review_id INTEGER,
    book_title TEXT,
    book_author TEXT,
    publication_source TEXT,
    doi TEXT,
    note TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""


_SUBSCRIBERS_SCHEMA = """
CREATE TABLE IF NOT EXISTS subscribers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    email TEXT UNIQUE NOT NULL,
    token TEXT UNIQUE NOT NULL,
    verified INTEGER DEFAULT 0,
    subfields TEXT DEFAULT 'all',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_sent_date TEXT
);
CREATE TABLE IF NOT EXISTS follows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    email TEXT NOT NULL,
    follow_type TEXT NOT NULL,
    follow_value TEXT NOT NULL,
    norm_value TEXT NOT NULL,
    token TEXT UNIQUE NOT NULL,
    verified INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(email, follow_type, norm_value)
);
-- Existing subscriptions and their unsubscribe links stay live until confirmation.
CREATE TABLE IF NOT EXISTS confirmations (
    kind TEXT NOT NULL, target INTEGER NOT NULL,
    token TEXT UNIQUE NOT NULL, issued_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    preferences TEXT, description TEXT, attempts INTEGER NOT NULL DEFAULT 0,
    retry_at TEXT DEFAULT CURRENT_TIMESTAMP, status TEXT NOT NULL DEFAULT 'pending',
    PRIMARY KEY(kind, target)
);
CREATE INDEX IF NOT EXISTS confirmation_retry ON confirmations(retry_at);
CREATE TABLE IF NOT EXISTS confirmation_attempts (
    attempted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
-- Corrections and missing reviews sent in by readers. The laptop collects them
-- (scripts/submissions.py); nothing here is ever shown on the site.
CREATE TABLE IF NOT EXISTS submissions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL, review_id INTEGER, book_slug TEXT,
    content TEXT NOT NULL, email TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, collected_at TEXT
);
CREATE TRIGGER IF NOT EXISTS cancel_subscription_change AFTER DELETE ON subscribers
BEGIN DELETE FROM confirmations WHERE kind='subscriber' AND target=old.id; END;
CREATE TRIGGER IF NOT EXISTS cancel_pending_follow AFTER DELETE ON follows
BEGIN DELETE FROM confirmations WHERE kind='follow' AND target=old.id; END;
"""


def _migrate(conn):
    """Add new columns if they don't exist (for existing databases)."""
    cursor = conn.execute("PRAGMA table_info(reviews)")
    existing_cols = {row[1] for row in cursor.fetchall()}
    if 'entry_type' not in existing_cols:
        conn.execute("ALTER TABLE reviews ADD COLUMN entry_type TEXT DEFAULT 'review'")
    if 'symposium_group' not in existing_cols:
        conn.execute("ALTER TABLE reviews ADD COLUMN symposium_group TEXT")
    if 'contribution_title' not in existing_cols:
        # Filled by scripts/contribution_titles.py
        conn.execute("ALTER TABLE reviews ADD COLUMN contribution_title TEXT")
    if 'edition_key' not in existing_cols:
        # Filled by scripts/build_books.py for books reviewed in translation
        conn.execute("ALTER TABLE reviews ADD COLUMN edition_key TEXT")
    if 'subfield_primary' not in existing_cols:
        conn.execute("ALTER TABLE reviews ADD COLUMN subfield_primary TEXT")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_subfield ON reviews(subfield_primary)")
    if 'subfield_secondary' not in existing_cols:
        conn.execute("ALTER TABLE reviews ADD COLUMN subfield_secondary TEXT")
    if 'language' not in existing_cols:
        # Filled by scripts/assign_languages.py
        conn.execute("ALTER TABLE reviews ADD COLUMN language TEXT")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_language ON reviews(language)")
    if 'reviewed' not in existing_cols:
        conn.execute("ALTER TABLE reviews ADD COLUMN reviewed INTEGER DEFAULT 0")
        # Grandfather all pre-existing entries as already reviewed; only entries
        # inserted after this migration enter the review queue (default 0).
        conn.execute("UPDATE reviews SET reviewed = 1")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_reviewed ON reviews(reviewed)")
    # Subscribers + review-flag + rejection-log tables
    conn.executescript(_SUBSCRIBERS_SCHEMA)
    conn.executescript(_REVIEW_FLAGS_SCHEMA)
    conn.executescript(_REJECTION_LOG_SCHEMA)
    conn.executescript(_QUESTIONS_SCHEMA)
    conn.executescript(_REVIEW_HOLDS_SCHEMA)


def _create_indexes(conn):
    """Create indexes for common query patterns."""
    conn.execute("CREATE INDEX IF NOT EXISTS idx_pub_source ON reviews(publication_source)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_pub_date ON reviews(publication_date)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_entry_type ON reviews(entry_type)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_access_type ON reviews(access_type)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_symposium_group ON reviews(symposium_group)")
    # Covering index for default sort (date desc, id desc) — avoids full table scan
    conn.execute("CREATE INDEX IF NOT EXISTS idx_date_id ON reviews(publication_date DESC, id DESC)")
    # Composite index for type-filtered queries sorted by date
    conn.execute("CREATE INDEX IF NOT EXISTS idx_type_date ON reviews(entry_type, publication_date DESC, id DESC)")
    # Journal and subfield listing pages filter on one column and sort by date.
    # With only the single-column index SQLite sorted every matching row in a
    # temp B-tree before it could page: measured 10.2 ms on journal page 40 and
    # 31.1 ms on subfield page 50, against 0.2 ms with these (audit 2026-09-21).
    conn.execute("CREATE INDEX IF NOT EXISTS idx_source_date "
                 "ON reviews(publication_source, publication_date DESC, id DESC)")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_subfield_date "
                 "ON reviews(subfield_primary, publication_date DESC, id DESC)")


def init_fts(conn):
    """Create FTS5 virtual table and sync triggers."""
    conn.execute("""
        CREATE VIRTUAL TABLE IF NOT EXISTS reviews_fts USING fts5(
            book_title,
            book_author_first_name,
            book_author_last_name,
            reviewer_first_name,
            reviewer_last_name,
            publication_source,
            content='reviews',
            content_rowid='id'
        )
    """)
    # Triggers to keep FTS in sync
    conn.executescript("""
        CREATE TRIGGER IF NOT EXISTS reviews_ai AFTER INSERT ON reviews BEGIN
            INSERT INTO reviews_fts(rowid, book_title, book_author_first_name,
                book_author_last_name, reviewer_first_name, reviewer_last_name,
                publication_source)
            VALUES (new.id, new.book_title, new.book_author_first_name,
                new.book_author_last_name, new.reviewer_first_name,
                new.reviewer_last_name, new.publication_source);
        END;

        CREATE TRIGGER IF NOT EXISTS reviews_ad AFTER DELETE ON reviews BEGIN
            INSERT INTO reviews_fts(reviews_fts, rowid, book_title,
                book_author_first_name, book_author_last_name,
                reviewer_first_name, reviewer_last_name, publication_source)
            VALUES ('delete', old.id, old.book_title, old.book_author_first_name,
                old.book_author_last_name, old.reviewer_first_name,
                old.reviewer_last_name, old.publication_source);
        END;

    """)
    ensure_fts_update_trigger(conn)


def ensure_fts_update_trigger(conn):
    """Upgrade the original all-column trigger atomically, including on existing catalogs."""
    sql = """
        CREATE TRIGGER reviews_au AFTER UPDATE OF
            id, book_title, book_author_first_name, book_author_last_name,
            reviewer_first_name, reviewer_last_name, publication_source ON reviews
        WHEN old.id IS NOT new.id
          OR old.book_title IS NOT new.book_title
          OR old.book_author_first_name IS NOT new.book_author_first_name
          OR old.book_author_last_name IS NOT new.book_author_last_name
          OR old.reviewer_first_name IS NOT new.reviewer_first_name
          OR old.reviewer_last_name IS NOT new.reviewer_last_name
          OR old.publication_source IS NOT new.publication_source
        BEGIN
            INSERT INTO reviews_fts(reviews_fts, rowid, book_title,
                book_author_first_name, book_author_last_name,
                reviewer_first_name, reviewer_last_name, publication_source)
            VALUES ('delete', old.id, old.book_title, old.book_author_first_name,
                old.book_author_last_name, old.reviewer_first_name,
                old.reviewer_last_name, old.publication_source);
            INSERT INTO reviews_fts(rowid, book_title, book_author_first_name,
                book_author_last_name, reviewer_first_name, reviewer_last_name,
                publication_source)
            VALUES (new.id, new.book_title, new.book_author_first_name,
                new.book_author_last_name, new.reviewer_first_name,
                new.reviewer_last_name, new.publication_source);
        END;
    """.strip().rstrip(";")
    current = conn.execute("SELECT sql FROM sqlite_master WHERE type='trigger' "
                           "AND name='reviews_au'").fetchone()
    if current and current[0] == sql:
        return
    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='reviews_fts'").fetchone():
        raise RuntimeError("Missing full-text index. Run the catalog migration first.")
    conn.execute("SAVEPOINT upgrade_fts")
    try:
        conn.execute("DROP TRIGGER IF EXISTS reviews_au")
        conn.execute(sql)
    except Exception:
        conn.execute("ROLLBACK TO upgrade_fts")
        raise
    finally:
        conn.execute("RELEASE upgrade_fts")


def rebuild_fts():
    """Rebuild the FTS index from scratch (use after bulk imports)."""
    with closing(_connect()) as conn, conn:
        init_fts(conn)
        conn.execute("INSERT INTO reviews_fts(reviews_fts) VALUES('rebuild')")


def init_db():
    """Explicit setup/migration only. Never run this when importing the web app."""
    with closing(_connect(create=True)) as conn, conn:
        conn.executescript(_SCHEMA)
        _migrate(conn)
        _create_indexes(conn)
        existing = conn.execute("SELECT 1 FROM sqlite_master WHERE name='reviews_fts'").fetchone()
        init_fts(conn)
        if not existing:
            conn.execute("INSERT INTO reviews_fts(reviews_fts) VALUES('rebuild')")


def _title_key(title: str) -> str:
    """Normalise a title for identity matching.

    Case, punctuation, curly quotes, accents and HTML debris all vary between
    two deposits of the same review: "défi" / "defi", "&amp;amp;" / "&", and
    mojibake such as "MÃ©taphysique" for "Métaphysique".
    """
    import html
    import unicodedata
    t = title or ""
    for _ in range(3):                      # "&amp;amp;" needs unescaping twice
        t = html.unescape(t)
    try:                                    # undo UTF-8 read as Latin-1
        if "Ã" in t:
            t = t.encode("latin-1").decode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError):
        pass
    t = re.sub(r"<[^>]+>", "", t).lower().replace("&", " and ")
    t = unicodedata.normalize("NFKD", t)
    return "".join(ch for ch in t if ch.isalnum() and not unicodedata.combining(ch))


# Links that stand in for a review we could not yet point at directly. A real
# DOI link is always better, so an arriving DOI may replace these.
_PLACEHOLDER_LINK_HOSTS = ("google.com/search", "ebsco.com")


def _held_under_another_doi(conn, rec: dict, key: str, reviewer: str) -> bool:
    """True if this review is already held under a different DOI.

    Publishers re-register back catalogues: HOPOS reviews held with JSTOR DOIs
    (10.2307/...) reappeared as 10.1086/..., and the Peirce Society's 10.2979/...
    as 10.1353/.... Crossref then reports the whole run as newly indexed, and
    since the DOIs really are different, 64 reviews went in twice on 2026-10-11.
    Same journal, same full title, same reviewer and the same year is the same
    review; the copy we already have, which has its book author, is kept.
    """
    year = (rec.get("publication_date") or "")[:4]
    rows = conn.execute(
        """SELECT book_title, substr(publication_date, 1, 4) FROM reviews
           WHERE publication_source = ? AND doi IS NOT NULL AND doi <> '' AND doi <> ?
             AND lower(reviewer_last_name) = ?
             AND COALESCE(NULLIF(entry_type, ''), 'review') = 'review'""",
        (rec.get("publication_source", ""), rec.get("doi"), reviewer),
    ).fetchall()
    for title, held_year in rows:
        if _title_key(title) != key:
            continue
        if year.isdigit() and (held_year or "").isdigit() and abs(int(year) - int(held_year)) > 1:
            continue  # the same reviewer returning to the book years later
        return True
    return False


def _attach_doi_to_placeholder(conn, rec: dict) -> bool:
    """If this record's DOI belongs to a review we already hold without one,
    attach the DOI to that row and report True so the caller skips the insert.

    Hand-added rows from TOC alerts arrive before the publisher deposits with
    Crossref, and the Philosopher's Index carries no DOIs at all. Insert-time
    dedupe was by DOI and link only, so the later Crossref record for the same
    review went in as a second row. Matching is deliberately strict: same
    journal, same *full* title, same reviewer surname. Matching on the part
    before a colon is not enough; one reviewer can review several volumes of
    "Rudolf Carnap: ..." for the same journal.
    """
    doi = (rec.get("doi") or "").strip()
    reviewer = (rec.get("reviewer_last_name") or "").strip().lower()
    key = _title_key(rec.get("book_title"))
    if not doi or len(key) < 8:
        return False
    if (rec.get("entry_type") or "review") != "review":
        return False  # symposium pieces share a title and often a contributor
    if not reviewer:
        # A deposit with no author metadata (Project MUSE's Hume Studies back
        # catalogue). The reviewer cannot confirm the match, so the year has to.
        year = (rec.get("publication_date") or "")[:4]
        if not year.isdigit():
            return False
        rows = conn.execute(
            """SELECT id, book_title, review_link FROM reviews
               WHERE publication_source = ? AND (doi IS NULL OR doi = '')
                 AND COALESCE(NULLIF(entry_type, ''), 'review') = 'review'
                 AND abs(CAST(substr(publication_date, 1, 4) AS INTEGER) - ?) <= 1""",
            (rec.get("publication_source", ""), int(year)),
        ).fetchall()
    else:
        rows = conn.execute(
            """SELECT id, book_title, review_link FROM reviews
               WHERE publication_source = ? AND (doi IS NULL OR doi = '')
                 AND lower(reviewer_last_name) = ?""",
            (rec.get("publication_source", ""), reviewer),
        ).fetchall()
    matches = [r for r in rows if _title_key(r[1]) == key]
    if not matches:
        return bool(reviewer) and _held_under_another_doi(conn, rec, key, reviewer)
    if len(matches) != 1:
        return False  # ambiguous: leave both alone rather than guess
    rid, _, link = matches[0]
    new_link = rec.get("review_link") or f"https://doi.org/{doi}"
    if link and not any(h in link for h in _PLACEHOLDER_LINK_HOSTS):
        new_link = link  # a real link already; keep it, just add the DOI
    conn.execute("UPDATE reviews SET doi = ?, review_link = ? WHERE id = ?",
                 (doi, new_link, rid))
    return True


def _normalise_doi(rec: dict) -> dict:
    """DOIs are case-insensitive but the unique index is not. Crossref's API
    returns them in lower case and publishers' TOC pages often in upper, so the
    same review could be stored twice (7 pairs found 2026-09-25). Store lower."""
    doi = (rec.get("doi") or "").strip()
    if not doi:
        return rec
    rec = dict(rec, doi=doi.lower())
    link = rec.get("review_link") or ""
    if link.lower().startswith("https://doi.org/"):
        rec["review_link"] = link.lower()
    return rec


def insert_review(fields: dict):
    """INSERT OR IGNORE a single review."""
    fields = _normalise_doi(fields)
    cols = [
        "book_title", "book_author_first_name", "book_author_last_name",
        "reviewer_first_name", "reviewer_last_name", "publication_source",
        "publication_date", "review_link", "review_summary", "access_type", "doi",
        "entry_type", "symposium_group", "subfield_primary", "subfield_secondary",
    ]
    values = [fields.get(c, "") for c in cols]
    placeholders = ", ".join("?" for _ in cols)
    col_names = ", ".join(cols)
    with closing(_connect()) as conn, conn:
        if _attach_doi_to_placeholder(conn, fields):
            return
        conn.execute(
            f"INSERT OR IGNORE INTO reviews ({col_names}) VALUES ({placeholders})",
            values,
        )


def insert_reviews(records: list[dict]):
    """Batch insert reviews (INSERT OR IGNORE)."""
    cols = [
        "book_title", "book_author_first_name", "book_author_last_name",
        "reviewer_first_name", "reviewer_last_name", "publication_source",
        "publication_date", "review_link", "review_summary", "access_type", "doi",
        "entry_type", "symposium_group", "subfield_primary", "subfield_secondary",
    ]
    placeholders = ", ".join("?" for _ in cols)
    col_names = ", ".join(cols)
    records = [_normalise_doi(r) for r in records]
    with closing(_connect()) as conn, conn:
        records = [r for r in records if not _attach_doi_to_placeholder(conn, r)]
        rows = [[r.get(c, "") for c in cols] for r in records]
        conn.executemany(
            f"INSERT OR IGNORE INTO reviews ({col_names}) VALUES ({placeholders})",
            rows,
        )


def doi_exists(doi: str) -> bool:
    """Check whether a DOI already exists in the database, or has been excluded
    as a known false positive."""
    if not doi:
        return False
    with closing(_connect()) as conn, conn:
        row = conn.execute(
            "SELECT 1 FROM reviews WHERE doi = ? LIMIT 1", (doi.lower(),)
        ).fetchone()
        if row is not None:
            return True
        # Check the excluded_dois table — DOIs of items previously identified
        # as false positives that we don't want to re-scrape.
        row = conn.execute(
            "SELECT 1 FROM excluded_dois WHERE doi IN (?, ?) LIMIT 1", (doi, doi.lower())
        ).fetchone()
        return row is not None


def exclude_link(url: str, reason: str = "") -> None:
    """Mark a link as rejected, so scrapers skip it from now on."""
    if not url:
        return
    with closing(_connect()) as conn, conn:
        conn.execute("INSERT OR IGNORE INTO excluded_links (review_link, reason) VALUES (?, ?)",
                     (url, reason))


def review_link_exists(url: str) -> bool:
    """Check whether a review link already exists in the database."""
    if not url:
        return False
    with closing(_connect()) as conn, conn:
        row = conn.execute(
            "SELECT 1 FROM reviews WHERE review_link = ? LIMIT 1", (url,)
        ).fetchone()
        if row is not None:
            return True
        # a rejected item counts as already seen, so scrapers skip it
        try:
            row = conn.execute(
                "SELECT 1 FROM excluded_links WHERE review_link = ? LIMIT 1", (url,)
            ).fetchone()
        except sqlite3.OperationalError:
            return False  # table not created yet on an old database
        return row is not None


def get_all_reviews() -> list[dict]:
    """Return every review as a list of dicts."""
    with closing(_connect()) as conn, conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT * FROM reviews ORDER BY id DESC").fetchall()
        return [dict(r) for r in rows]


def get_reviews_missing_authors() -> list[dict]:
    """Return reviews where both author first and last names are empty."""
    with closing(_connect()) as conn, conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT * FROM reviews "
            "WHERE (book_author_first_name IS NULL OR book_author_first_name = '') "
            "  AND (book_author_last_name IS NULL OR book_author_last_name = '')"
        ).fetchall()
        return [dict(r) for r in rows]


def update_author(review_link: str, first: str, last: str):
    """Update the book author on a review identified by its link."""
    with closing(_connect()) as conn, conn:
        conn.execute(
            "UPDATE reviews SET book_author_first_name = ?, book_author_last_name = ? "
            "WHERE review_link = ?",
            (first, last, review_link),
        )


# ---------------------------------------------------------------------------
# Server-side search & metadata
# ---------------------------------------------------------------------------

def journal_id(name):
    """Stable, URL-safe identifier independent of cache order or review counts."""
    return hashlib.blake2s(name.encode("utf-8"), digest_size=10).hexdigest()


def legacy_journals(value, names):
    """Parse older links only when the whole value consists of known names."""
    if value in names:
        return [value]
    # Match longer names first, including any internal commas. Do not turn
    # an unrecognised name into a partial filter for Ethics or Philosophy.
    parts = value.split(",")
    width = 1 + max((name.count(",") for name in names), default=0)
    next_part = {len(parts): None}
    for i in reversed(range(len(parts))):
        for j in range(min(i + width, len(parts)), i, -1):
            if j in next_part and ",".join(parts[i:j]) in names:
                next_part[i] = j
                break
    result, i = [], 0
    while i in next_part and i < len(parts):
        j = next_part[i]
        result.append(",".join(parts[i:j]))
        i = j
    return result


_REVIEW_TYPES = ("review", "review_essay", "")
_RESTRICTED = ("restricted", "subscription", "paywalled")


def display_type(value):
    return "review" if (value or "") in _REVIEW_TYPES else value


def display_access(value):
    label = (value or "").strip()
    if label.lower() in _RESTRICTED:
        return "Restricted"
    return "Open" if label.lower() == "open" else label


_SORT_COLUMNS = {
    "added": "created_at",
    "title": "book_title",
    "author": "book_author_last_name",
    "reviewer": "reviewer_last_name",
    "journal": "publication_source",
    "date": "publication_date",
}

# Cache for default query (no filters, page 1, date desc) and total count
_default_cache = {"data": None, "expires": 0}
_count_cache = {"total": None, "expires": 0}
# General query result cache keyed by (where_clause, params, sort, page)
_query_cache = {}
_QUERY_CACHE_TTL = 600  # 10 minutes
_QUERY_CACHE_MAX = 50   # max cached queries


def _get_total_count():
    """Return cached total review count (refreshes every 10 minutes)."""
    now = time.time()
    if _count_cache["total"] is not None and now < _count_cache["expires"]:
        return _count_cache["total"]
    conn = _get_read_conn()
    total = conn.execute("SELECT COUNT(*) FROM reviews").fetchone()[0]
    _count_cache["total"] = total
    _count_cache["expires"] = now + 600
    return total


def _is_default_query(q, title, author, reviewer, journals, subfields,
                      year_from, year_to, access, entry_type,
                      sort, sort_dir, page, per_page, languages=None):
    """Check if this is the default landing page query."""
    return (not q and not title and not author and not reviewer
            and not journals and not subfields
            and not year_from and not year_to
            and not access and not entry_type and not languages
            and sort == "date" and sort_dir == "desc"
            and page == 1 and per_page == 25)


def invalidate_caches():
    """Clear query caches (call after inserts/updates)."""
    global _read_generation
    _default_cache["data"] = None
    _default_cache["expires"] = 0
    _count_cache["total"] = None
    _count_cache["expires"] = 0
    _metadata_cache["data"] = None
    _metadata_cache["expires"] = 0
    _query_cache.clear()
    # Every thread reopens its read connection on next use, to see new data
    _read_generation += 1


# The part a contribution plays in a book symposium, kept at the end of its title.
# Only these exact labels: other bracketed text belongs to the book's own title
# ("Bioethics [with Commentaries]", a translated title).
_SYMPOSIUM_LABEL = re.compile(
    r"\s*\[(Pr[ée]cis|Author['’]s Reply(?: to [^\[\]]+)?|Reviewer['’]s Rejoinder"
    r"|(?:Symposium )?Introduction|Symposium)\]\s*$")


def split_symposium_label(title):
    """("Good as Usual [Précis]") -> ("Good as Usual", "Précis")."""
    title = title or ""
    m = _SYMPOSIUM_LABEL.search(title)
    return (title[:m.start()], m.group(1)) if m and m.start() else (title, "")


def symposium_anchor(group):
    """Fixed address of one symposium on its book's page."""
    folded = unicodedata.normalize("NFKD", group or "").encode("ascii", "ignore").decode().lower()
    return "symposium-" + re.sub(r"[^a-z0-9]+", "-", folded).strip("-")


def book_words(text):
    """Fold Latin accents but keep other scripts and their vowel marks."""
    words = []
    latin = False
    for ch in unicodedata.normalize("NFD", (text or "").lower()):
        if unicodedata.category(ch).startswith("M"):
            if not latin and words and words[-1] != " ":
                words.append(ch)
        elif ch.isalnum():
            latin = unicodedata.name(ch, "").startswith("LATIN ")
            words.append(ch)
        elif words and words[-1] != " ":
            words.append(" ")
    return unicodedata.normalize("NFC", "".join(words).strip())


def _relevance_order(q):
    """ORDER BY for "best match", with its parameters.

    Best first: the book called exactly that, or books by the author of that
    name; titles that start with the words; titles that contain them as a
    phrase; all the words somewhere in title and author ("rawls theory of
    justice"); reviews by that reviewer; the same two again for a word cut short
    ("rawl"); anything else (a journal's name).
    Within a step the most-reviewed book comes first, its reviews together,
    newest first.

    book_key is "normalised title|author surname", accents folded, so a search
    for "etre et neant" finds the book. A translation keeps the key of its own
    title as edition_key, so either title finds the work.
    """
    book = "{book_title book_author_first_name book_author_last_name} : (%s)"
    reviewer = "{reviewer_first_name reviewer_last_name} : (%s)"
    whole, partial = _fts_escape(q, partial=False), _fts_escape(q)
    matches = [book % whole, reviewer % whole]
    if partial != whole:
        matches += [book % partial, reviewer % partial]
    key = book_words(q.replace("&", " and "))
    steps, params = [], []
    if key:
        steps = [
            "WHEN book_key LIKE ? OR book_key LIKE ? OR book_title LIKE ? "
            "OR (book_author_first_name || ' ' || book_author_last_name) LIKE ? THEN 0",
            "WHEN book_key LIKE ? OR book_key LIKE ? THEN 1",
            "WHEN book_key LIKE ? OR book_key LIKE ? THEN 2",
        ]
        literal = q.strip().replace("%", "").replace("_", "")
        params = [f"{key}|%", f"%|{key}", f"{literal}:%", literal,
                  f"{key} %", f"the {key}%",
                  f"% {key} %", f"% {key}|%"]
    for n, match in enumerate(matches, 3):
        steps.append("WHEN id IN (SELECT rowid FROM reviews_fts "
                     f"WHERE reviews_fts MATCH ?) THEN {n}")
        params.append(match)
    steps = [s.replace("book_key LIKE", "coalesce(edition_key, book_key) LIKE") for s in steps]
    order = ("ORDER BY CASE " + " ".join(steps) + " ELSE 9 END, "
             "(SELECT review_count FROM books WHERE books.book_key = reviews.book_key) DESC, "
             "book_key, publication_date DESC, id DESC")
    return order, params


def _book_page(conn, where, params, order, order_params, per_page, offset):
    """Page by the first matching review of each work in the requested order.

    Stop the ordered scan as soon as we have this page's keys, then retrieve
    only matching members. Keep entries with no book key as individual rows.
    """
    seen, keys, singles = set(), [], []
    for row in conn.execute(f"SELECT id, book_key FROM reviews{where} {order}",
                            params + order_params):
        key = row["book_key"]
        identity = key or row["id"]
        if identity in seen:
            continue
        seen.add(identity)
        if len(seen) <= offset:
            continue
        if key:
            keys.append(key)
        else:
            singles.append(row["id"])
        if len(keys) + len(singles) == per_page:
            break
    parts = []
    for column, values in (("book_key", keys), ("id", singles)):
        if values:
            parts.append(f"{column} IN ({','.join('?' for _ in values)})")
    if not parts:
        return []
    restriction = " OR ".join(parts)
    clause = where + (" AND " if where else " WHERE ") + f"({restriction})"
    return conn.execute(f"SELECT * FROM reviews{clause} {order}",
                        params + keys + singles + order_params).fetchall()


def search_reviews(q=None, title=None, author=None, reviewer=None,
                   journals=None, subfields=None, year_from=None, year_to=None,
                   access=None, entry_type=None, languages=None,
                   sort="date", sort_dir="desc", page=1, per_page=25,
                   exclude_journals=False, group_by_book=False):
    """Server-side search with FTS5, filters, sorting, and pagination.

    Returns dict: {reviews, total, page, per_page, total_pages}
    """
    # Fast path: return cached result for default landing page query
    now = time.time()
    if not group_by_book and _is_default_query(q, title, author, reviewer, journals, subfields,
                         year_from, year_to, access, entry_type,
                         sort, sort_dir, page, per_page, languages):
        if _default_cache["data"] and now < _default_cache["expires"]:
            return _default_cache["data"]

    conditions = []
    params = []

    # FTS5 full-text search
    if q:
        conditions.append("id IN (SELECT rowid FROM reviews_fts WHERE reviews_fts MATCH ?)")
        params.append(_fts_escape(q))

    # Field-specific filters
    if title:
        conditions.append("book_title LIKE ?")
        params.append(f"%{title}%")
    if author:
        conditions.append(
            "(book_author_first_name LIKE ? OR book_author_last_name LIKE ? "
            "OR (book_author_first_name || ' ' || book_author_last_name) LIKE ?)"
        )
        params.extend([f"%{author}%", f"%{author}%", f"%{author}%"])
    if reviewer:
        conditions.append(
            "(reviewer_first_name LIKE ? OR reviewer_last_name LIKE ? "
            "OR (reviewer_first_name || ' ' || reviewer_last_name) LIKE ?)"
        )
        params.extend([f"%{reviewer}%", f"%{reviewer}%", f"%{reviewer}%"])
    if journals:
        placeholders = ", ".join("?" for _ in journals)
        if exclude_journals:
            conditions.append(f"COALESCE(publication_source,'') NOT IN ({placeholders})")
        else:
            conditions.append(f"publication_source IN ({placeholders})")
        params.extend(journals)
    if subfields:
        placeholders = ", ".join("?" for _ in subfields)
        conditions.append(
            f"(subfield_primary IN ({placeholders}) OR subfield_secondary IN ({placeholders}))"
        )
        params.extend(subfields)
        params.extend(subfields)
    if year_from:
        conditions.append("CAST(SUBSTR(publication_date, 1, 4) AS INTEGER) >= ?")
        params.append(year_from)
    if year_to:
        conditions.append("CAST(SUBSTR(publication_date, 1, 4) AS INTEGER) <= ?")
        params.append(year_to)
    if access:
        if display_access(access) == "Restricted":
            conditions.append("lower(trim(access_type)) IN (?,?,?)")
            params.extend(_RESTRICTED)
        else:
            conditions.append("lower(trim(access_type)) = lower(?)")
            params.append(access)
    if entry_type == "review":
        conditions.append("coalesce(entry_type,'') IN (?,?,?)")
        params.extend(_REVIEW_TYPES)
    elif entry_type:
        conditions.append("entry_type = ?")
        params.append(entry_type)
    if languages:
        placeholders = ", ".join("?" for _ in languages)
        conditions.append(f"language IN ({placeholders})")
        params.extend(languages)

    # Build WHERE clause

    where = (" WHERE " + " AND ".join(conditions)) if conditions else ""

    # Sort
    sort_col = _SORT_COLUMNS.get(sort, "publication_date")
    direction = "ASC" if sort_dir == "asc" else "DESC"
    order = f"ORDER BY {sort_col} {direction}, id DESC"
    order_params = []
    if sort == "relevance" and q:
        order, order_params = _relevance_order(q)

    # Check general query cache
    cache_key = (where, tuple(params), order, tuple(order_params), page, per_page, group_by_book)
    now = time.time()
    cached = _query_cache.get(cache_key)
    if cached and now < cached["expires"]:
        return cached["data"]

    # Count — use cached total for unfiltered queries
    conn = _get_read_conn()
    conn.row_factory = sqlite3.Row
    if not conditions:
        total = _get_total_count()
    else:
        total = conn.execute(f"SELECT COUNT(*) FROM reviews{where}", params).fetchone()[0]

    review_total = total
    if group_by_book:
        if not conditions:
            total = conn.execute("""
                SELECT (SELECT COUNT(*) FROM books) +
                       (SELECT COUNT(*) FROM reviews WHERE book_key IS NULL OR book_key='')
            """).fetchone()[0]
        else:
            total = conn.execute(
                f"SELECT COUNT(DISTINCT coalesce(nullif(book_key,''),id)) FROM reviews{where}",
                params).fetchone()[0]
    total_pages = max(1, (total + per_page - 1) // per_page)
    if page > total_pages:
        page = total_pages
    offset = (page - 1) * per_page

    if group_by_book:
        rows = _book_page(conn, where, params, order, order_params, per_page, offset)
    else:
        rows = conn.execute(
            f"SELECT * FROM reviews{where} {order} LIMIT ? OFFSET ?",
            params + order_params + [per_page, offset],
        ).fetchall()

    reviews = [dict(r) for r in rows]

    result = {
        "reviews": reviews,
        "total": total,
        "page": page,
        "per_page": per_page,
        "total_pages": total_pages,
    }

    if group_by_book:
        result["review_total"] = review_total

    # Cache the result (evict oldest if too many)
    if len(_query_cache) >= _QUERY_CACHE_MAX:
        oldest_key = min(_query_cache, key=lambda k: _query_cache[k]["expires"])
        del _query_cache[oldest_key]
    _query_cache[cache_key] = {"data": result, "expires": now + _QUERY_CACHE_TTL}

    # Also cache in default cache if applicable
    if not group_by_book and _is_default_query(q, title, author, reviewer, journals, subfields,
                         year_from, year_to, access, entry_type,
                         sort, sort_dir, page, per_page, languages):
        _default_cache["data"] = result
        _default_cache["expires"] = now + 600

    return result


def get_symposium_peers(symposium_group: str, exclude_id: int) -> list[dict]:
    """Get other entries in the same symposium group."""
    if not symposium_group:
        return []
    conn = _get_read_conn()
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT * FROM reviews WHERE symposium_group = ? AND id != ?",
        (symposium_group, exclude_id),
    ).fetchall()
    return [dict(r) for r in rows]


def get_symposium_peers_batch(groups):
    """All contributions per group. Each rendered row excludes its own ID."""
    if not groups:
        return {}
    conn = _get_read_conn()
    conn.row_factory = sqlite3.Row
    placeholders = ", ".join("?" for _ in groups)
    rows = conn.execute(
        f"SELECT * FROM reviews WHERE symposium_group IN ({placeholders})",
        list(groups),
    ).fetchall()
    result = {g: [] for g in groups}
    for r in rows:
        row = dict(r)
        grp = row["symposium_group"]
        result[grp].append(row)
    return result


# Metadata cache
_metadata_cache = {"data": None, "expires": 0}


def get_metadata():
    """Return aggregate metadata (journals, subfields, year range, total).
    Cached in memory for 10 minutes.
    """
    now = time.time()
    if _metadata_cache["data"] and now < _metadata_cache["expires"]:
        return _metadata_cache["data"]

    conn = _get_read_conn()
    total = conn.execute("SELECT COUNT(*) FROM reviews").fetchone()[0]

    journals_rows = conn.execute(
        "SELECT publication_source, COUNT(*) as cnt FROM reviews "
        "WHERE publication_source IS NOT NULL AND publication_source != '' "
        "GROUP BY publication_source ORDER BY cnt DESC"
    ).fetchall()
    journals = [{"name": r[0], "id": journal_id(r[0]), "count": r[1]} for r in journals_rows]

    year_row = conn.execute(
        "SELECT MIN(CAST(SUBSTR(publication_date, 1, 4) AS INTEGER)), "
        "MAX(CAST(SUBSTR(publication_date, 1, 4) AS INTEGER)) "
        "FROM reviews WHERE LENGTH(publication_date) >= 4 "
        "AND SUBSTR(publication_date, 1, 4) GLOB '[0-9][0-9][0-9][0-9]'"
    ).fetchone()
    min_year = year_row[0] or 2000
    max_year = year_row[1] or 2026

    # Count both tags, once per review even if the two tags coincide.
    subfield_rows = conn.execute("""
        SELECT code, COUNT(*) AS cnt FROM (
            SELECT subfield_primary AS code FROM reviews
            UNION ALL
            SELECT subfield_secondary FROM reviews
            WHERE subfield_secondary IS NOT subfield_primary
        ) WHERE code IS NOT NULL AND code != ''
        GROUP BY code ORDER BY cnt DESC, code
    """).fetchall()
    subfields = [{"code": r[0], "count": r[1]} for r in subfield_rows]

    language_rows = conn.execute(
        "SELECT language, COUNT(*) as cnt FROM reviews "
        "WHERE COALESCE(language, '') != '' GROUP BY language ORDER BY cnt DESC"
    ).fetchall()
    languages = [{"code": r[0], "count": r[1]} for r in language_rows]

    data = {
        "total": total,
        "min_year": min_year,
        "max_year": max_year,
        "journals": journals,
        "subfields": subfields,
        "languages": languages,
    }
    _metadata_cache["data"] = data
    _metadata_cache["expires"] = now + 600
    return data


def _fts_escape(q: str, partial: bool = True) -> str:
    """Turn what someone typed into a safe FTS5 query.

    Each word goes in double quotes, so nothing in it is read as FTS syntax.
    The last word also matches longer words that start with it ("rawl" finds
    Rawls), unless `partial` is False or it ends in fewer than three letters
    ("kant's" should not match "Kant sagt").
    """
    escaped = []
    for t in q.split():
        # Apostrophes stay, so possessive searches like "Kant's" work
        clean = t.replace('"', '').replace('*', '')
        if clean:
            escaped.append(f'"{clean}"')
    if not escaped:
        return '""'
    # The * must follow the closing quote: inside the quotes FTS5 ignores it
    if partial and re.search(r"[^\W_]{3,}\W*$", escaped[-1]):
        escaped[-1] += "*"
    return " ".join(escaped)


def get_journal_reviews(journal_name, page=1, per_page=50, first=None, last=None):
    """A journal's entries, newest first, optionally only those of some years."""
    conn = _get_read_conn()
    where, params = "publication_source = ?", [journal_name]
    if first is not None or last is not None:
        where += " AND publication_date >= ? AND publication_date < ?"
        params += [f"{first or 1:04d}", f"{(last or 9998) + 1:04d}"]
    total = conn.execute(f"SELECT COUNT(*) FROM reviews WHERE {where}", params).fetchone()[0]
    total_pages = max(1, (total + per_page - 1) // per_page)
    page = max(1, min(page, total_pages))
    conn.row_factory = sqlite3.Row
    rows = conn.execute(f"SELECT * FROM reviews WHERE {where} ORDER BY publication_date DESC, id DESC LIMIT ? OFFSET ?",
                        (*params, per_page, (page - 1) * per_page)).fetchall()
    return {"reviews": [dict(r) for r in rows], "total": total, "page": page, "total_pages": total_pages}


def journal_years(journal_name):
    """What we hold from a journal by year, or None for a journal we do not have.

    {"reviews", "contributions", "undated", "years": {1974: (reviews, contributions)}}
    """
    def run():
        out = {"reviews": 0, "contributions": 0, "undated": 0, "years": {}}
        for year, n, c in _get_read_conn().execute("""
                SELECT substr(publication_date, 1, 4), count(*),
                       sum(entry_type = 'symposium' AND coalesce(symposium_group, '') != '')
                FROM reviews WHERE publication_source = ? GROUP BY 1""", (journal_name,)):
            c = c or 0
            out["reviews"] += n - c
            out["contributions"] += c
            if year and re.fullmatch(r"(?:1[6-9]|20)\d\d", year):
                out["years"][int(year)] = (n - c, c)
            else:
                out["undated"] += n
        return out if out["reviews"] + out["contributions"] else None
    return _hourly(("journal years", journal_name), run)


def get_subfield_reviews(subfield_code, page=1, per_page=50):
    """Return reviews for a specific subfield with pagination."""
    conn = _get_read_conn()
    total = conn.execute(
        "SELECT COUNT(*) FROM reviews "
        "WHERE subfield_primary = ? OR subfield_secondary = ?",
        (subfield_code, subfield_code)
    ).fetchone()[0]
    if total == 0:
        return None
    total_pages = max(1, (total + per_page - 1) // per_page)
    page = max(1, min(page, total_pages))
    offset = (page - 1) * per_page
    rows = conn.execute(
        "SELECT * FROM reviews "
        "WHERE subfield_primary = ? OR subfield_secondary = ? "
        "ORDER BY publication_date DESC, id DESC LIMIT ? OFFSET ?",
        (subfield_code, subfield_code, per_page, offset)
    ).fetchall()
    return {
        "reviews": [dict(r) for r in rows],
        "total": total, "page": page, "per_page": per_page,
        "total_pages": total_pages,
    }


# --- Subscriber functions (separate DB) ---

def _sub_connect():
    """Open a connection to the subscribers database."""
    conn = sqlite3.connect(SUBSCRIBERS_DB_PATH)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(_SUBSCRIBERS_SCHEMA)
    return conn


def get_verified_subscriber_count() -> int:
    """Return the number of verified subscribers."""
    with closing(_sub_connect()) as conn, conn:
        return conn.execute(
            "SELECT COUNT(*) FROM subscribers WHERE verified = 1"
        ).fetchone()[0]


def add_subscriber(email: str, subfields: str, token: str) -> bool:
    """Stage a new signup or preference change. Never revoke a confirmed signup."""
    email = email.lower().strip()
    with closing(_sub_connect()) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("""
            INSERT INTO subscribers(email, subfields, token) VALUES(?,?,?)
            ON CONFLICT(email) DO UPDATE SET subfields=excluded.subfields,token=excluded.token
            WHERE subscribers.verified=0""", (email, subfields, token))
        conn.execute("""
            INSERT OR REPLACE INTO confirmations(kind,target,token,preferences)
            SELECT 'subscriber',id,?,? FROM subscribers WHERE email=?""", (token, subfields, email))
    return True


def verify_subscriber(token: str) -> bool:
    return _confirm(token, "subscriber")


def unsubscribe(token: str) -> bool:
    """Remove a subscriber by token. Returns True if found."""
    with closing(_sub_connect()) as conn, conn:
        cur = conn.execute("DELETE FROM subscribers WHERE token = ?", (token,))
        return cur.rowcount > 0


def get_verified_subscribers() -> list[dict]:
    """Return all verified subscribers."""
    conn = sqlite3.connect(SUBSCRIBERS_DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT * FROM subscribers WHERE verified = 1"
    ).fetchall()
    result = [dict(r) for r in rows]
    conn.close()
    return result


def norm_follow_value(s: str) -> str:
    """Normalize a book title or author name for follow matching:
    diacritics stripped, lowercase, alphanumerics + single spaces only.
    'Susana Monsó' -> 'susana monso'."""
    import unicodedata
    s = unicodedata.normalize('NFD', s or '')
    s = ''.join(c for c in s if not unicodedata.combining(c))
    s = re.sub(r'[^a-z0-9 ]', ' ', s.lower())
    return re.sub(r'\s+', ' ', s).strip()


def add_follow(email: str, follow_type: str, value: str, token: str, *,
               book_slug=None, description=None) -> str:
    """Only confirm the requested alert. Reissuing replaces its pending token."""
    email = email.lower().strip()
    norm = "slug:" + book_slug if follow_type == "book" and book_slug else norm_follow_value(value)
    with closing(_sub_connect()) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        key = (email, follow_type, norm)
        row = conn.execute(
            "SELECT id, verified FROM follows WHERE email=? AND follow_type=? AND norm_value=?",
            key).fetchone()
        if row:
            target, verified = row
            if verified:
                return 'exists'
            conn.execute("UPDATE follows SET token=?,follow_value=? WHERE id=?",
                         (token, value.strip(), target))
        else:
            target = conn.execute(
                "INSERT INTO follows (email,follow_type,norm_value,follow_value,token) "
                "VALUES (?,?,?,?,?)", (*key, value.strip(), token)).lastrowid
        conn.execute("INSERT OR REPLACE INTO confirmations(kind,target,token,description) "
                     "VALUES('follow',?,?,?)", (target, token, description or value.strip()))
        return 'pending'


def _pending(conn, token, kind):
    table = {"subscriber": "subscribers", "follow": "follows"}[kind]
    # A pre-upgrade, unverified signup has no queue row. Preserve only its
    # remaining original lifetime. A verified unsubscribe token is never proof.
    return conn.execute(f"""
        SELECT s.id, c.preferences FROM confirmations c JOIN {table} s ON s.id=c.target
        WHERE c.kind=? AND c.token=? AND c.issued_at >= datetime('now','-14 days')
        AND c.status!='confirmed'
        UNION ALL
        SELECT s.id,NULL FROM {table} s WHERE s.token=? AND s.verified=0
        AND s.created_at >= datetime('now','-14 days')
        AND NOT EXISTS(SELECT 1 FROM confirmations WHERE target=s.id AND kind=?)""",
        (kind, token, token, kind)).fetchone()


def pending_token_exists(token: str, kind: str) -> bool:
    with closing(_sub_connect()) as conn:
        return _pending(conn, token, kind) is not None


def _confirm(token, kind):
    with closing(_sub_connect()) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        row = _pending(conn, token, kind)
        if not row:
            return False
        target, preferences = row
        if kind == "subscriber":
            conn.execute("UPDATE subscribers SET verified=1,subfields=coalesce(?,subfields) "
                         "WHERE id=?", (preferences, target))
        else:
            conn.execute("UPDATE follows SET verified=1 WHERE id=?", (target,))
        # Kept, not deleted, so a second click on the link can say it worked.
        conn.execute("UPDATE confirmations SET status='confirmed',retry_at=NULL "
                     "WHERE kind=? AND target=?", (kind, target))
        return True


def already_confirmed(token, kind):
    """A reader reopening or double-clicking a used link. Changes nothing."""
    table = {"subscriber": "subscribers", "follow": "follows"}[kind]
    with closing(_sub_connect()) as conn:
        return conn.execute(f"""
            SELECT 1 FROM confirmations WHERE kind=? AND token=? AND status='confirmed'
            UNION ALL SELECT 1 FROM {table} WHERE token=? AND verified=1""",
            (kind, token, token)).fetchone() is not None


def verify_follow(token: str) -> bool:
    return _confirm(token, "follow")


def claim_confirmation(cap, token=None):
    """Lease one due request. A crash leaves it eligible after ten minutes."""
    with closing(_sub_connect()) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM confirmation_attempts WHERE attempted_at < datetime('now','-1 day')")
        row = conn.execute("""
            SELECT c.kind, c.token, coalesce(s.email,f.email), c.description
            FROM confirmations c
            LEFT JOIN subscribers s ON c.kind='subscriber' AND s.id=c.target
            LEFT JOIN follows f ON c.kind='follow' AND f.id=c.target
            WHERE c.retry_at <= CURRENT_TIMESTAMP AND c.attempts < 3
              AND c.issued_at >= datetime('now','-14 days')
              AND ((? IS NULL AND c.retry_at <= datetime('now','-1 minute')) OR c.token=?)
            ORDER BY c.retry_at LIMIT 1""", (token, token)).fetchone()
        if not row or not row[2]:
            return None
        if conn.execute("SELECT count(*) FROM confirmation_attempts").fetchone()[0] >= cap:
            conn.execute("UPDATE confirmations SET status='deferred', retry_at=datetime('now','+1 hour') "
                         "WHERE token=?", (row[1],))
            return None
        conn.execute("INSERT INTO confirmation_attempts DEFAULT VALUES")
        conn.execute("UPDATE confirmations SET attempts=attempts+1,status='sending',"
                     "retry_at=datetime('now','+10 minutes') WHERE token=?", (row[1],))
        return row


def finish_confirmation(token, sent):
    with closing(_sub_connect()) as conn, conn:
        conn.execute("""
            UPDATE confirmations SET status=CASE WHEN status='confirmed' THEN status ELSE ? END,
              retry_at=CASE WHEN status='confirmed' OR ? OR attempts>=3 THEN NULL
                            WHEN attempts=1 THEN datetime('now','+10 minutes')
                            ELSE datetime('now','+1 hour') END
            WHERE token=?""", ("sent" if sent else "failed", sent, token))


def unfollow(token: str) -> bool:
    """Remove a single follow by its token."""
    with closing(_sub_connect()) as conn, conn:
        cur = conn.execute("DELETE FROM follows WHERE token=?", (token,))
        return cur.rowcount > 0


def get_verified_follows() -> list[dict]:
    """All verified follows (for the weekly alert matcher)."""
    conn = sqlite3.connect(SUBSCRIBERS_DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute("SELECT * FROM follows WHERE verified=1").fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def add_submission(kind, content, review_id=None, book_slug="", email="", cap=200):
    """Keep a reader's correction or missing review for the laptop. False once
    ``cap`` have arrived in a day: a flood must not fill the volume."""
    with closing(_sub_connect()) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM submissions WHERE collected_at < datetime('now', '-30 days')")
        if conn.execute("SELECT count(*) FROM submissions WHERE created_at > datetime('now', '-1 day')").fetchone()[0] >= cap:
            return False
        conn.execute("INSERT INTO submissions (kind, review_id, book_slug, content, email) VALUES (?, ?, ?, ?, ?)",
                     (kind, review_id, book_slug, json.dumps(content, ensure_ascii=False), email))
    return True


def find_listed(doi, link):
    """The entry we already hold for a DOI or link, or None."""
    # One question at a time: joined with OR, SQLite reads the whole table.
    for column, value in (("doi", doi), ("review_link", link)):
        row = value and _get_read_conn().execute(
            f"SELECT id, book_title, book_key FROM reviews WHERE {column} = ? AND {column} <> '' LIMIT 1", (value,)).fetchone()
        if row:
            return row
    return None


def book_slug_of(key):
    row = _get_read_conn().execute("SELECT slug FROM books WHERE book_key = ?", (key,)).fetchone()
    return row[0] if row else ""


def get_book_redirect(slug: str):
    """The slug a merged-away book now lives at, or None."""
    try:
        row = _get_read_conn().execute(
            "SELECT new_slug FROM book_slug_redirects WHERE old_slug = ?", (slug,)).fetchone()
    except sqlite3.OperationalError:
        return None   # table not built yet
    return row[0] if row else None


def edition_language(slug: str):
    """The language of the translation this address used to be the page of, or None."""
    row = _get_read_conn().execute(
        """SELECT e.language FROM editions e JOIN editions main ON main.edition_key = e.book_key
           WHERE e.slug = ? AND e.language <> main.language""", (slug,)).fetchone()
    return row[0] if row else None


def editions_of(book_keys):
    """Map work key -> its editions, the one that names the page first."""
    keys = [k for k in dict.fromkeys(book_keys) if k]
    out = {}
    for i in range(0, len(keys), 400):
        chunk = keys[i:i + 400]
        for k, edition, language, title, n in _get_read_conn().execute(
                f"""SELECT book_key, edition_key, language, title, review_count FROM editions
                    WHERE book_key IN ({','.join('?' * len(chunk))})
                    ORDER BY edition_key <> book_key, review_count DESC, title""", chunk):
            out.setdefault(k, []).append({"key": edition, "language": language, "title": title, "n": n})
    return out


def get_book(slug: str):
    """One book and every review of it, for /book/<slug>.

    Reviews carry the same normalised key the books table was built from, so a
    book page can never show another book's reviews. Single indexed lookup.
    """
    conn = _get_read_conn()
    conn.row_factory = sqlite3.Row
    book = conn.execute("SELECT * FROM books WHERE slug = ?", (slug,)).fetchone()
    if not book:
        return None
    reviews = conn.execute(
        """SELECT * FROM reviews WHERE book_key = ?
           ORDER BY publication_date DESC, id DESC""",
        (book["book_key"],)).fetchall()
    return {"book": dict(book), "reviews": [dict(r) for r in reviews]}


def get_books_by_author(author_first, author_last, exclude_slug="", limit=8):
    """Only recommend matching full names. Never infer identity from surname alone."""
    first = (author_first or "").strip().rstrip(".")
    last = (author_last or "").strip()
    if not last or not any(len(word) > 1 for word in re.findall(r"[^\W\d_]+", first)):
        return []
    return [dict(r) for r in _get_read_conn().execute(
        """SELECT slug,title,author_first,author_last,review_count,contribution_count FROM books
           WHERE lower(author_last)=lower(?) AND lower(rtrim(trim(author_first),'.'))=lower(?)
           AND slug<>? ORDER BY review_count DESC,title LIMIT ?""",
        (last, first, exclude_slug, limit))]


def other_authors(first, last, limit=5):
    """Offer separate searches for other given names under this surname."""
    own = book_words(first).split()
    names = []
    for name, in _get_read_conn().execute("""
            SELECT rtrim(trim(author_first), '.') AS given FROM books
            WHERE lower(author_last)=lower(?) AND author_first != ''
            GROUP BY lower(given) ORDER BY sum(review_count) DESC, given""", (last,)):
        given = book_words(name).split()
        if given and len(given[0]) > 1 and given[:1] != own[:1]:
            names.append(f"{name} {last}")
            if len(names) >= limit:
                break
    return names


def get_books_for_sitemap(min_reviews: int = 1, limit: int = 0, offset: int = 0):
    """Slugs for the sitemap, most-reviewed first so crawl budget lands well."""
    conn = _get_read_conn()
    conn.row_factory = sqlite3.Row
    dated = "changed" in [c[1] for c in conn.execute("PRAGMA table_info(books)")]
    sql = (f"SELECT slug, review_count, last_year, {'changed' if dated else 'NULL AS changed'} FROM books WHERE review_count >= ? "
           "ORDER BY review_count DESC, slug")
    params = [min_reviews]
    if limit:
        sql += " LIMIT ? OFFSET ?"
        params += [limit, offset]
    return [dict(r) for r in conn.execute(sql, params)]


def slugs_for_reviews(book_keys):
    """Map book_key -> slug for a page of results, in one query.

    Search results link to book pages, and looking each up individually would
    be 50 round trips per page.
    """
    keys = [k for k in dict.fromkeys(book_keys) if k]
    if not keys:
        return {}
    conn = _get_read_conn()
    out = {}
    for i in range(0, len(keys), 400):
        chunk = keys[i:i + 400]
        ph = ",".join("?" * len(chunk))
        for k, slug in conn.execute(
                f"SELECT book_key, slug FROM books WHERE book_key IN ({ph})", chunk):
            out[k] = slug
    return out


def _hourly(key, compute):
    """Remember a page's worth of results until the next hour or the next catalog."""
    now = time.time()
    hit = _query_cache.get(key)
    if hit and now < hit["expires"]:
        return hit["data"]
    data = compute()
    if len(_query_cache) >= _QUERY_CACHE_MAX:
        del _query_cache[min(_query_cache, key=lambda k: _query_cache[k]["expires"])]
    _query_cache[key] = {"data": data, "expires": now + 3600}
    return data


def _only(subfield=None, language=None):
    clause, params = "", []
    if language:
        clause += " AND r.language = ?"
        params.append(language)
    if subfield:
        clause += " AND ? IN (r.subfield_primary, r.subfield_secondary)"
        params.append(subfield)
    return clause, params


def most_reviewed(since, until, subfield=None, language=None, limit=20):
    """Books by how many different journals reviewed them between two dates.

    Outlets, not entries: ten symposium pieces in one issue are one journal's
    attention, and so is a paper that reviews a book twice. A book belongs to a
    subfield when at least half its reviews do; then all of them count.
    """
    clause, params = _only(language=language)
    having = ""
    if subfield:
        having = " AND 2 * sum(coalesce(? IN (r.subfield_primary, r.subfield_secondary), 0)) >= count(*)"
        params.append(subfield)

    def run():
        conn = _get_read_conn()
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(f"""
            SELECT b.slug, b.title, b.author_first, b.author_last,
                   count(DISTINCT r.publication_source) AS outlets, max(r.publication_date) AS latest
            FROM reviews r JOIN books b USING(book_key)
            WHERE r.publication_date >= ? AND r.publication_date <= ?{clause}
            GROUP BY r.book_key HAVING outlets > 1{having}
            ORDER BY outlets DESC, count(*) DESC, latest DESC, b.title LIMIT ?""",
            [since, until, *params, limit])]
    return _hourly(("most", since, until, subfield, language, limit), run)


def new_symposia(until, subfield=None, language=None, limit=12, since=""):
    """Symposia by when their first piece appeared, newest first.

    The filters choose symposia, never pieces of one: size and date are always
    those of the whole, as on its book's page.
    """
    return [s for s in all_symposia()
            if (since or "1") <= s["first_date"] <= until
            and (not subfield or subfield in s["subfields"])
            and (not language or language in s["languages"])][:limit]


def all_symposia():
    """Every symposium, newest first, undated ones last. About a thousand: small
    enough to keep in memory and filter there."""
    def run():
        conn = _get_read_conn()
        conn.row_factory = sqlite3.Row
        groups = {}
        for r in conn.execute("""
                SELECT r.symposium_group, r.book_key, b.slug, b.title, b.author_first, b.author_last,
                       r.book_title, r.publication_source, r.publication_date, r.reviewer_first_name,
                       r.reviewer_last_name, r.contribution_title, r.access_type,
                       r.subfield_primary, r.subfield_secondary, r.language, r.created_at
                FROM reviews r JOIN books b USING(book_key)
                WHERE r.entry_type = 'symposium' AND r.symposium_group != '' ORDER BY r.id"""):
            groups.setdefault((r["symposium_group"], r["book_key"]), []).append(r)
        out = []
        for rows in groups.values():
            if len(rows) < 2:   # listed as an ordinary review on its book's page
                continue
            first, people, roles = rows[0], {}, set()
            for r in rows:
                role = split_symposium_label(r["book_title"])[1]
                roles.add(role.split(" to ")[0])
                name = " ".join(x for x in ((r["reviewer_first_name"] or "").strip(),
                                            (r["reviewer_last_name"] or "").strip()) if x)
                if name and not role:
                    people[name] = None
            item = {k: first[k] for k in ("symposium_group", "slug", "title", "author_first", "author_last",
                                          "publication_source")}
            item.update(
                pieces=len(rows), contributors=list(people),
                first_date=min((r["publication_date"] or "" for r in rows if (r["publication_date"] or "") > "1"), default=""),
                reply="Author's Reply" in roles or "Author’s Reply" in roles,
                open_pieces=sum((r["access_type"] or "").lower() == "open" for r in rows),
                languages={r["language"] for r in rows}, added=max(r["created_at"] or "" for r in rows),
                subfields={c for r in rows for c in (r["subfield_primary"], r["subfield_secondary"]) if c})
            item["words"] = book_words(" ".join(
                [first["title"], first["author_first"] or "", first["author_last"] or "", first["publication_source"] or ""]
                + [" ".join((r["reviewer_first_name"] or "", r["reviewer_last_name"] or "", r["contribution_title"] or ""))
                   for r in rows]))
            out.append(item)
        out.sort(key=lambda s: s["title"].lower())
        out.sort(key=lambda s: s["first_date"], reverse=True)
        return out
    return _hourly(("all symposia",), run)


def recent_open(until, subfield=None, language=None, limit=12):
    clause, params = _only(subfield, language)

    def run():
        conn = _get_read_conn()
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(f"""
            SELECT r.* FROM reviews r WHERE lower(r.access_type) = 'open' AND r.publication_date <= ?
              AND coalesce(r.entry_type, '') != 'symposium'{clause}
            ORDER BY r.publication_date DESC, r.id DESC LIMIT ?""", [until, *params, limit])]
    return _hourly(("open", until, subfield, language, limit), run)


def feed_reviews(since, subfield=None, journal=None, limit=500):
    """Latest additions for a feed. Only issues since a date: a bulk import of
    old reviews would otherwise fill every reader's inbox."""
    clause, params = _only(subfield)
    if journal:
        clause += " AND r.publication_source = ?"
        params.append(journal)

    def run():
        conn = _get_read_conn()
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(f"""
            SELECT r.* FROM reviews r WHERE r.publication_date >= ?{clause}
            ORDER BY r.id DESC LIMIT ?""", [since, *params, limit])]
    return _hourly(("feed", since, subfield, journal, limit), run)


def get_total_reviews() -> int:
    return _get_total_count()


def count_sources() -> int:
    conn = _get_read_conn()
    return conn.execute("SELECT COUNT(DISTINCT publication_source) FROM reviews").fetchone()[0]


def book_links_for_reviews(book_keys, min_reviews: int = 2):
    """Map book_key -> (slug, review_count, contribution_count) for books worth linking to.

    A listing row links to its book page only when the book has other reviews:
    for a book reviewed once, the book page repeats the row the reader is
    already looking at. One query per page of results.
    """
    keys = [k for k in dict.fromkeys(book_keys) if k]
    if not keys:
        return {}
    conn = _get_read_conn()
    out = {}
    for i in range(0, len(keys), 400):
        chunk = keys[i:i + 400]
        ph = ",".join("?" * len(chunk))
        for k, slug, n, contributions in conn.execute(
                f"SELECT book_key, slug, review_count, contribution_count FROM books "
                f"WHERE review_count >= ? AND book_key IN ({ph})", [min_reviews, *chunk]):
            out[k] = (slug, n, contributions)
    return out


def citations_for_links(links):
    """Map review_link -> volume, issue and pages, for database-linked reviews.

    The import's staging table is the only place these are kept, and it holds
    them for the reviews that arrived with a link into a subscription database.
    Returns {} when that table is absent. One query per page of results.
    """
    links = [l for l in dict.fromkeys(links) if l]
    if not links:
        return {}
    conn = _get_read_conn()
    out = {}
    try:
        for i in range(0, len(links), 400):
            chunk = links[i:i + 400]
            ph = ",".join("?" * len(chunk))
            for link, vol, issue, start, end in conn.execute(
                    f"SELECT review_url_resolved, volume, issue, page_start, page_end "
                    f"FROM pi_staging WHERE review_url_resolved IN ({ph})", chunk):
                out[link] = {"volume": vol or "", "issue": issue or "",
                             "page_start": start or "", "page_end": end or ""}
    except sqlite3.OperationalError:
        return {}
    return out


def count_books(min_reviews: int = 1) -> int:
    conn = _get_read_conn()
    return conn.execute("SELECT COUNT(*) FROM books WHERE review_count >= ?",
                        (min_reviews,)).fetchone()[0]


def update_subscriber_last_sent(subscriber_id: int, date_str: str):
    """Update the last_sent_date for a subscriber."""
    with closing(_sub_connect()) as conn, conn:
        conn.execute(
            "UPDATE subscribers SET last_sent_date = ? WHERE id = ?",
            (date_str, subscriber_id),
        )


# --- Question of the week ---
#
# Drafted by Claude as 'pending'; Matt approves or rejects each one in the
# weekly review app. Approval gives the question the next free Monday
# (week_of), the day the digest goes out. Only approved questions whose Monday
# has arrived are ever shown, so a future answer never leaks.

DIGEST_HOUR = 8  # the digest LaunchAgent fires Mondays at 08:00


def _question_row(r):
    if not r:
        return None
    return {"id": r[0], "question": r[1], "choices": json.loads(r[2]),
            "answer": r[3], "explanation": r[4] or "", "status": r[5],
            "week_of": r[6], "note": r[7] or ""}


_Q_COLS = "id, question, choices, answer, explanation, status, week_of, note"


def _today():
    from datetime import date
    return date.today().isoformat()


def get_current_question(today=None):
    """The question running this week, or None."""
    try:
        r = _get_read_conn().execute(
            f"SELECT {_Q_COLS} FROM weekly_questions WHERE status = 'approved' "
            "AND week_of <= ? ORDER BY week_of DESC LIMIT 1", (today or _today(),)).fetchone()
    except sqlite3.OperationalError:  # table not there yet
        return None
    return _question_row(r)


def get_question(qid, today=None):
    """One published question (approved, and its week has arrived)."""
    try:
        r = _get_read_conn().execute(
            f"SELECT {_Q_COLS} FROM weekly_questions WHERE id = ? AND status = 'approved' "
            "AND week_of <= ?", (qid, today or _today())).fetchone()
    except sqlite3.OperationalError:
        return None
    return _question_row(r)


def get_published_questions(today=None):
    """Every question that has run, newest first."""
    try:
        rows = _get_read_conn().execute(
            f"SELECT {_Q_COLS} FROM weekly_questions WHERE status = 'approved' "
            "AND week_of <= ? ORDER BY week_of DESC", (today or _today(),)).fetchall()
    except sqlite3.OperationalError:
        return []
    return [_question_row(r) for r in rows]


def get_question_for_digest(day):
    """The question scheduled for this Monday's digest, if one was approved."""
    with closing(_connect()) as conn, conn:
        r = conn.execute(f"SELECT {_Q_COLS} FROM weekly_questions WHERE status = 'approved' "
                         "AND week_of = ?", (day,)).fetchone()
    return _question_row(r)


HOLD_FIX_COLUMNS = ("book_title", "book_author_first_name", "book_author_last_name",
                    "reviewer_first_name", "reviewer_last_name", "publication_date",
                    "entry_type", "symposium_group")


def add_hold(review_id, note, suggest="", fix=None):
    """Queue a row for the review app. ``suggest`` is the action preselected
    there ('fix', 'keep', 'reject' or '' for none); ``fix`` the proposed values."""
    if suggest not in ("", "fix", "keep", "reject"):
        raise ValueError(f"unknown suggestion {suggest!r}")
    bad = set(fix or ()) - {*HOLD_FIX_COLUMNS, "translation"}
    if bad:
        raise ValueError(f"not correctable from a hold: {sorted(bad)}")
    if suggest == "fix" and not fix:
        raise ValueError("a suggested fix needs its values")
    with closing(_connect()) as conn, conn:
        conn.execute("UPDATE review_holds SET resolved = 1 WHERE review_id = ? AND resolved = 0",
                     (review_id,))
        cur = conn.execute(
            "INSERT INTO review_holds (review_id, note, suggest, fix) VALUES (?, ?, ?, ?)",
            (review_id, note, suggest, json.dumps(fix) if fix else None))
        return cur.lastrowid


def pending_questions():
    with closing(_connect()) as conn, conn:
        rows = conn.execute(f"SELECT {_Q_COLS} FROM weekly_questions WHERE status = 'pending' "
                            "ORDER BY id").fetchall()
    return [_question_row(r) for r in rows]


def add_question(question, choices, answer, explanation=""):
    if len(choices) != 4 or not 0 <= answer < 4:
        raise ValueError("a question needs four choices and an answer index 0-3")
    with closing(_connect()) as conn, conn:
        cur = conn.execute(
            "INSERT INTO weekly_questions (question, choices, answer, explanation) "
            "VALUES (?, ?, ?, ?)", (question, json.dumps(choices), answer, explanation))
        return cur.lastrowid


def next_free_monday(conn, now=None):
    """First Monday whose digest hasn't gone out and has no question yet."""
    from datetime import datetime, timedelta
    now = now or datetime.now()
    d = now.date()
    if d.weekday() == 0 and now.hour >= DIGEST_HOUR:
        d += timedelta(days=7)
    d += timedelta(days=(7 - d.weekday()) % 7)
    taken = {r[0] for r in conn.execute(
        "SELECT week_of FROM weekly_questions WHERE status = 'approved' AND week_of IS NOT NULL")}
    while d.isoformat() in taken:
        d += timedelta(days=7)
    return d.isoformat()


def decide_question(qid, decision, note=""):
    """Approve (schedules it) or reject a pending question."""
    with closing(_connect()) as conn, conn:
        if decision == "approve":
            conn.execute("UPDATE weekly_questions SET status = 'approved', week_of = ?, note = ? "
                         "WHERE id = ? AND status = 'pending'",
                         (next_free_monday(conn), note, qid))
        elif decision == "reject":
            conn.execute("UPDATE weekly_questions SET status = 'rejected', note = ? "
                         "WHERE id = ? AND status = 'pending'", (note, qid))


# --- Reviewers (built by scripts/build_people.py) ---

def reviewer_links(review_ids):
    """{review id: [(name as printed there, page address), ...]} for reviewers with a page."""
    out, ids = {}, [i for i in dict.fromkeys(review_ids) if i]
    try:
        for start in range(0, len(ids), 400):
            chunk = ids[start:start + 400]
            for rid, shown, page in _get_read_conn().execute(
                    f"SELECT review_id, shown, page FROM person_reviews WHERE review_id IN ({','.join('?' * len(chunk))}) "
                    "ORDER BY review_id, position", chunk):
                out.setdefault(rid, []).append((shown, page))
    except sqlite3.OperationalError:   # a catalog from before reviewer pages
        return {}
    return out


def get_person(slug):
    """A reviewer page: {"person", "names", "reviews"}, {"moved": slug}, or None."""
    conn = _get_read_conn()
    conn.row_factory = sqlite3.Row
    try:
        person = conn.execute("SELECT * FROM people WHERE slug = ?", (slug,)).fetchone()
        if not person:
            other = conn.execute("SELECT page FROM person_names WHERE slug = ?", (slug,)).fetchone()
            return {"moved": other["page"]} if other else None
        names = [dict(r) for r in conn.execute(
            "SELECT * FROM person_names WHERE page = ? ORDER BY used DESC, shown", (slug,))]
        rows = [dict(r) for r in conn.execute(
            """SELECT r.*, p.shown AS printed, p.own FROM person_reviews p JOIN reviews r ON r.id = p.review_id
               WHERE p.page = ? ORDER BY r.publication_date DESC, r.id DESC""", (slug,))]
    except sqlite3.OperationalError:
        return None
    return {"person": dict(person), "names": names, "reviews": rows}


def similar_people(slug, names):
    """Pages under names that could be mistaken for this one: another middle
    name, another era, a Jr., or the same initials. Never merged, only listed."""
    conn = _get_read_conn()
    conn.row_factory = sqlite3.Row
    given = [n["given"].split() for n in names if n["given"]]
    out = {}
    for surname in {n["surname"] for n in names}:
        for r in conn.execute("""SELECT n.given, n.page, p.* FROM person_names n JOIN people p ON p.slug = n.page
                                 WHERE n.surname = ? AND n.page != ?""", (surname, slug)):
            theirs = r["given"].split()
            for ours in given:
                initials = len(ours[0]) == 1 or len(theirs[0]) == 1
                if ours[0] == theirs[0] and not initials or initials and all(
                        a[0] == b[0] and (a == b or 1 in (len(a), len(b))) for a, b in zip(ours, theirs)):
                    out[r["page"]] = dict(r)
    return sorted(out.values(), key=lambda p: (-(p["reviews"] + p["contributions"]), p["name"]))


def people_for_sitemap(min_reviews=3):
    try:
        return [tuple(r) for r in _get_read_conn().execute(
            "SELECT p.slug, max(substr(r.created_at, 1, 10)) FROM people p JOIN person_reviews x ON x.page = p.slug "
            "JOIN reviews r ON r.id = x.review_id WHERE p.reviews + p.contributions >= ? GROUP BY p.slug ORDER BY p.slug", (min_reviews,))]
    except sqlite3.OperationalError:
        return []
