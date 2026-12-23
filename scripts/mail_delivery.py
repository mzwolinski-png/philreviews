"""Shared delivery state on the publishing Mac. No recipient list or tokens on disk."""
from contextlib import closing, contextmanager
import fcntl
import gzip
import hashlib
import json
import logging
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import time

import db
import deploy

log = logging.getLogger(__name__)


def fetch_verified(kind):
    """Only an explicit, valid empty JSON list means no recipients."""
    table, columns = {
        "digest": ("subscribers", "email,token,subfields"),
        "follow": ("follows", "email,follow_type,follow_value,norm_value,token,created_at"),
    }[kind]
    script = (
        "import sqlite3,json; "
        "c=sqlite3.connect('file:/data/subscribers.db?mode=ro',uri=True); "
        "c.row_factory=sqlite3.Row; "
        f"rows=c.execute('SELECT {columns} FROM {table} WHERE verified=1'); "
        "print(json.dumps([dict(r) for r in rows]))"
    )
    for attempt in range(3):
        try:
            result = subprocess.run(
                ["fly", "ssh", "console", "-a", deploy.FLY_APP, "-C", f'python3 -c "{script}"'],
                capture_output=True, text=True, timeout=120, check=True)
            for line in reversed(result.stdout.splitlines()):
                if line.strip().startswith("["):
                    rows = json.loads(line)
                    if isinstance(rows, list) and all(
                            isinstance(r, dict) and set(columns.split(",")) <= r.keys()
                            and r["email"] and r["token"] for r in rows):
                        return rows
                    break
        except (OSError, subprocess.SubprocessError, ValueError):
            pass
        log.warning("%s recipient fetch failed, attempt %d/3", kind, attempt + 1)
        if attempt < 2:
            time.sleep(15)
    raise RuntimeError(f"Could not retrieve verified {kind} recipients")


@contextmanager
def published_catalog():
    """Use only the archived snapshot matching the release reported by the site."""
    expected = deploy._live_identity()
    archive = Path(db.DB_PATH).parent / "backups" / "published" / f"reviews-{expected[1]}.db.gz"
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "published.db"
        with gzip.open(archive, "rb") as src, path.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as conn:
            identity = conn.execute("SELECT review_count, release_id FROM catalog_release").fetchone()
            if identity != expected or conn.execute("SELECT count(*) FROM reviews").fetchone()[0] != expected[0]:
                raise RuntimeError("Archived catalog does not match the published release")
            conn.row_factory = sqlite3.Row
            yield conn


def additions(conn, lower, since=None):
    return list(_entries(conn, lower, since))


def _entries(conn, lower, since):
    """IDs are AUTOINCREMENT. Publication dates may be incomplete or years old."""
    condition = "r.id > ?" if since is None else "r.created_at >= ?"
    # A release published before contribution titles were recorded has no column.
    titled = "contribution_title" in [c[1] for c in conn.execute("PRAGMA table_info(reviews)")]
    rows = conn.execute(f"""
        SELECT {'r.contribution_title' if titled else "'' AS contribution_title"}, r.symposium_group, r.id, r.created_at, r.book_title, r.book_author_first_name, r.book_author_last_name,
               r.reviewer_first_name, r.reviewer_last_name, r.publication_source, r.review_link,
               r.doi, r.subfield_primary, r.subfield_secondary, r.publication_date,
               r.entry_type, b.slug AS book_slug
        FROM reviews r LEFT JOIN books b USING(book_key)
        WHERE {condition} ORDER BY r.id""", (lower if since is None else since,))
    for row in rows:
        review = dict(row)
        link = review.get("review_link") or ""
        if "ebsco.com" in link or (not link and not review["doi"]):
            slug = review.get("book_slug")
            review["review_link"] = f"https://philreviews.org/book/{slug}" if slug else ""
        yield review


def _recipient(email):
    return hashlib.sha256(email.strip().lower().encode()).hexdigest()


class Batch:
    def __init__(self, conn, channel):
        self.conn = conn
        self.channel = channel
        row = conn.execute("SELECT last_id FROM checkpoints WHERE channel=?", (channel,)).fetchone()
        self.lower = row[0] if row else None
        # Preserve the first attempt's window even if the site or archive is
        # unavailable before we can resolve the initial boundary to a review ID.
        if channel == "digest" and self.lower is None:
            with conn:
                conn.execute("INSERT OR IGNORE INTO bootstrap VALUES('digest',datetime('now','-7 days'))")
            self.cutoff = conn.execute("SELECT since FROM bootstrap WHERE channel='digest'").fetchone()[0]

    def advance(self, review_id):
        if self.lower is not None and review_id < self.lower:
            raise RuntimeError("Delivery checkpoint cannot move backwards")
        with self.conn:
            self.conn.execute("INSERT OR REPLACE INTO checkpoints VALUES(?,?)",
                              (self.channel, review_id))
        self.lower = review_id

    def sent(self, email):
        return {r[0] for r in self.conn.execute(
            "SELECT review_id FROM accepted WHERE channel=? AND recipient=? AND review_id>?",
            (self.channel, _recipient(email), self.lower))}

    def record(self, email, ids):
        # Commit immediately after each successful provider response. A partial
        # failure leaves the batch open, with successful pairs excluded on retry.
        recipient = _recipient(email)
        with self.conn:
            self.conn.executemany("INSERT INTO accepted(channel,recipient,review_id) VALUES(?,?,?)",
                                  [(self.channel, recipient, i) for i in ids])


@contextmanager
def batch(channel, dry_run=False):
    path = Path(db.DB_PATH).with_name("mail_delivery.db")
    if dry_run:
        with closing(sqlite3.connect(":memory:")) as copy:
            if path.exists():
                with closing(sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True)) as src:
                    src.backup(copy)
            _schema(copy)
            yield Batch(copy, channel)
        return
    # Serialize the send itself, including the gap between SMTP and the commit.
    with os.fdopen(os.open(str(path) + ".lock", os.O_CREAT | os.O_RDWR, 0o600), "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        os.close(os.open(path, os.O_CREAT | os.O_RDWR, 0o600))
        with closing(sqlite3.connect(path)) as conn:
            _schema(conn)
            yield Batch(conn, channel)


def _schema(conn):
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS bootstrap(channel TEXT PRIMARY KEY, since TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS checkpoints(channel TEXT PRIMARY KEY, last_id INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS accepted(
            channel TEXT NOT NULL, recipient TEXT NOT NULL, review_id INTEGER NOT NULL,
            accepted_at TEXT DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY(channel,recipient,review_id));
    """)


def prepare_follows():
    """Persist the initial boundary before ingestion, even if publication later fails."""
    with closing(db.open_catalog()) as source:
        before = source.execute("SELECT coalesce(max(id),0) FROM reviews").fetchone()[0]
    with batch("follow") as state:
        if state.lower is None:
            state.advance(before)
        return before, state.lower
