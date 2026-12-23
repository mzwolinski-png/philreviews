"""Executed on Fly from deploy.py. Keep this helper standard-library only."""
import fcntl
import os
from pathlib import Path
import sqlite3
import sys
from contextlib import closing


def identity(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as conn:
        count = conn.execute("SELECT count(*) FROM reviews").fetchone()[0]
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='catalog_release'").fetchone():
            return count, "legacy"
        release, declared = conn.execute(
            "SELECT release_id, review_count FROM catalog_release").fetchone()
        if count != declared:
            raise ValueError("inconsistent review count")
        return count, release


def broken(path):
    """Why the live catalog cannot be served, or None if it is sound."""
    if not path.exists():
        return "missing"
    try:
        identity(path)
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=30)) as conn:
            if not conn.execute("SELECT 1 FROM reviews LIMIT 1").fetchone():
                return "no reviews"
            if not conn.execute("SELECT 1 FROM books LIMIT 1").fetchone():
                return "no books"
            conn.execute("SELECT rowid FROM reviews_fts WHERE reviews_fts MATCH 'ethics' LIMIT 1").fetchone()
            result = conn.execute("PRAGMA quick_check(1)").fetchone()[0]
            return None if result == "ok" else result
    except (sqlite3.Error, ValueError, TypeError) as exc:
        if "locked" in str(exc) or "busy" in str(exc):
            raise   # in use, not damaged
        return str(exc) or type(exc).__name__


def set_aside(directory):
    """Keep the damaged file and its sidecars, replacing any kept earlier."""
    for ext in ("", "-wal", "-shm"):
        old, kept = directory / ("reviews.db" + ext), directory / ("broken-reviews.db" + ext)
        kept.unlink(missing_ok=True)
        if old.exists():
            os.replace(old, kept)


def install(directory, expected, previous):
    """Check and swap under one lock. Never discard uncheckpointed writes."""
    staged = directory / ("reviews-" + expected[1] + ".db")
    live = directory / "reviews.db"
    with (directory / ".catalog.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if identity(staged) != expected:
            raise ValueError("wrong uploaded catalog")
        if previous[1] == "broken":
            why = broken(live)
            if why is None:
                raise ValueError("live catalog is sound, publish normally")
            print("Replacing broken catalog:", why)
            set_aside(directory)
            os.replace(staged, live)
            return
        if identity(live) != previous:
            raise ValueError("live catalog changed during upload")
        wal = directory / "reviews.db-wal"
        if wal.exists() and wal.stat().st_size:
            raise RuntimeError("live WAL has data, checkpoint it before publishing")
        wal.unlink(missing_ok=True)
        (directory / "reviews.db-shm").unlink(missing_ok=True)
        os.replace(staged, live)


if __name__ == "__main__":
    _, count, release, old_count, old_release = sys.argv
    install(Path("/data"), (int(count), release), (int(old_count), old_release))
    print("SWAP_OK")
