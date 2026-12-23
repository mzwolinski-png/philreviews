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


def install(directory, expected, previous):
    """Check and swap under one lock. Never discard uncheckpointed writes."""
    staged = directory / ("reviews-" + expected[1] + ".db")
    live = directory / "reviews.db"
    with (directory / ".catalog.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if identity(staged) != expected:
            raise ValueError("wrong uploaded catalog")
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
