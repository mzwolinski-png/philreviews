#!/usr/bin/env python3
"""Shared deployment utilities for syncing the database to Fly.io."""

import base64
import fcntl
import gzip
from contextlib import closing, contextmanager
from pathlib import Path
import tempfile
import uuid
import requests
import json
import logging
import os
import shutil
import sqlite3
import subprocess
import time

import db
from scraper_base import notify_failure

log = logging.getLogger(__name__)

FLY_APP = os.environ.get("FLY_APP", "philreviews")
ROOT = os.path.dirname(os.path.abspath(__file__))


# Runs on the Fly machine (no procps there): HUP the gunicorn master, then wait
# for a worker that did not exist before -- it is the one serving the new file.
_RELOAD_PY = """
import os, signal, time

def gunicorns():
    procs = {}
    for p in os.listdir('/proc'):
        try:
            if p.isdigit() and b'gunicorn' in open('/proc/%s/cmdline' % p, 'rb').read():
                procs[int(p)] = int(open('/proc/%s/stat' % p).read().split()[3])
        except OSError:      # exited while we looked
            pass
    return procs

procs = gunicorns()
master = [p for p, parent in procs.items() if parent not in procs][0]
os.kill(master, signal.SIGHUP)
for _ in range(30):
    time.sleep(1)
    if set(gunicorns()) - set(procs):
        print('RELOADED')
        break
else:
    print('NOT RELOADED')
"""
_RELOAD_SCRIPT = ("import base64; exec(base64.b64decode('%s'))"
                  % base64.b64encode(_RELOAD_PY.encode()).decode())


HEALTH = "https://philreviews.org/health"
WEEKLY_STATE = Path(ROOT) / "scripts" / "weekly_state.json"


def _require_checks_complete():
    if WEEKLY_STATE.exists():
        state = json.loads(WEEKLY_STATE.read_text())
        if state.get("checks_pending_since"):
            raise RuntimeError("Weekly catalog checks outstanding. Finish update.py before publishing.")



def _live_identity():
    response = requests.get(HEALTH, timeout=10)
    response.raise_for_status()
    data = response.json()
    if data.get("status") != "ok" or "release_id" not in data:
        raise ValueError("Deploy the release-aware web app before syncing data")
    count, release = data["reviews"], data["release_id"]
    if type(count) is not int or count <= 0:
        raise ValueError("Invalid live count")
    if release is not None and uuid.UUID(release).hex != release:
        raise ValueError("Invalid live release ID")
    return count, release or "legacy"


def _site_serves(expected, wait=45):
    why = "no answer"
    deadline = time.monotonic() + wait
    while time.monotonic() < deadline:
        try:
            got = _live_identity()
            if got == expected:
                return True
            why = f"site reports {got}, uploaded database has {expected}"
        except Exception as exc:
            why = f"could not ask the site ({type(exc).__name__}: {exc})"
        time.sleep(3)
    log.warning("Live check failed: %s", why)
    return False


@contextmanager
def _publication_lock(timeout=300):
    # Editorial and scheduled jobs share the same local catalog.
    with open(str(db.DB_PATH) + ".upload.lock", "a") as lock:
        deadline = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Another catalog publication is still running")
                time.sleep(1)
        yield


def _validate(conn, stats):
    if conn.execute("PRAGMA integrity_check").fetchone() != ("ok",):
        raise ValueError("SQLite integrity check failed")
    # rank=1 compares the FTS index against the actual external content.
    conn.execute("INSERT INTO reviews_fts(reviews_fts,rank) VALUES('integrity-check',1)")
    if not conn.execute("SELECT rowid FROM reviews_fts WHERE reviews_fts MATCH 'ethics' LIMIT 1").fetchone():
        raise ValueError("Search smoke test failed")
    counts = conn.execute("SELECT count(*), count(book_key) FROM reviews").fetchone()
    books = conn.execute("SELECT count(*),sum(review_count) FROM books").fetchone()
    if not books[0] or books != (stats["books"], stats["reviews_keyed"]) or counts[1] != books[1]:
        raise ValueError("Book coverage changed after rebuild")
    if conn.execute("""
        SELECT 1 FROM books LEFT JOIN
          (SELECT book_key, count(*) AS n FROM reviews WHERE book_key IS NOT NULL
           GROUP BY book_key) USING(book_key)
        WHERE n IS NULL OR review_count != n LIMIT 1""").fetchone():
        raise ValueError("Stale book counts")
    if conn.execute("""
        SELECT 1 FROM book_slug_redirects AS d LEFT JOIN books AS b ON b.slug=d.new_slug
        WHERE b.slug IS NULL OR d.old_slug IN (SELECT slug FROM books) LIMIT 1""").fetchone():
        raise ValueError("Invalid book redirect")
    return counts[0]


def _snapshot(path):
    """All publishers rebuild after edits, even when the net change is zero."""
    from scripts import build_books
    with closing(db.open_catalog()) as source:
        if not source.execute("SELECT 1 FROM reviews LIMIT 1").fetchone():
            raise ValueError("Refusing to publish an empty database")
    release = uuid.uuid4().hex
    deadline = time.monotonic() + 180

    def progress(status, remaining, total):
        if time.monotonic() > deadline:
            raise TimeoutError("Timed out taking catalog snapshot")

    with closing(sqlite3.connect(path)) as staged:
        def copy_indexed_catalog(source):
            source.backup(staged, pages=2048, progress=progress)

        stats = build_books.rebuild(snapshot=copy_indexed_catalog)
        log.info("Book index: %s", stats)
        if staged.execute("PRAGMA journal_mode=DELETE").fetchone()[0] != "delete":
            raise RuntimeError("Snapshot still depends on WAL")
        with staged:
            count = _validate(staged, stats)
            staged.execute("DROP TABLE IF EXISTS catalog_release")
            staged.execute("CREATE TABLE catalog_release(release_id TEXT PRIMARY KEY, "
                           "review_count INTEGER NOT NULL)")
            staged.execute("INSERT INTO catalog_release VALUES (?,?)", (release, count))
    return count, release


def _check_size(count, live_count, approved_count):
    if count <= 0 or (count != approved_count and
                      (count < 200_000 or count * 100 < live_count * 95)):
        raise ValueError(f"Unexpected catalog size {count} (live {live_count}). "
                         "Inspect the change before approving that exact count.")


def _console(command, timeout=60):
    result = subprocess.run(["fly", "ssh", "console", "-a", FLY_APP, "-C", command],
                            cwd=ROOT, capture_output=True, text=True, timeout=timeout)
    if result.returncode:   # say what the server said, not just "exit status 1"
        raise RuntimeError("Fly command failed: "
                           + " ".join((result.stderr or result.stdout or "").split())[-300:])
    return result


def _transfer(archive, expected, previous):
    count, release = expected
    # The compressed upload goes on the VM's /tmp, never on the small /data volume.
    remote_gz = f"/tmp/reviews-{release}.db.gz"
    remote_db = f"/data/reviews-{release}.db"
    try:
        # A sync killed midway never reaches the cleanup below. Each unpacked copy
        # is ~430 MB and has its own name, so they would pile up until the 3 GB
        # volume was full. The publication lock means nothing else is using them.
        _console("sh -c 'rm -f /tmp/reviews-*.db.gz /data/reviews-*.db'")
        subprocess.run(["fly", "ssh", "sftp", "shell", "-a", FLY_APP],
                       input=f"put {archive} {remote_gz}\n", cwd=ROOT, capture_output=True,
                       text=True, timeout=600, check=True)
        unpack = _console(f"sh -c 'nice -n 19 gunzip -c {remote_gz} > {remote_db} "
                          "&& echo UNPACK_OK'", timeout=600)
        if "UNPACK_OK" not in unpack.stdout.split():
            raise RuntimeError("Could not unpack the uploaded DB")
        installer = (Path(ROOT) / "scripts" / "install_catalog.py").read_bytes()
        encoded = base64.b64encode(installer).decode()
        result = _console(
            f"""python3 -c "import base64; exec(base64.b64decode('{encoded}'))" """
            f"{count} {release} {previous[0]} {previous[1]}",
            timeout=600 if previous == BROKEN else 120)
        if "SWAP_OK" not in result.stdout.split():
            raise RuntimeError("Remote swap was not confirmed")
    finally:
        try:
            _console(f"rm -f {remote_gz} {remote_db}")
        except Exception:
            log.warning("Could not clean up release %s", release, exc_info=True)


def _verify_live(expected):
    if _site_serves(expected):
        return True
    log.warning("Reloading gunicorn after failed publication check")
    reload = _console(f'python3 -c "{_RELOAD_SCRIPT}"', timeout=90)
    if "RELOADED" in reload.stdout.splitlines() and _site_serves(expected):
        return True
    log.warning("Reload unconfirmed, restarting app")
    subprocess.run(["fly", "apps", "restart", FLY_APP], cwd=ROOT, check=True,
                   capture_output=True, text=True, timeout=60)
    return _site_serves(expected)


def _retain(archive, release):
    """Keep the two most recent verified snapshots off the Fly volume."""
    directory = Path(db.DB_PATH).parent / "backups" / "published"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.replace(archive, directory / f"reviews-{release}.db.gz")
    copies = sorted(directory.glob("reviews-*.db.gz"), key=lambda p: p.stat().st_mtime)
    for old in copies[:-2]:
        old.unlink()


def _clear_stale_uploads(directory):
    """Remove working copies left behind by a sync that was killed."""
    for old in directory.parent.glob("reviews.db.upload-*"):
        if old != directory and old.is_dir():
            shutil.rmtree(old, ignore_errors=True)


BROKEN = (0, "broken")   # stands in for a live catalog that cannot say what it is


def _live_or_broken(replace_broken):
    """The site's answer. When it has none and the caller allows it, BROKEN:
    the installer then replaces the file only if it finds it damaged itself."""
    try:
        return _live_identity()
    except requests.RequestException as exc:
        if not replace_broken:
            raise
        log.warning("Live site gives no catalog status (%s); the server will check the file", exc)
        return BROKEN


def _publish(directory, retries, approved_count, replace_broken=False):
    path = directory / "reviews.db"
    archive = directory / "reviews.db.gz"
    _require_checks_complete()
    expected = _snapshot(path)
    _require_checks_complete()
    with path.open("rb") as src, gzip.open(archive, "wb") as dst:
        shutil.copyfileobj(src, dst)
    previous = None
    for attempt in range(1, retries + 1):
        try:
            live = _live_or_broken(replace_broken)
            if live == expected:  # the swap succeeded but the SSH reply was lost
                return expected, archive
            if previous is None:
                previous = live
            if previous != live:
                raise ValueError("Another release was published during this sync")
            _check_size(expected[0], live[0], approved_count)
            _transfer(archive, expected, previous)
        except ValueError:
            raise
        except Exception:
            if attempt == retries:
                raise
            log.exception("Transfer %s failed, retrying the same snapshot", attempt)
            time.sleep(30 * attempt)
            continue
        if not _verify_live(expected):
            raise RuntimeError("Release was swapped but could not be verified after restart")
        return expected, archive
    raise ValueError("At least one publication attempt is required")


def sync_to_fly(retries=3, *, approved_count=None, replace_broken=False):
    """True only after the site reports this exact release and review count.

    replace_broken=True is for a live database that is corrupt or missing, when
    the site cannot answer the usual checks. It has no effect on a healthy one.
    """
    try:
        with _publication_lock(), tempfile.TemporaryDirectory(
                prefix="reviews.db.upload-", dir=Path(db.DB_PATH).parent) as tmp:
            _clear_stale_uploads(Path(tmp))
            expected, archive = _publish(Path(tmp), retries, approved_count, replace_broken)
            try:
                _retain(archive, expected[1])
            except OSError:
                log.exception("Published, but could not archive the verified snapshot")
                notify_failure("catalog_backup", "Verified release could not be archived")
            log.info("Fly.io deploy complete: %s", expected)
            return True
    except Exception as exc:
        log.exception("Catalog publication failed")
        notify_failure("sync_to_fly", str(exc))
        return False
