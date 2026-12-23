"""Check a full catalog or restore a .db.gz backup without changing the source."""
import argparse
from contextlib import closing
import gzip
import os
import re
from pathlib import Path
import shutil
import sqlite3
import tempfile

import deploy


def check(source, restore_to=None):
    # FTS5 integrity-check uses INSERT syntax. Run it exclusively on a copy.
    with tempfile.TemporaryDirectory(dir=restore_to.parent if restore_to else None) as folder:
        copy = Path(folder) / "catalog.db"
        if source.suffix == ".gz":
            with gzip.open(source, "rb") as src, copy.open("xb") as dst:
                shutil.copyfileobj(src, dst)
        else:
            with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as src, \
                    closing(sqlite3.connect(copy)) as dst:
                src.backup(dst)
        with closing(sqlite3.connect(copy)) as conn, conn:
            conn.execute("PRAGMA journal_mode=DELETE")
            books = conn.execute("SELECT count(*) FROM books").fetchone()[0]
            keyed = conn.execute("SELECT count(book_key) FROM reviews").fetchone()[0]
            count = deploy._validate(conn, {"books": books, "reviews_keyed": keyed})
            if count < 200000:
                raise ValueError("Expected a full PhilReviews catalog (at least 200,000 reviews)")
            archive = re.fullmatch(r"reviews-([a-f0-9]{32})[.]db[.]gz", source.name)
            if archive or conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                            "AND name='catalog_release'").fetchone():
                release = conn.execute("SELECT release_id, review_count FROM catalog_release").fetchall()
                if len(release) != 1 or not release[0][0] or release[0][1] != count:
                    raise ValueError("Catalog release mismatch")
                if archive and archive.group(1) != release[0][0]:
                    raise ValueError("Archive name and release ID disagree")
        if restore_to:
            if any(Path(str(restore_to) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
                raise FileExistsError("Destination has SQLite sidecars")
            copy.chmod(0o600)
            os.link(copy, restore_to)
        return count, books


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("catalog", type=Path)
    parser.add_argument("--restore-to", type=Path, help="New, isolated file only")
    args = parser.parse_args()
    print("Validated %d reviews and %d books" % check(args.catalog, args.restore_to))
