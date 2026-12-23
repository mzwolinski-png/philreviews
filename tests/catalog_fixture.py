"""Small deterministic catalog for page, search and crawler tests."""
from contextlib import closing
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import app
import db
import pi_import
from scripts import build_books


def populate():
    db.init_db()

    def add(title, first, last, journal, reviewer, link, **extra):
        db.insert_review(dict(book_title=title, book_author_first_name=first,
                              book_author_last_name=last, reviewer_last_name=reviewer,
                              review_link=link, publication_source=journal,
                              publication_date="2001-05-01", subfield_primary="ethics",
                              entry_type=extra.pop("entry_type", "review"), **extra))

    for i, journal in enumerate(("Ethics", "Mind", "Ethics, Place and Environment")):
        add("A Theory of Justice", "John", "Rawls", journal, f"Reader {i}",
            f"https://doi.org/10.0000/test.{i}", subfield_secondary="political",
            entry_type="symposium", symposium_group="test-symposium")
    add("Ethics and the Limits of Philosophy", "Bernard", "Williams", "Mind",
        "Smith", "https://example.org/ethics")
    add("Groundless Belief", "Michael", "Williams", "Mind",
        "Jones", "https://example.org/belief")
    add("Common Good Constitutionalism", "Adrian", "Vermeule", "New York Review of Books",
        "Lilla", "https://www.nybooks.com/articles/2024/06/20/"
        "the-tower-and-the-sewer-why-liberalism-failed-deneen/#common-good-constitution")
    link = "https://research.ebsco.com/plink/fixture"
    add("Critique of Pure Reason", "Immanuel", "Kant", "Mind", "Taylor", link)
    build_books.rebuild()
    with closing(db._connect()) as conn, conn:
        pi_import.init_staging(conn)
        conn.execute("INSERT INTO pi_staging (an,volume,issue,page_start,page_end,"
                     "review_url_resolved) VALUES ('demo','8','1','7','12',?)", (link,))
        conn.execute("INSERT INTO book_slug_redirects SELECT 'old-justice',slug FROM books "
                     "WHERE author_last='Rawls'")


def use_catalog():
    """unittest module setup. Never write to an existing project's data."""
    tmp = tempfile.TemporaryDirectory()
    unittest.addModuleCleanup(tmp.cleanup)
    root = Path(tmp.name)
    for p in (patch.multiple(db, DB_PATH=str(root / "reviews.db"),
                             SUBSCRIBERS_DB_PATH=str(root / "subscribers.db")),
              patch.object(app, "CSP_DB_PATH", str(root / "csp.db")),
              patch.object(app, "_rate_limiter", app._RateLimiter()),
              patch.dict(app.app.config, TESTING=True)):
        p.start()
        unittest.addModuleCleanup(p.stop)
    db.close_read_conn()
    db.invalidate_caches()
    unittest.addModuleCleanup(db.invalidate_caches)
    unittest.addModuleCleanup(db.close_read_conn)
    populate()
