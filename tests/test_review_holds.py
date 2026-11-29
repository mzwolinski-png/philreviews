"""Rows Claude could not settle are queued for the review app with a note and,
where there is one, a proposed correction.

Added 2026-11-29: ten rows from the wrong-author pass had only been listed in a
chat message, where nothing could be decided about them.
"""
import os
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import db as real_db  # noqa: E402
import review_app  # noqa: E402


def rec(n, **kw):
    base = {"publication_source": "Radical Philosophy",
            "book_title": "Wittgenstein and Gadamer",
            "book_author_first_name": "Robert J", "book_author_last_name": "Fogelin",
            "reviewer_first_name": "Chris", "reviewer_last_name": "Lawn",
            "publication_date": "2006-01-01", "access_type": "Restricted",
            "entry_type": "review", "review_link": f"https://example.org/r/{n}"}
    base.update(kw)
    return base


class Holds(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._orig = real_db.DB_PATH
        real_db.DB_PATH = os.path.join(self.tmp, "t.db")
        real_db.init_db()
        for n in range(4):
            real_db.insert_review(rec(n))
        with real_db._connect() as conn:
            conn.execute("UPDATE reviews SET reviewed = 1")
            self.ids = [r[0] for r in conn.execute("SELECT id FROM reviews ORDER BY id")]

    def tearDown(self):
        real_db.DB_PATH = self._orig
        shutil.rmtree(self.tmp, ignore_errors=True)

    def row(self, rid):
        with real_db._connect() as conn:
            return conn.execute(
                "SELECT book_author_last_name, reviewer_last_name FROM reviews WHERE id = ?",
                (rid,)).fetchone()

    def open_holds(self):
        return {h["id"]: h for h in review_app.load_holds()}

    def test_a_held_row_is_listed_with_its_note_and_proposed_change(self):
        a = self.ids[0]
        real_db.add_hold(a, "Author and reviewer look wrong.", "fix",
                         {"book_author_first_name": "Chris", "book_author_last_name": "Lawn",
                          "reviewer_first_name": "Alessandra", "reviewer_last_name": "Tanesini"})
        h = self.open_holds()[a]
        self.assertEqual(h["note"], "Author and reviewer look wrong.")
        self.assertEqual(h["suggest"], "fix")
        self.assertEqual(h["changes"], [("Author", "Robert J Fogelin", "Chris Lawn"),
                                        ("Reviewer", "Chris Lawn", "Alessandra Tanesini")])
        page = review_app.render_holds([h])
        self.assertIn("Apply fix", page)
        self.assertIn("Alessandra Tanesini", page)

    def test_apply_fix_writes_the_proposal_and_closes_the_hold(self):
        a = self.ids[0]
        real_db.add_hold(a, "n", "fix", {"book_author_first_name": "Chris",
                                         "book_author_last_name": "Lawn",
                                         "reviewer_first_name": "Alessandra",
                                         "reviewer_last_name": "Tanesini"})
        review_app.apply_decisions([], [], [], [a])
        self.assertEqual(tuple(self.row(a)), ("Lawn", "Tanesini"))
        self.assertEqual(self.open_holds(), {})

    def test_an_undecided_hold_stays_open_and_the_others_close(self):
        a, b, c, d = self.ids
        for rid in self.ids:
            real_db.add_hold(rid, "n")
        review_app.apply_decisions([a], [{"id": b, "note": "not a review"}],
                                   [{"id": c, "note": "author is Lawn"}])
        self.assertEqual(set(self.open_holds()), {d})
        self.assertIsNone(self.row(b))                       # rejected: deleted
        self.assertEqual(tuple(self.row(a)), ("Fogelin", "Lawn"))   # left as is
        with real_db._connect() as conn:
            self.assertEqual(conn.execute(
                "SELECT note FROM review_flags WHERE review_id = ?", (c,)).fetchone()[0],
                "author is Lawn")

    def test_a_fix_cannot_touch_other_columns(self):
        with self.assertRaises(ValueError):
            real_db.add_hold(self.ids[0], "n", "fix", {"doi": "10.1/x"})
        with self.assertRaises(ValueError):
            real_db.add_hold(self.ids[0], "n", "fix")

    def test_a_suggested_fix_that_changes_nothing_is_not_preselected(self):
        a = self.ids[0]
        real_db.add_hold(a, "n", "fix", {"reviewer_last_name": "Lawn"})
        h = self.open_holds()[a]
        self.assertEqual((h["suggest"], h["changes"]), ("", []))
        self.assertNotIn("Apply fix", review_app.render_holds([h]))


if __name__ == "__main__":
    unittest.main()
