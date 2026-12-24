"""Unit tests for integrity_check pure helpers (no DB / network)."""
import os, sys, unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import integrity_check as ic


class IsPersonName(unittest.TestCase):
    def test_plain_names(self):
        self.assertTrue(ic._is_person_name("John Rawls"))
        self.assertTrue(ic._is_person_name("Lynne Rudder Baker"))

    def test_rejects_title_punctuation(self):
        # commas/colons/semicolons mark a title fragment, never a name
        self.assertFalse(ic._is_person_name("The Legacy of Parmenides, Eleatic Monism"))
        self.assertFalse(ic._is_person_name("Justice: A Reader"))

    def test_rejects_wrong_word_count(self):
        self.assertFalse(ic._is_person_name("Springer"))            # 1 word
        self.assertFalse(ic._is_person_name("a b c d e"))           # 5 words

    def test_rejects_lowercase_nonparticle(self):
        self.assertFalse(ic._is_person_name("john rawls"))


class StripOrderSuffix(unittest.TestCase):
    # Convention (user decision 2026-07-06): order suffixes are KEPT, canonically
    # as "Lastname, O.P." on the last-name field — not stripped.
    def test_normalizes_op_to_lastname(self):
        # suffix stranded in the first-name field is moved onto the last name
        self.assertEqual(ic._strip_order_suffix("Gregory O.P.", "Smith"),
                         ("Gregory", "Smith, O.P."))

    def test_particle_aware(self):
        # "de Lubac" surname stays together; suffix kept as ", O.P." on the last name
        self.assertEqual(ic._strip_order_suffix("Henri", "de Lubac O.P."),
                         ("Henri", "de Lubac, O.P."))

    def test_excludes_cm_cp_initials(self):
        # documented gotcha: C.M./C.P. collide with middle initials -> never strip
        self.assertIsNone(ic._strip_order_suffix("Nancy C.M.", "Hartsock"))
        self.assertIsNone(ic._strip_order_suffix("J. C.P.", "Wright"))

    def test_no_suffix_no_change(self):
        self.assertIsNone(ic._strip_order_suffix("John", "Smith"))


class LeavesGoodRowsAlone(unittest.TestCase):
    """2026-12-23: a full run retitled Oxford Studies in Metaethics "Russ Shafer-Landau"."""

    def run_on(self, title, first, last, reviewed=0):
        import sqlite3, tempfile
        from unittest import mock
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "t.db")
            c = sqlite3.connect(path)
            c.execute("""create table reviews (id integer primary key, book_title, book_author_first_name, book_author_last_name,
                reviewer_first_name, reviewer_last_name, publication_source, doi, review_link, created_at, reviewed, entry_type, symposium_group)""")
            c.execute("insert into reviews values (1,?,?,?,'Ann','Other','Ethics','','', '2026-12-26', ?, 'review', '')", (title, first, last, reviewed))
            c.commit(); c.close()
            with mock.patch.object(ic.db, "DB_PATH", path):
                ic.run_integrity_check()
            c = sqlite3.connect(path)
            row = c.execute("select book_title, book_author_first_name, book_author_last_name from reviews").fetchone()
            c.close()
            return row

    def test_titles_that_open_with_a_publisher_or_city(self):
        for row in (("Oxford Studies in Metaethics, Vol. 3", "Russ", "Shafer-Landau"),
                    ("Gilles Deleuze: Image and Text", "Eugene W. Holland, Daniel W. Smith and Charles J.", "Stivale"),
                    ("Armistice 1918", "Harry R.", "Rudin"),
                    ("Thing and Space: Lectures of 1907", "Edmund", "Husserl")):
            self.assertEqual(self.run_on(*row), row)

    def test_real_swaps_are_still_undone(self):
        got = self.run_on("Oxford: Clarendon Press, 1994", "The Nature of Moral", "Reasoning and Its Limits")
        self.assertIn("Moral Reasoning", got[0])

    def test_approved_rows_are_not_touched(self):
        row = ("A Title, London, Routledge, 1999", "Ann", "Author")
        self.assertEqual(self.run_on(*row, reviewed=1), row)
        self.assertEqual(self.run_on(*row)[0], "A Title")


if __name__ == "__main__":
    unittest.main()
