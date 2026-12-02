"""A review we can only reach through a subscription database shows its citation.

About 49,000 reviews carry a link into a library database the public cannot
open. Listings used to offer a Google search in its place, and book pages
printed the database link itself. Where the import recorded volume and pages,
the site now prints those and offers no link.
"""
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import app as appmod  # noqa: E402
import db as real_db  # noqa: E402
import pi_import  # noqa: E402

DB_LINK = "https://research.ebsco.com/plink/abc"


class CitationText(unittest.TestCase):
    def cite(self, date="1971-06-01", **kw):
        base = {"volume": "", "issue": "", "page_start": "", "page_end": ""}
        base.update(kw)
        return appmod.citation_text(date, base)

    def test_volume_issue_and_page_range(self):
        self.assertEqual(self.cite(volume="33", issue="2", page_start="385", page_end="388"),
                         "vol. 33, no. 2 (1971), pp. 385–388")

    def test_single_page(self):
        self.assertEqual(self.cite(volume="33", page_start="385", page_end="385"),
                         "vol. 33 (1971), p. 385")
        self.assertEqual(self.cite(volume="33", page_start="385"), "vol. 33 (1971), p. 385")

    def test_double_issue_gets_a_dash(self):
        self.assertEqual(self.cite(volume="12", issue="1-2", page_start="9", page_end="11"),
                         "vol. 12, no. 1–2 (1971), pp. 9–11")

    def test_issue_without_volume(self):
        self.assertEqual(self.cite(issue="67", page_start="40", page_end="41"),
                         "no. 67 (1971), pp. 40–41")

    def test_placeholder_pages_are_left_out(self):
        for start, end in (("X", "X"), ("x", "x"), ("-", ""), ("0", "0")):
            self.assertEqual(self.cite(volume="5", page_start=start, page_end=end),
                             "vol. 5 (1971)", (start, end))

    def test_electronic_pages_are_kept(self):
        self.assertEqual(self.cite(volume="5", page_start="e1", page_end="e4"),
                         "vol. 5 (1971), pp. e1–e4")

    def test_year_alone_is_not_a_citation(self):
        self.assertEqual(self.cite(), "")
        self.assertEqual(appmod.citation_text("1971-06-01", None), "")

    def test_no_year(self):
        self.assertEqual(self.cite(date="", volume="33", page_start="385"), "vol. 33, p. 385")


class Normalize(unittest.TestCase):
    ROW = {"id": 1, "book_title": "Some Book", "reviewer_first_name": "Jane",
           "reviewer_last_name": "Reviewer", "publication_source": "Mind",
           "publication_date": "1971-06-01", "review_link": DB_LINK}

    def test_database_link_with_a_citation_has_no_link(self):
        out = appmod.normalize(dict(self.ROW), {"volume": "33", "issue": "", "page_start": "385",
                                                 "page_end": "388"})
        self.assertEqual(out["link"], "")
        self.assertFalse(out["link_search"])
        self.assertEqual(out["citation"], "vol. 33 (1971), pp. 385–388")

    def test_database_link_without_one_keeps_the_search(self):
        out = appmod.normalize(dict(self.ROW))
        self.assertTrue(out["link"].startswith("https://www.google.com/search?q="))
        self.assertTrue(out["link_search"])
        self.assertEqual(out["citation"], "")

    def test_ordinary_link_is_untouched(self):
        row = dict(self.ROW, review_link="https://doi.org/10.1093/mind/x")
        out = appmod.normalize(row, {"volume": "33", "page_start": "385", "page_end": "388",
                                     "issue": ""})
        self.assertEqual(out["link"], "https://doi.org/10.1093/mind/x")
        self.assertEqual(out["citation"], "")


class Lookup(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._orig = real_db.DB_PATH
        real_db.DB_PATH = os.path.join(self.tmp, "t.db")
        real_db.init_db()

    def tearDown(self):
        real_db.DB_PATH = self._orig
        shutil.rmtree(self.tmp)

    def test_no_staging_table_means_no_citations(self):
        self.assertEqual(real_db.citations_for_links([DB_LINK]), {})

    def test_finds_the_staged_record_by_link(self):
        c = sqlite3.connect(real_db.DB_PATH)
        pi_import.init_staging(c)
        c.execute("INSERT INTO pi_staging (an, volume, issue, page_start, page_end, "
                  "review_url_resolved) VALUES ('a1', '33', '2', '385', '388', ?)", (DB_LINK,))
        c.commit()
        indexed = [r[1] for r in c.execute("PRAGMA index_list(pi_staging)")]
        c.close()
        self.assertEqual(real_db.citations_for_links([DB_LINK, "https://doi.org/10.1/x", ""]),
                         {DB_LINK: {"volume": "33", "issue": "2", "page_start": "385",
                                    "page_end": "388"}})
        self.assertIn("idx_pi_review_url", indexed)


class Pages(unittest.TestCase):
    """Against the working database: no page may print a database link."""

    @classmethod
    def setUpClass(cls):
        c = sqlite3.connect(real_db.DB_PATH)
        cls.row = c.execute(
            "SELECT b.slug, r.book_title FROM reviews r "
            "JOIN books b ON b.book_key = r.book_key "
            "JOIN pi_staging s ON s.review_url_resolved = r.review_link "
            "WHERE r.review_link LIKE '%ebsco.com%' AND s.volume != '' AND s.page_start != '' "
            "LIMIT 1").fetchone()
        c.close()
        cls.client = appmod.app.test_client()

    def setUp(self):
        if not self.row:
            self.skipTest("no database-linked review in this database")

    def test_book_page_prints_the_citation_not_the_link(self):
        page = self.client.get("/book/" + self.row[0]).get_data(as_text=True)
        self.assertNotIn("ebsco.com", page)
        self.assertIn("vol. ", page)

    def test_api_row_carries_the_citation(self):
        data = self.client.get("/api/reviews", query_string={
            "title": self.row[1], "per_page": 250}).get_json()
        cited = [r for r in data["reviews"] if r.get("citation")]
        self.assertTrue(cited)
        for r in data["reviews"]:
            self.assertNotIn("ebsco.com", r["link"])
        self.assertEqual(cited[0]["link"], "")


if __name__ == "__main__":
    unittest.main()
