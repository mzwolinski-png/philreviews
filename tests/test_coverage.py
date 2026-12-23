"""Journal pages by year, and the search for gaps."""
import unittest
from contextlib import closing
from datetime import date

import app
import db
from scripts import build_books, coverage_gaps as gaps
from tests import catalog_fixture


def setUpModule():
    catalog_fixture.use_catalog()


class JournalPage(unittest.TestCase):
    def setUp(self):
        self.client = app.app.test_client()
        with closing(db._connect()) as c, c:
            c.execute("DELETE FROM reviews")
        n = 0
        for day, count, kind in (("1950-01-01", 1, "review"), ("1998-05-01", 60, "review"), ("2003-05-01", 2, "symposium"),
                                 ("", 1, "review")):
            for _ in range(count):
                n += 1
                db.insert_review(dict(book_title=f"Book number {n}", book_author_last_name="Writer", reviewer_last_name="Reader",
                                      publication_source="Q & A", publication_date=day, entry_type=kind,
                                      symposium_group="g" if kind == "symposium" else "", review_link=f"https://example.org/{n}"))
        db.insert_review(dict(book_title="No date at all", reviewer_last_name="Reader", publication_source="Dateless",
                              entry_type="review", review_link="https://example.org/d"))
        build_books.rebuild()
        db.invalidate_caches()

    def get(self, url, status=200):
        res = self.client.get(url)
        self.assertEqual(res.status_code, status, url)
        return res.get_data(as_text=True)

    def test_chart_and_counts(self):
        html = self.get("/journal/Q%20%26%20A")
        self.assertIn("62 reviews, 2 symposium contributions &middot; 1950–2003, mostly since 1998", html)
        self.assertEqual(html.count("data-label="), 54)
        self.assertIn('data-label="1998: 60 reviews"', html)
        self.assertIn('data-label="1999: nothing indexed"', html)
        self.assertIn("We have nothing for 51 of these 54 years.", html)
        self.assertIn("1 entry has no recorded date and is not in the chart.", html)
        self.assertNotIn("noindex", html)

    def test_years_filter_and_paging(self):
        html = self.get("/journal/Q%20%26%20A?from=1990&to=1999")
        self.assertIn("<strong>1990–1999</strong>: 60 entries", html)
        self.assertIn('href="?from=1990&amp;to=1999&amp;page=2"', html)
        self.assertIn("noindex", html)
        self.assertNotIn("Book number 1<", html)
        self.assertIn("Nothing indexed for these years.", self.get("/journal/Q%20%26%20A?from=1960&to=1969"))
        self.assertIn("<strong>1950</strong>: 1 entry ", self.get("/journal/Q%20%26%20A?from=1950&to=1950"))
        for odd in ("?from=x", "?from=-5", "?to=99999", "?page=0"):
            self.get("/journal/Q%20%26%20A" + odd)

    def test_no_dates(self):
        html = self.get("/journal/Dateless")
        self.assertIn("1 review &middot; dates not recorded", html)
        self.assertNotIn('<div class="coverage-plot', html)
        self.assertNotIn("0–0", html)
        self.get("/journal/Nothing", 404)


class Gaps(unittest.TestCase):
    def test_holes(self):
        steady = {y: 20 for y in range(1980, 2010)}
        self.assertEqual(gaps.holes(steady), [])
        self.assertEqual(gaps.holes({y: n for y, n in steady.items() if not 1995 <= y <= 1998}), [(1995, 1998, 20, 0)])
        self.assertEqual(gaps.holes({y: n for y, n in steady.items() if y < 1995}), [])   # it stopped; no hole
        self.assertEqual(gaps.holes({y: 3 for y in range(1980, 2010) if y != 1990}), [])  # too few to say

    def test_drop(self):
        years = {y: 30 for y in range(2015, 2026)}
        self.assertEqual(gaps.drop({**years, 2026: 4}, date(2026, 12, 1)), (2026, 30, 4))
        self.assertIsNone(gaps.drop({**years, 2026: 4}, date(2026, 3, 1)))   # the year is young: judge the last one
        self.assertIsNone(gaps.drop({**years, 2026: 20}, date(2026, 12, 1)))

    def test_a_blank_shared_by_many_is_one_finding(self):
        found = [(f"J{i}", 1995, 1998, 20, 0) for i in range(12)] + [("K", 1950, 1952, 9, 0)]
        (first, last, sources), = gaps.shared(found)
        self.assertEqual((first, last, len(sources)), (1995, 1998, 12))

    def test_settled_findings_stay_settled(self):
        day = date(2026, 12, 1)
        one = [("Mind", "hole", "1995-1998", 80, "x"), ("Ethics", "missed", "2026-12", 4, "y")]
        self.assertTrue(all(g["new"] for g in gaps.record(one, day)))
        gaps.settle("Mind", "hole", "1995-1998", "checked")
        gaps.settle("Ethics", "missed", "2026-12", "articles")
        self.assertEqual(gaps.record([one[0], ("Ethics", "missed", "2027-01", 5, "z")], date(2027, 1, 5)), [])
        self.assertEqual(gaps.lines([]), [])
