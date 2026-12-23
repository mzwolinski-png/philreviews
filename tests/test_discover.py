"""The Discover page and the RSS feeds."""
import unittest
import xml.etree.ElementTree as ET
from contextlib import closing
from datetime import date, timedelta

import app
import db
from scripts import build_books
from tests import catalog_fixture


def setUpModule():
    catalog_fixture.use_catalog()


def ago(days):
    return (date.today() - timedelta(days=days)).isoformat()


class Discover(unittest.TestCase):
    def add(self, title, journal, day, last="Nguyen", n=0, **extra):
        db.insert_review(dict(dict(book_title=title, book_author_last_name=last, reviewer_last_name="Reader",
                              publication_source=journal, publication_date=day, entry_type="review",
                              subfield_primary="ethics", review_link=f"https://example.org/{title}/{journal}/{n}"),
                              **extra))

    def setUp(self):
        self.client = app.app.test_client()
        with closing(db._connect()) as c, c:
            c.execute("DELETE FROM reviews WHERE publication_date > '2010'")
        for i, journal in enumerate(("Mind", "Ethics", "Noûs")):
            self.add("The Score", journal, ago(30 + i))
        for i in range(5):   # one journal's symposium is one journal
            self.add("Crowded", "Mind", ago(20), last="Many", n=i, entry_type="symposium", symposium_group="Mind|crowd")
        self.add("Crowded", "Ethics", ago(20), last="Many")
        self.add("Old News", "Mind", ago(800), last="Past")
        self.add("Old News", "Ethics", ago(801), last="Past")
        self.add("Not Yet", "Mind", ago(-40), last="Soon")
        self.add("Not Yet", "Ethics", ago(-41), last="Soon")
        self.add("Laws & <Orders>\x0b", "Philosophy & Rhetoric", ago(3), last="Odd", subfield_primary="legal", access_type="open")
        build_books.rebuild()

    def feed(self, url):
        res = self.client.get(url)
        self.assertEqual(res.status_code, 200, url)
        self.assertIn("application/rss+xml", res.headers["Content-Type"])
        return ET.fromstring(res.data).findall("channel/item")

    def test_ranked_by_journals_within_the_year(self):
        until = date.today().isoformat()
        rows = db.most_reviewed(ago(365), until)
        self.assertEqual([(r["title"], r["outlets"]) for r in rows], [("The Score", 3), ("Crowded", 2)])
        self.assertEqual(db.most_reviewed(ago(365), until, "legal"), [])
        # One of three reviews filed elsewhere neither moves the book nor lowers its count.
        with closing(db._connect()) as c, c:
            c.execute("UPDATE reviews SET subfield_primary='aesthetics' WHERE book_title='The Score' AND publication_source='Mind'")
            c.execute("UPDATE reviews SET language='de' WHERE book_title='The Score' AND publication_source='Ethics'")
        db.invalidate_caches()
        self.assertEqual(db.most_reviewed(ago(365), until, "ethics")[0]["outlets"], 3)
        self.assertEqual(db.most_reviewed(ago(365), until, "aesthetics"), [])
        self.assertEqual(db.most_reviewed(ago(365), until, language="de"), [])

    def test_page(self):
        html = self.client.get("/discover").get_data(as_text=True)
        self.assertLess(html.index("The Score"), html.index("Crowded"))
        self.assertIn("#symposium-mind-crowd", html)
        self.assertIn("Laws &amp; &lt;Orders&gt;", html)
        for hidden in ("Old News", "Not Yet"):
            self.assertNotIn(hidden, html)
        legal = self.client.get("/discover?subfield=legal").get_data(as_text=True)
        self.assertNotIn("The Score", legal)
        self.assertEqual(self.client.get("/discover?subfield=nope").status_code, 404)

    def test_feeds_parse_and_leave_out_old_reviews(self):
        titles = [i.findtext("title") for i in self.feed("/feed.xml")]
        self.assertIn("Laws & <Orders>, by Odd", titles)
        self.assertIn("Not Yet, by Soon", titles)
        self.assertFalse([t for t in titles if "Old News" in t])
        guids = [i.findtext("guid") for i in self.feed("/feed.xml")]
        self.assertEqual(len(guids), len(set(guids)))
        self.assertEqual([i.findtext("title") for i in self.feed("/feed/journal/Philosophy%20%26%20Rhetoric.xml")],
                         ["Laws & <Orders>, by Odd"])
        self.assertEqual(len(self.feed("/feed/subfield/legal.xml")), 1)
        symposium = self.feed("/feed/symposia.xml")[0]
        self.assertIn("5 contributions", symposium.findtext("description"))
        for bad in ("/feed/journal/None.xml", "/feed/subfield/none.xml"):
            self.assertEqual(self.client.get(bad).status_code, 404)

    def test_feeds_never_print_a_database_link(self):
        self.add("Hidden", "Mind", ago(2), review_link="https://research.ebsco.com/plink/abc")
        build_books.rebuild()
        self.assertNotIn("ebsco", self.client.get("/feed.xml").get_data(as_text=True))

    def test_pages_point_to_their_feeds(self):
        self.assertIn("/feed/journal/Mind.xml", self.client.get("/journal/Mind").get_data(as_text=True))
        self.assertIn("/feed/subfield/ethics.xml", self.client.get("/subfield/ethics").get_data(as_text=True))


if __name__ == "__main__":
    unittest.main()
