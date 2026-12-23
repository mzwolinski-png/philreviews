"""The Discover page and the RSS feeds."""
import unittest
import unittest.mock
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


class Symposia(unittest.TestCase):
    def setUp(self):
        self.client = app.app.test_client()
        with closing(db._connect()) as c, c:
            c.execute("DELETE FROM reviews")
        for title, last, journal, day, sub, who in (
                ("Fair Play", "Rowe", "Ethics", "2019-03-01", "ethics", ("Ann Peláez", "Bo Li", "Rowe")),
                ("Old Law", "Hart", "Mind & Co", "1998-01-01", "legal", ("Cy Dow", "Di Eng")),
                ("Undated", "Nix", "Syndicate", "", "political", ("Ed Fox", "Flo Gee")),
                ("Alone", "Solo", "Ethics", "2020-01-01", "ethics", ("Gus Hay",))):
            for w in who:
                first, _, surname = w.rpartition(" ")
                db.insert_review(dict(
                    book_title=title + (" [Author's Reply]" if w == last else ""), book_author_last_name=last,
                    reviewer_first_name=first, reviewer_last_name=surname, publication_source=journal,
                    publication_date=day, entry_type="symposium", symposium_group=f"{journal}|{title}",
                    subfield_primary=sub, review_link=f"https://example.org/{title}/{w}"))
        build_books.rebuild()
        db.invalidate_caches()

    def titles(self, query=""):
        res = self.client.get("/symposia" + query)
        self.assertEqual(res.status_code, 200)
        html = res.get_data(as_text=True)
        return [t for t in ("Fair Play", "Old Law", "Undated", "Alone") if f">{t}</a>" in html], html

    def test_lists_and_filters(self):
        found, html = self.titles()
        self.assertEqual(found, ["Fair Play", "Old Law", "Undated"])   # one piece is no symposium
        self.assertLess(html.index(">Old Law<"), html.index(">Undated<"))
        self.assertIn("With Ann Peláez, Bo Li<", html)
        self.assertIn("3 contributions &middot; author&rsquo;s reply", html)
        self.assertNotIn("noindex", html)
        for query, want in (("?journal=Mind+%26+Co", ["Old Law"]), ("?subfield=ethics", ["Fair Play"]),
                            ("?from=2010", ["Fair Play"]), ("?to=2000", ["Old Law"]), ("?from=x&to=", None),
                            ("?q=pelaez", ["Fair Play"]), ("?q=hart&subfield=ethics", []), ("?page=99", None)):
            got, page = self.titles(query)
            self.assertEqual(got, found if want is None else want, query)
            self.assertEqual("noindex" in page, want is not None, query)
        self.assertEqual(self.client.get("/symposia?subfield=nope").status_code, 404)

    def test_pages_keep_the_filters(self):
        with unittest.mock.patch.object(app, "SYMPOSIA_PER_PAGE", 1):
            html = self.titles("?q=o&from=1990")[1]
        self.assertIn('href="/symposia?q=o&amp;from=1990&amp;page=2"', html)

    def test_linked_from_journal_and_subfield(self):
        self.assertIn('href="/symposia?journal=Ethics">1 book symposium</a>', self.client.get("/journal/Ethics").get_data(as_text=True))
        self.assertIn('href="/symposia?subfield=legal">1 book symposium</a>', self.client.get("/subfield/legal").get_data(as_text=True))
        self.assertIn("/symposia</loc>", self.client.get("/sitemap-pages.xml").get_data(as_text=True))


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
