"""Check link classification in the actual server-rendered catalogue pages."""
import unittest
from pathlib import Path

from bs4 import BeautifulSoup

import app
import db
from scripts import build_books
from tests import catalog_fixture


def setUpModule():
    catalog_fixture.use_catalog()
    for title, url in [("Open Work", "https://example.org/open"),
                       ("Find Work", "https://research.ebsco.com/plink/missing")]:
        db.insert_review(dict(book_title=title, book_author_last_name="Writer",
                              reviewer_first_name="Dana", reviewer_last_name="Ross",
                              publication_source="Mind", publication_date="2005-01-01",
                              subfield_primary="ethics", entry_type="review",
                              access_type="Open", review_link=url))
    build_books.rebuild()
    db.invalidate_caches()


class Clicks(unittest.TestCase):
    def page(self, url, source):
        res = app.app.test_client().get(url)
        self.assertEqual(res.status_code, 200, url)
        page = BeautifulSoup(res.data, "html.parser")
        self.assertEqual([s.get("data-source") for s in page.select('script[src^="/static/clicks.js"]')],
                         [source], url)
        self.assertFalse(page.select('a[data-pr-link][href^="/"]'))
        return page

    def test_review_and_fallback(self):
        for url, source in [("/", "results"), ("/journal/Mind", "journal"),
                            ("/subfield/ethics", "subfield"), ("/discover", "discover"),
                            ("/reviewer/dana-ross", "reviewer")]:
            with self.subTest(url=url):
                page = self.page(url, source)
                self.assertTrue(page.select_one('a[data-pr-link="review"][href="https://example.org/open"]'))
                self.assertTrue(page.select_one('a[data-pr-link="lookup"][href^="https://www.google.com/search?"]'))
                self.assertNotIn("ebsco.com", str(page))

    def test_book_links_and_peers(self):
        page = self.page("/book/open-work-writer", "book")
        self.assertTrue(page.select_one('a[data-pr-link="review"]'))
        page = self.page("/book/find-work-writer", "book")
        self.assertTrue(page.select_one('a[data-pr-link="lookup"]'))
        slug = db.get_books_for_sitemap(min_reviews=3, limit=1)[0]["slug"]
        page = self.page("/book/" + slug, "book")
        self.assertEqual(len(page.select('a[data-pr-link="symposium"]')), 3)
        self.assertFalse(page.select('a[data-pr-link="review"]'))

    def test_navigation_only(self):
        for url, source in [("/search?q=Rawls", "search"), ("/symposia", "symposia")]:
            page = self.page(url, source)
            self.assertFalse(page.select("a[data-pr-link]"))

    def test_stored_search_and_doi(self):
        search = app.normalize({"review_link": "https://www.google.com/search?client=x&q=title"})
        self.assertEqual(app.review_link_kind(search), "lookup")
        self.assertEqual(app.review_link_kind(app.normalize({"doi": "10.0000/test"})), "review")

    def test_tracker_ships_with_web_app(self):
        root = Path(__file__).resolve().parents[1]
        self.assertIn("!static/clicks.js", (root / ".dockerignore").read_text().splitlines())
        with app.app.test_client().get("/static/clicks.js") as response:
            self.assertEqual(response.status_code, 200)
