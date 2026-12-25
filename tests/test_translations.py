"""Translations of one book share a page; each review still says which it covers."""
from contextlib import closing
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import app
import db
from scripts import build_books, similar_titles
from tests.catalog_fixture import use_catalog

WORK = {"works": [{"editions": [
    {"title": "The Score: How to Stop", "author": "Nguyen", "language": "en"},
    {"title": "Der Score. Wie wir aufhören", "author": "Nguyen", "language": "de"}]}], "separate": []}
NONE = {"works": [], "separate": []}


def setUpModule():
    use_catalog()
    for title, journal, language, access in (
            ("The Score: How to Stop", "Mind", "en", "Open"),
            ("The Score: How to Stop", "Ethics", "en", ""),
            ("Der Score. Wie wir aufhören", "Ethics", "en", ""),
            ("Der Score. Wie wir aufhören", "Philosophische Rundschau", "de", "")):
        db.insert_review(dict(
            book_title=title, book_author_first_name="C. Thi", book_author_last_name="Nguyen",
            reviewer_last_name="Reader", publication_source=journal, publication_date="2026-05-01",
            review_link=f"https://example.org/{journal}/{title[:5]}", access_type=access, entry_type="review"))


class Translations(unittest.TestCase):
    def build(self, content):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "t.json"
            path.write_text(json.dumps(content), encoding="utf-8")
            with patch.object(build_books, "TRANSLATIONS", str(path)):
                stats = build_books.rebuild()
        db.close_read_conn()
        return stats

    def slugs(self):
        with closing(db._connect()) as conn:
            return dict(conn.execute("SELECT title, slug FROM books WHERE author_last='Nguyen'"))

    def setUp(self):
        self.build(NONE)
        self.before = self.slugs()
        self.build(WORK)
        self.c = app.app.test_client()
        self.en, self.de = self.before["The Score: How to Stop"], self.before["Der Score. Wie wir aufhören"]

    def test_one_page_under_the_first_title(self):
        self.assertEqual(self.slugs(), {"The Score: How to Stop": self.en})
        self.assertEqual(len(db.get_book(self.en)["reviews"]), 4)

    def test_page_names_the_edition_not_the_language_of_the_review(self):
        html = self.c.get(f"/book/{self.en}").get_data(as_text=True)
        self.assertIn("Also published as <em>Der Score. Wie wir aufhören</em> (German)", html)
        self.assertEqual(html.count("Reviews the German edition"), 2)   # one of them is in English
        self.assertEqual(html.count('<tr data-access="" data-language="de"'), 2)
        for label in ("All editions (4)", "English (2)", "German (2)"):
            self.assertIn(label, html)

    def test_old_address_opens_on_its_edition(self):
        r = self.c.get(f"/book/{self.de}")
        self.assertEqual((r.status_code, r.headers["Location"]), (301, f"/book/{self.en}#edition-de"))

    def test_the_sitemap_says_when_a_page_last_changed(self):
        day = lambda: self.c.get("/sitemap-books-1.xml").get_data(as_text=True).split(f"/book/{self.en}</loc>")[1].split("<changefreq>")[0]
        with closing(db._connect()) as conn, conn:
            conn.execute("UPDATE reviews SET created_at='2026-01-02 03:04:05' WHERE book_author_last_name='Nguyen'")
        self.build(NONE)
        self.assertEqual(day(), "<lastmod>2026-01-02</lastmod>")
        self.build({"works": [{**WORK["works"][0], "decided": "2026-02-03"}], "separate": []})
        self.assertEqual(day(), "<lastmod>2026-02-03</lastmod>")

    def test_a_journal_counts_once_for_the_work(self):
        books = [b for b in db.most_reviewed("2026-01-01", "2026-12-31") if b["author_last"] == "Nguyen"]
        self.assertEqual([(b["title"], b["outlets"]) for b in books], [("The Score: How to Stop", 3)])

    def test_language_filter_is_about_the_review(self):
        books = db.most_reviewed("2026-01-01", "2026-12-31", language="de")
        self.assertEqual(books, [])   # a single German journal
        self.assertEqual(db.search_reviews(q="score", languages=["en"])["total"], 3)

    def test_either_title_finds_the_work(self):
        for q in ("Der Score", "The Score"):
            data = self.c.get("/api/reviews", query_string=dict(q=q, sort="relevance", group="book")).get_json()
            self.assertEqual({r["work_slug"] for r in data["reviews"]}, {self.en})
        rows = self.c.get("/api/reviews", query_string=dict(q="Der Score")).get_json()["reviews"]
        self.assertEqual({(r["title"], r["translation_of"]) for r in rows},
                         {("Der Score. Wie wir aufhören", "The Score: How to Stop")})

    def test_separating_them_gives_each_its_address_back(self):
        self.build(WORK)          # a second rebuild must not forget it
        self.build(NONE)
        self.assertEqual(self.slugs(), self.before)
        self.assertIsNone(db.get_book_redirect(self.de))
        self.assertEqual(self.c.get(f"/book/{self.de}").status_code, 200)

    def test_an_absent_first_edition_changes_nothing(self):
        work = json.loads(json.dumps(WORK))
        work["works"][0]["editions"].insert(0, {"title": "Not Here", "author": "Nguyen", "language": "fr"})
        self.build(work)
        self.assertEqual(self.slugs(), {"The Score: How to Stop": self.en})

    def test_joined_editions_are_not_offered_as_misspellings(self):
        self.assertFalse([x for x in similar_titles.find() if "Score" in x[1]])

    def test_ordinary_pages_are_unchanged(self):
        html = self.c.get("/book/a-theory-of-justice-rawls").get_data(as_text=True)
        self.assertNotIn("Also published as", html)
        self.assertNotIn('id="edition-filter"', html)


class TheList(unittest.TestCase):
    def test_every_language_has_a_name_and_no_title_is_in_two_works(self):
        for work in build_books.load_translations():   # raises on a repeated title
            self.assertGreater(len(work), 1)
            self.assertLessEqual(set(work.values()), set(app.EDITION_LANGUAGES))

    def test_nothing_ruled_separate_is_joined(self):
        listed = json.loads(Path(build_books.TRANSLATIONS).read_text(encoding="utf-8"))
        key = lambda e: build_books.book_key(e["title"], e["author"])
        works = [set(w) for w in build_books.load_translations()]
        for ruling in listed["separate"]:
            keys = {key(e) for e in ruling["editions"]}
            self.assertFalse([w for w in works if len(w & keys) > 1], ruling["reason"])


if __name__ == "__main__":
    unittest.main()
