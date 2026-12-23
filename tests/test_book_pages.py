"""Book pages, server-rendered search, and the sitemap index.

These exist because 227k reviews were unreachable by search engines: the only
indexable URLs were the homepage, 1,503 journal pages and 15 subfields.
The book page — not a per-review page — is the unit, since we hold no review
text and 227k one-line pages would read as thin content.
"""
import json
import os
import re
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import app as appmod
import build_books


from tests.catalog_fixture import use_catalog as setUpModule


class BookKeyIdentity(unittest.TestCase):
    """Identity must never merge two different books."""

    def test_same_book_same_key(self):
        self.assertEqual(
            build_books.book_key("The Right to Sex", "Srinivasan"),
            build_books.book_key("the  right to   sex!", "srinivasan"))

    def test_accents_and_punctuation_fold(self):
        self.assertEqual(build_books.book_key("Être et Néant", "Sartre"),
                         build_books.book_key("Etre et Neant", "Sartre"))

    def test_different_authors_never_merge(self):
        self.assertNotEqual(build_books.book_key("Ethics", "Aristotle"),
                            build_books.book_key("Ethics", "Spinoza"))

    def test_subtitles_are_not_dropped(self):
        # dropping them would merge Volume 1 with Volume 2
        self.assertNotEqual(
            build_books.book_key("Collected Papers: Volume 1", "Quine"),
            build_books.book_key("Collected Papers: Volume 2", "Quine"))

    def test_ampersand_is_and(self):
        # 2026-10-25: two reviews of Finlay's The Philosophy of Force were split
        self.assertEqual(
            build_books.book_key("Violence, Domination, & the Ethics of War", "Finlay"),
            build_books.book_key("Violence, Domination, and the Ethics of War", "Finlay"))

    def test_empty_title_has_no_key(self):
        self.assertIsNone(build_books.book_key("", "Rawls"))


class SlugGeneration(unittest.TestCase):
    def test_slug_is_url_safe_and_readable(self):
        slug = build_books.make_slug("The Right to Sex: Feminism!", "Srinivasan", set())
        self.assertRegex(slug, r"^[a-z0-9-]+$")
        self.assertIn("right-to-sex", slug)
        self.assertTrue(slug.endswith("srinivasan"))

    def test_collisions_get_a_suffix(self):
        taken = set()
        a = build_books.make_slug("Ethics", "Smith", taken)
        b = build_books.make_slug("Ethics", "Smith", taken)
        self.assertNotEqual(a, b)

    def test_untitled_never_produces_an_empty_slug(self):
        self.assertTrue(build_books.make_slug("!!!", "", set()))


class BookPage(unittest.TestCase):
    def setUp(self):
        appmod.app.config["TESTING"] = True
        self.c = appmod.app.test_client()
        appmod._rate_limiter._hits.clear()

    def _a_multi_review_book(self):
        import db
        rows = db.get_books_for_sitemap(min_reviews=3, limit=1)
        return rows[0]["slug"] if rows else None

    def test_renders_and_lists_every_review(self):
        import db
        slug = self._a_multi_review_book()
        self.assertIsNotNone(slug, "no multi-review book in the database")
        data = db.get_book(slug)
        html = self.c.get(f"/book/{slug}").get_data(as_text=True)
        self.assertEqual(len(data["reviews"]), data["book"]["review_count"])
        self.assertEqual(html.count("<tr data-access="), data["book"]["review_count"])

    def test_unknown_slug_is_404(self):
        self.assertEqual(self.c.get("/book/no-such-book-at-all").status_code, 404)

    def test_structured_data_is_a_book_with_articles_about_it(self):
        slug = self._a_multi_review_book()
        html = self.c.get(f"/book/{slug}").get_data(as_text=True)
        blob = re.search(r'application/ld\+json">(.*?)</script>', html, re.S).group(1)
        d = json.loads(blob)                      # must be valid JSON
        self.assertEqual(d["@type"], "Book")
        self.assertTrue(d["url"].startswith("https://philreviews.org/book/"))
        # No Review nodes: Google treats them as rating snippets and flags the page
        self.assertNotIn("review", d)
        self.assertNotIn('"@type": "Review"', blob)
        self.assertNotIn("itemReviewed", blob)
        self.assertTrue(all(r["@type"] == "Article" for r in d["subjectOf"]))

    def test_page_is_canonical_and_self_referencing(self):
        slug = self._a_multi_review_book()
        html = self.c.get(f"/book/{slug}").get_data(as_text=True)
        self.assertIn(f'rel="canonical" href="https://philreviews.org/book/{slug}"', html)


class ConcurrentReads(unittest.TestCase):
    """Search Console, 2026-10-15: 5xx on book pages. gunicorn runs two threads
    and they shared one sqlite3 connection; overlapping queries failed."""

    def test_threads_reading_at_once_never_fail(self):
        import threading
        import db
        slugs = [r["slug"] for r in db.get_books_for_sitemap(min_reviews=2, limit=40)]
        errors = []

        def work():
            try:
                for _ in range(5):
                    for slug in slugs:
                        if db.get_book(slug) is None:
                            errors.append(slug)
            except Exception as e:          # noqa: BLE001 — any failure counts
                errors.append(repr(e))

        threads = [threading.Thread(target=work) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])


class SearchPage(unittest.TestCase):
    def setUp(self):
        appmod.app.config["TESTING"] = True
        self.c = appmod.app.test_client()
        appmod._rate_limiter._hits.clear()

    def test_query_renders_results_server_side(self):
        html = self.c.get("/search?q=rawls").get_data(as_text=True)
        self.assertIn("<table", html)
        self.assertIn("rawls", html.lower())

    def test_results_link_to_book_pages(self):
        html = self.c.get("/search?q=rawls").get_data(as_text=True)
        self.assertGreater(len(re.findall(r'href="/book/', html)), 0)

    def test_empty_query_redirects_home(self):
        self.assertEqual(self.c.get("/search").status_code, 302)

    def test_no_results_is_a_200_not_an_error(self):
        r = self.c.get("/search?q=zzzzznotathing")
        self.assertEqual(r.status_code, 200)
        self.assertIn("No reviews match", r.get_data(as_text=True))

    def test_results_are_not_for_indexing(self):
        # duplicates of book pages in Google's eyes (Search Console, 2026-10-26)
        html = self.c.get("/search?q=kant").get_data(as_text=True)
        self.assertIn('name="robots" content="noindex, follow"', html)

    def test_canonical_includes_the_query(self):
        html = self.c.get("/search?q=kant").get_data(as_text=True)
        self.assertIn('rel="canonical" href="https://philreviews.org/search?q=kant"', html)


class Sitemap(unittest.TestCase):
    def setUp(self):
        appmod.app.config["TESTING"] = True
        self.c = appmod.app.test_client()

    def test_root_is_an_index_of_sitemaps(self):
        xml = self.c.get("/sitemap.xml").get_data(as_text=True)
        self.assertIn("<sitemapindex", xml)
        self.assertIn("/sitemap-pages.xml", xml)
        self.assertIn("/sitemap-books-1.xml", xml)

    def test_book_sitemap_respects_the_50k_limit(self):
        xml = self.c.get("/sitemap-books-1.xml").get_data(as_text=True)
        self.assertLessEqual(xml.count("<url>"), 50000)
        self.assertIn("/book/", xml)

    def test_pages_sitemap_still_lists_journals(self):
        xml = self.c.get("/sitemap-pages.xml").get_data(as_text=True)
        self.assertIn("/journal/", xml)
        self.assertIn("/subfield/", xml)

    def test_part_past_the_end_is_404(self):
        self.assertEqual(self.c.get("/sitemap-books-9999.xml").status_code, 404)

    def test_search_action_points_at_a_crawlable_url(self):
        html = self.c.get("/").get_data(as_text=True)
        self.assertIn("philreviews.org/search?q={search_term_string}", html)
        self.assertNotIn("#q={search_term_string}", html)


class BookPageReach(unittest.TestCase):
    """Search Console, 2026-10-11: no book page indexed three weeks after launch.

    Nothing linked to them from the pages Google already ranks, and four in
    five were a single review restated. A book page is now linked, listed and
    indexable only when the book has at least two reviews.
    """
    def setUp(self):
        import db
        self.db = db
        appmod.app.config["TESTING"] = True
        self.c = appmod.app.test_client()
        if hasattr(appmod, "_rate_limiter"):
            appmod._rate_limiter._hits.clear()

    def test_listings_link_to_book_pages(self):
        for url in ("/journal/Ethics", "/subfield/ethics"):
            html = self.c.get(url).get_data(as_text=True)
            m = re.search(r'class="book-count" href="/book/[^"]+"[^>]*>(\d+) (?:reviews|symposium contributions)<', html)
            self.assertTrue(m, url)
            self.assertGreaterEqual(int(m.group(1)), 2)

    def test_the_title_still_goes_to_the_review(self):
        html = self.c.get("/journal/Ethics").get_data(as_text=True)
        self.assertIn('<td><a href="https://doi.org/', html)

    def test_api_rows_carry_the_book_link(self):
        rows = self.c.get("/api/reviews?per_page=50").get_json()["reviews"]
        self.assertTrue(all("book_slug" in r and "book_reviews" in r for r in rows))
        for r in rows:
            if r["book_slug"]:
                self.assertGreaterEqual(r["book_reviews"], 2)

    def test_sitemap_lists_only_books_with_several_reviews(self):
        listed = self.c.get("/sitemap-books-1.xml").get_data(as_text=True).count("<loc>")
        self.assertEqual(listed, min(self.db.count_books(min_reviews=2), 45000))
        self.assertLess(listed, self.db.count_books(min_reviews=1))

    def test_single_review_book_pages_are_not_for_indexing(self):
        offset = self.db.count_books(min_reviews=2)
        single = self.db.get_books_for_sitemap(min_reviews=1, limit=1, offset=offset)[0]
        self.assertEqual(single["review_count"], 1)
        html = self.c.get("/book/" + single["slug"]).get_data(as_text=True)
        self.assertIn('name="robots" content="noindex, follow"', html)

    def test_multi_review_book_pages_are_indexable(self):
        many = self.db.get_books_for_sitemap(min_reviews=3, limit=1)[0]
        html = self.c.get("/book/" + many["slug"]).get_data(as_text=True)
        self.assertNotIn("noindex", html)


class FreshConnectionFirstRequest(unittest.TestCase):
    """2026-10-22: a new worker's first request was /journal/…; dict(row) failed
    because row_factory was only ever set by other queries."""

    def test_journal_and_subfield_work_on_a_new_connection(self):
        import threading
        import db
        results = []

        def first_request():
            try:
                results.append(db.get_journal_reviews("Ethics") is not None)
                results.append(db.get_subfield_reviews("ethics") is not None)
            except Exception as e:          # noqa: BLE001
                results.append(repr(e))

        t = threading.Thread(target=first_request)   # new thread, new connection
        t.start()
        t.join()
        self.assertEqual(results, [True, True])


class SyncedFileIsPickedUp(unittest.TestCase):
    """A sync renames a new reviews.db into place; the running app must notice
    without a restart."""

    def test_replaced_file_drops_caches_and_connections(self):
        import db
        db._check_db_replaced()
        gen = db._read_generation
        db._get_total_count()
        self.assertIsNotNone(db._count_cache["total"])
        real = db._db_file_id
        try:
            db._db_file_id = (real[0] + 1, real[1])   # as if renamed over
            db._check_db_replaced()
            self.assertEqual(db._read_generation, gen + 1)
            self.assertIsNone(db._count_cache["total"])
            self.assertEqual(db._db_file_id, real)
            db._check_db_replaced()                     # same file: no churn
            self.assertEqual(db._read_generation, gen + 1)
        finally:
            db._db_file_id = real


class ImportHoldsNoConnection(unittest.TestCase):
    """gunicorn --preload imports the app in the master, then forks; a read
    connection left open there pinned the replaced file after every sync."""

    def test_import_thread_has_no_open_read_connection(self):
        import subprocess
        out = subprocess.run(
            [sys.executable, "-c",
             "import sys; sys.path.insert(0, %r); import app, db; "
             "print(getattr(db._read_local, 'conn', None) is None)" % ROOT],
            capture_output=True, text=True, cwd=ROOT)
        self.assertEqual(out.stdout.strip().splitlines()[-1], "True")


class MergedBookRedirects(unittest.TestCase):
    def setUp(self):
        appmod.app.config["TESTING"] = True
        self.c = appmod.app.test_client()
        appmod._rate_limiter._hits.clear()

    def test_merged_away_slug_is_a_301_to_the_book(self):
        import db
        row = db._get_read_conn().execute(
            "SELECT old_slug, new_slug FROM book_slug_redirects LIMIT 1").fetchone()
        self.assertIsNotNone(row)
        r = self.c.get(f"/book/{row[0]}")
        self.assertEqual(r.status_code, 301)
        self.assertTrue(r.headers["Location"].endswith(f"/book/{row[1]}"))
        self.assertEqual(self.c.get(f"/book/{row[1]}").status_code, 200)
