"""Behavioral checks on an isolated catalog, with no Fly or email calls."""
from contextlib import closing
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import app
import db
from scripts import audit_attributions, build_books, send_follow_alerts as alerts


class SearchAccuracy(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        for patch in (mock.patch.multiple(db, DB_PATH=str(root / "reviews.db"),
                                          SUBSCRIBERS_DB_PATH=str(root / "subscriptions.db")),
                      mock.patch.object(app._rate_limiter, "allow", return_value=True)):
            patch.start()
            self.addCleanup(patch.stop)
        self.addCleanup(db.invalidate_caches)
        self.addCleanup(db.close_read_conn)
        db.invalidate_caches()
        db.init_db()
        self.client = app.app.test_client()
        self.n = 0

    def add(self, title="Justice", first="Alex", last="Jones", journal="Mind", **fields):
        self.n += 1
        fields.setdefault("review_link", f"https://example.org/{self.n}")
        fields.setdefault("publication_date", "1986-09-00")
        fields.setdefault("entry_type", "review")
        db.insert_review(dict(book_title=title, book_author_first_name=first,
                              book_author_last_name=last, publication_source=journal, **fields))

    def api(self, **params):
        response = self.client.get("/api/reviews", query_string=params)
        self.assertEqual(response.status_code, 200)
        return response.json

    def test_exact_journals_and_exclusion(self):
        target = "Ethics, Place and Environment"
        for name in ("Ethics", target, "Mind"):
            self.add(journal=name)
        build_books.rebuild()
        ids = {j["name"]: j["id"] for j in self.client.get("/api/metadata").json["journals"]}
        for data in (self.api(j=ids[target]), self.api(journals=target)):
            self.assertEqual([r["journal"] for r in data["reviews"]], [target])
        post = self.client.post("/api/reviews", data={"j": [ids[target], ids["Ethics"]]})
        for data in (post.json, self.api(omit=ids["Mind"]), self.api(journals=target + ",Ethics")):
            self.assertCountEqual([r["journal"] for r in data["reviews"]], [target, "Ethics"])
        self.assertEqual(self.api(journals="Ethics, Missing")["total"], 0)
        self.assertEqual(self.api(omit="unknown")["total"], 0)
        for field in ("j", "language", "subfield", "type"):
            self.assertEqual(self.api(**{field: "-"})["total"], 0)

    def test_counts_and_categories(self):
        self.add(entry_type="", access_type="Paywalled", subfield_secondary="political")
        self.add(entry_type="review_essay", access_type="Subscription",
                 subfield_primary="political", subfield_secondary="political")
        self.add(entry_type="symposium", access_type="open")
        build_books.rebuild()
        self.assertEqual(db.get_metadata()["subfields"], [{"code": "political", "count": 2}])
        self.assertEqual(db.get_subfield_reviews("political")["total"], 2)
        rows = self.api(type="review", access="restricted")["reviews"]
        self.assertEqual([(r["type"], r["access"]) for r in rows], [("review", "Restricted")] * 2)
        self.assertEqual(self.api(access="open")["total"], 1)

    def test_each_symposium_row_gets_the_other_two(self):
        for _ in range(3):
            self.add(entry_type="symposium", symposium_group="session")
        build_books.rebuild()
        rows = self.api(type="symposium")["reviews"]
        self.assertEqual(len(rows), 3)
        for row in rows:
            self.assertCountEqual([p["id"] for p in row["peers"]],
                                  [r["id"] for r in rows if r["id"] != row["id"]])

    def test_singleton_navigation_dates_and_citation(self):
        link = "https://example.ebsco.com/item"
        self.add(review_link=link, subfield_primary="political")
        build_books.rebuild()
        with mock.patch.object(db, "citations_for_links", return_value={link: {"volume": "9"}}):
            row = self.api()["reviews"][0]
            self.assertEqual((row["date"], row["date_label"]), ("1986-09-00", "September 1986"))
            self.assertIsNone(row["book_slug"])
            url = "/book/" + row["work_slug"]
            for path in ("/journal/Mind", "/subfield/political", "/search?q=Justice", "/"):
                page = self.client.get(path).get_data(as_text=True)
                self.assertIn("vol. 9 (1986)", page)
                self.assertIn(url, page)
                self.assertNotIn("ebsco.com", page)
            book = self.client.get(url).get_data(as_text=True)
            self.assertIn("noindex", book)
            self.assertNotIn("datePublished", book)
            self.assertNotIn("1986-09-00", book)
        self.assertEqual(app.publication_date("1986-09"), ("September 1986", None))
        self.assertEqual(app.publication_date("1986-02-29")[1], None)
        self.assertEqual(app.publication_date("9999-01-01"), ("9999-01-01 (future issue)", "9999-01-01"))

    def test_recent_order_and_pagination(self):
        for i in range(102):
            self.add(publication_date=str(2000 - i))
        build_books.rebuild()
        self.assertEqual(self.api()["reviews"][0]["id"], 1)
        data = self.api(sort="added", page=2, per_page=100)
        self.assertEqual([r["id"] for r in data["reviews"]], [2, 1])

    def test_book_pages_keep_interleaved_hits_together(self):
        self.add("Justice", last="Jones", access_type="Open")
        self.add("Justice", last="Smith", access_type="Open")
        self.add("Justice", last="Jones", access_type="Restricted")
        build_books.rebuild()
        self.assertEqual(self.api()["total"], 3)
        first = self.api(group="book", per_page=1)
        self.assertEqual((first["total"], first["review_total"], first["total_pages"]), (2, 3, 2))
        self.assertEqual([r["id"] for r in first["reviews"]], [3, 1])
        last = self.api(group="book", per_page=1, page=99)
        self.assertEqual(last["page"], 2)
        self.assertEqual([r["id"] for r in last["reviews"]], [2])
        self.assertEqual(self.api(group="book")["total"], 2)
        self.assertNotIn("review_total", self.api())
        self.assertEqual(self.api()["total"], 3)

    def test_grouped_search_expands_only_matching_reviews(self):
        self.add("Justice", access_type="Open")
        self.add("Justice", access_type="Restricted")
        self.add("Freedom", access_type="Open")
        build_books.rebuild()
        data = self.api(q="Justice", sort="relevance", group="book", access="open")
        self.assertEqual((data["total"], data["review_total"]), (1, 1))
        self.assertEqual([r["id"] for r in data["reviews"]], [1])
        self.assertEqual(data["reviews"][0]["book_reviews"], 2)
        self.assertEqual(self.api(group="book", j="-")["review_total"], 0)

    def test_reviews_without_a_book_have_separate_groups(self):
        self.add()
        self.add()
        build_books.rebuild()
        with closing(db._connect()) as conn, conn:
            conn.execute("UPDATE reviews SET book_key = NULL")
            conn.execute("DELETE FROM books")
        for query in ({}, {"q": "Justice"}):
            data = self.api(group="book", per_page=1, page=2, **query)
            self.assertEqual(data["total"], 2)
            self.assertEqual([r["id"] for r in data["reviews"]], [1])

    def test_canonical_archive_urls_use_the_returned_page(self):
        for i in range(51):
            self.add(f"Justice {i}", subfield_primary="political")
        build_books.rebuild()
        for path in ("/journal/Mind", "/subfield/political"):
            base = app.BASE_URL + path
            first = self.client.get(path + "?page=1").get_data(as_text=True)
            self.assertIn(f'rel="canonical" href="{base}"', first)
            self.assertIn(f'rel="next" href="{base}?page=2"', first)
            for number in (2, 999):
                second = self.client.get(f"{path}?page={number}").get_data(as_text=True)
                self.assertIn(f'rel="canonical" href="{base}?page=2"', second)
                self.assertIn(f'rel="prev" href="{base}"', second)
                self.assertNotIn('rel="next"', second)

    def test_search_without_scripts_and_about(self):
        self.add("Justice", access_type="Open")
        build_books.rebuild()
        home = self.client.get("/").get_data(as_text=True)
        for text in ('action="/search" method="get"', 'name="q"', 'href="#results"',
                     'id="results" tabindex="-1"', 'href="/about"', 'href="/journals"',
                     'href="/subfields"', 'for="digest-email"', 'aria-live="polite"'):
            self.assertIn(text, home)
        self.assertIn("Justice", self.client.get("/search?q=Jones").get_data(as_text=True))
        about = self.client.get("/about").get_data(as_text=True)
        for text in ("Access unknown", "Recently added", "mailto:", "Group by book"):
            self.assertIn(text, about)

    def test_namesakes_and_editorial_queue(self):
        self.add("Ethics", "Bernard", "Williams")
        self.add("Truth", "Bernard.", "Williams")
        self.add("Groundless Belief", "Michael", "Williams")
        self.add("A Theory of Justice", "Revisiting", "Rawls", doi="10.1111/j.1755-2567.2004.tb00977.x")
        self.add("Shared", "John")
        self.add("Shared", "George")
        build_books.rebuild()
        build_books.rebuild()
        page = self.client.get("/book/ethics-williams").get_data(as_text=True)
        self.assertIn("Also by Bernard Williams", page)
        self.assertIn("Truth", page)
        self.assertNotIn("Groundless Belief", page)
        self.assertIn("Other authors named Williams", page)
        self.assertIn("Michael Williams", page)
        self.assertEqual(db.get_books_by_author("B.", "Williams"), [])
        self.assertEqual(self.api(q="Rawls")["reviews"][0]["author"], "John Rawls")
        with closing(db.open_catalog()) as conn:
            notes = conn.execute("SELECT note FROM review_holds").fetchall()
            self.assertEqual(len(notes), 1)
            self.assertIn("Revisiting Rawls", notes[0][0])
            self.assertEqual([row[2] for row in audit_attributions.conflicts(conn)], ["Shared"])

    def test_unicode_long_titles_and_split(self):
        prefix = "A long title " * 12
        self.add("道德經", "", "老子")
        self.add("Justice", last="de la Cruz")
        self.add("Justice", last="Cruz")
        self.add(prefix + "I")
        self.add(prefix + "II")
        build_books.rebuild()
        self.assertTrue(self.api(q="道德經")["reviews"][0]["work_slug"].startswith("work-"))
        with closing(db._connect()) as conn, conn:
            # Reproduce the old grouping, which cut titles at 120 characters and
            # so merged volumes I and II, with a historical alias.
            slug, = conn.execute("SELECT slug FROM books WHERE title=?", (prefix + "I",)).fetchone()
            conn.execute("DELETE FROM books WHERE title=?", (prefix + "II",))
            conn.execute("UPDATE books SET book_key='old' WHERE slug=?", (slug,))
            conn.execute("UPDATE reviews SET book_key='old' WHERE book_title LIKE 'A long%'")
            conn.execute("INSERT INTO book_slug_redirects VALUES('ancient', ?)", (slug,))
        for _ in range(2):
            self.assertEqual(build_books.rebuild()["books"], 4)
            self.assertEqual(db.get_book_redirect("ancient"), slug)
            self.assertEqual(db.get_book(slug)["book"]["review_count"], 1)

    def test_surname_recorded_two_ways_is_one_book(self):
        for pair in (("de Sousa", "Sousa"), ("Ansell-Pearson", "Pearson"), ("Mark Kulstad", "Kulstad"),
                     ("Moore Jr", "Moore"), ("Miller, Jr.", "Miller"), ("Congar, O.P.", "Congar"),
                     ("Dew III", "Dew"), ("Teilhard de Chardin, S.J.", "Chardin")):
            self.assertEqual(*[build_books.book_key("A Title", name) for name in pair])
        self.assertNotEqual(build_books.book_key("Ethics", "Moore"), build_books.book_key("Ethics", "Frankena"))

    def test_follow_specific_book_and_merged_aliases(self):
        self.add(last="Jones")
        self.add(last="Green")
        self.add("Other", last="Jones")
        build_books.rebuild()
        with closing(db._connect()) as conn, conn:
            conn.execute("INSERT INTO book_slug_redirects VALUES('ancient','other-jones')")
            conn.execute("UPDATE reviews SET book_title='Justice' WHERE book_title='Other'")
        build_books.rebuild()
        self.assertEqual(db.get_book_redirect("ancient"), "justice-jones")
        data = dict(type="book", value="untrusted", book_slug="ancient", email="test@example.org")
        with mock.patch.object(app, "_looks_automated", return_value=False), \
                mock.patch("notify.send_follow_verification_email"):
            self.assertEqual(self.client.post("/follow", data=data).status_code, 200)
            data["book_slug"] = "missing"
            self.assertEqual(self.client.post("/follow", data=data).status_code, 400)
        with closing(db._sub_connect()) as conn:
            row = conn.execute("SELECT follow_value,norm_value FROM follows").fetchone()
        self.assertEqual(row, ("Justice by Alex Jones", "slug:justice-jones"))
        for norm, count in ((row[1], 2), ("slug:ancient", 2), ("justice", 3)):
            follow = dict(email=data["email"], token="token", follow_value="Justice",
                          follow_type="book", norm_value=norm)
            with mock.patch.object(alerts, "_get_follows_from_fly", return_value=[follow]):
                self.assertEqual(alerts.send_follow_alerts("1900-01-01", dry_run=True)["matches"], count)
