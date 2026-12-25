"""Corrections and missing reviews: from the site's forms to a decision in the review app."""
import base64
import json
from pathlib import Path
import shutil
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import app
import db
import review_app
sys.path.insert(0, str(Path(db.__file__).parent / "scripts"))
import build_books  # noqa: E402
import submissions  # noqa: E402
import tier1_filter  # noqa: E402,F401


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        file = self.tmp / "t.json"
        file.write_text(json.dumps({"works": [], "separate": []}), encoding="utf-8")
        self.file = file
        self.patches = [patch.object(db, "DB_PATH", str(self.tmp / "r.db")), patch.object(db, "SUBSCRIBERS_DB_PATH", str(self.tmp / "s.db")),
                        patch.object(submissions, "PATH", str(self.tmp / "local.db")), patch.object(build_books, "TRANSLATIONS", str(file)),
                        patch.object(app, "_rate_limiter", app._RateLimiter())]
        for p in self.patches:
            p.start()
        db.close_read_conn()
        db.init_db()
        for n, (title, first, last) in enumerate((("Anarchy and Order", "Ann", "Reader"), ("Anarchy and Order [Précis]", "Bo", "Critic"),
                                                  ("Anarchie und Ordnung", "Cy", "Kritiker"))):
            db.insert_review(dict(book_title=title, book_author_first_name="Jo", book_author_last_name="Writer", reviewer_first_name=first,
                                  reviewer_last_name=last, publication_source="Mind", publication_date="2020-01-01",
                                  review_link=f"https://example.org/{n}", access_type="Restricted", entry_type="review"))
        build_books.rebuild()
        with db._connect() as conn:
            self.ids = [r[0] for r in conn.execute("SELECT id FROM reviews ORDER BY id")]
        self.c = app.app.test_client()

    def tearDown(self):
        db.close_read_conn()
        for p in self.patches:
            p.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def post(self, **fields):
        fields.setdefault("ts", str(int(time.time() * 1000) - 5000))
        return self.c.post("/suggest", data=fields)

    def fly(self, script):
        """Runs the script Fly would, on the test's copy of the subscriptions database."""
        out = []
        exec(script.replace("/data/subscribers.db", db.SUBSCRIBERS_DB_PATH), {"print": out.append})
        return out[0][15:].encode()

    def collect(self, found=None):
        return submissions.collect(self.fly, lambda link: found or {})

    def settle(self, decision="apply", **boxes):
        s, = submissions.waiting()
        filled = {**dict(submissions.card(s)["boxes"]), **boxes}
        return review_app.settle_submissions([{"id": s["id"], "decision": decision, "boxes": filled, "note": ""}])

    def rows(self, what="*"):
        db.close_read_conn()
        with db._connect() as conn:
            return conn.execute(f"SELECT {what} FROM reviews ORDER BY id").fetchall()


class Forms(Base):
    def test_pages(self):
        html = self.c.get("/suggest?book=anarchy-and-order-writer").get_data(as_text=True)
        self.assertIn("Review by Ann Reader, Mind", html)
        self.assertIn('name="robots" content="noindex', html)
        self.assertEqual(self.c.get("/suggest").status_code, 404)
        self.assertEqual(self.c.get("/suggest?book=nothing").status_code, 404)
        self.assertEqual(self.c.get("/add-review").status_code, 200)
        self.assertIn('value="Anarchy and Order"', self.c.get("/add-review?book=anarchy-and-order-writer").get_data(as_text=True))
        self.assertNotIn(" checked", html)
        self.assertIn('value="translation" checked', self.c.get("/suggest?book=anarchy-and-order-writer&about=translation").get_data(as_text=True))
        self.assertIn("/suggest?book=anarchy-and-order-writer", self.c.get("/book/anarchy-and-order-writer").get_data(as_text=True))

    def test_what_is_refused(self):
        for fields in (dict(kind="nonsense", comment="x"), dict(kind="other"), dict(kind="add"), dict(kind="details"),
                       dict(kind="add", link="javascript:alert(1)"), dict(kind="link", link="see the site"), dict(kind="not_review"), dict(kind="same_book"), dict(kind="translation"),
                       dict(kind="translation", other_book="x", other_language="Klingon"),
                       dict(kind="other", comment="x", email="not an address"), dict(kind="other", comment="x" * 2001),
                       dict(kind="other", comment="x", website="spam"), dict(kind="other", comment="x", ts="")):
            self.assertEqual(self.post(**fields).status_code, 400, fields)
        self.assertEqual(self.collect(), 0)

    def test_a_listed_review_is_pointed_out(self):
        r = self.post(kind="add", link="https://example.org/0").get_json()
        self.assertEqual(r["known"], "/book/anarchy-and-order-writer")
        self.assertEqual(self.collect(), 0)

    def test_a_flood_stops(self):
        codes = [self.post(kind="other", comment=str(n)).status_code for n in range(12)]
        self.assertEqual(codes.count(200), 10)
        self.assertFalse(db.add_submission("other", {}, cap=10))


class Collecting(Base):
    def test_each_arrives_once(self):
        self.post(kind="other", comment='A “quoted” remark; it\'s fine', page="/book/anarchy-and-order-writer", email="a@example.org")
        self.assertEqual((self.collect(), self.collect()), (1, 0))
        s, = submissions.waiting()
        self.assertEqual((s["content"]["comment"], s["email"]), ('A “quoted” remark; it\'s fine', "a@example.org"))

    def test_the_scripts_survive_the_command_line(self):
        for script in (submissions._FETCH, submissions._MARK % "1,2"):
            self.assertNotIn('"', script)
            compile(";".join(script.strip().splitlines()), "x", "exec")

    def test_nothing_is_lost_when_marking_fails(self):
        self.post(kind="other", comment="x")
        with self.assertRaises(RuntimeError):
            submissions.collect(lambda script: self.fly(script) if "select" in script else (_ for _ in ()).throw(RuntimeError()))
        self.assertEqual(self.collect(), 0)
        self.assertEqual(len(submissions.waiting()), 1)

    def test_an_address_is_forgotten_after_the_promised_time(self):
        self.post(kind="other", comment="x", email="a@example.org")
        self.collect()
        self.settle("decline")
        with submissions._connect() as conn:
            conn.execute("UPDATE submissions SET decided_at = datetime('now', '-91 days')")
        self.collect()
        with submissions._connect() as conn:
            self.assertEqual(conn.execute("SELECT email FROM submissions").fetchone()[0], "")


class Applying(Base):
    PAGE = "/book/anarchy-and-order-writer"

    def test_a_reviewer_name(self):
        self.post(kind="details", entry=self.ids[0], reviewer_first_name="Anna", page=self.PAGE)
        self.collect()
        self.assertEqual(self.settle(), ({"apply": 1}, []))
        self.assertEqual(self.rows("reviewer_first_name, reviewer_last_name, publication_date")[0], ("Anna", "Reader", "2020-01-01"))

    def test_a_title_keeps_its_symposium_labels(self):
        self.post(kind="details", book_title="Anarchy and Disorder", page=self.PAGE)
        self.collect()
        self.settle()
        self.assertEqual([r[0] for r in self.rows("book_title")], ["Anarchy and Disorder", "Anarchy and Disorder [Précis]", "Anarchie und Ordnung"])

    def test_boxes_as_edited_win(self):
        self.post(kind="link", entry=self.ids[0], link="https://example.org/new", page=self.PAGE)
        self.collect()
        self.settle(review_link="https://example.org/better")
        self.assertEqual(self.rows("review_link")[0][0], "https://example.org/better")
        self.assertTrue(db.review_link_exists("https://example.org/0"))   # not scraped again

    def test_a_link_already_used_stays_in_the_list(self):
        self.post(kind="link", entry=self.ids[0], link="https://example.org/1", page=self.PAGE)
        self.collect()
        done, problems = self.settle()
        self.assertEqual((done, len(problems), len(submissions.waiting())), ({}, 1, 1))

    def test_a_free_copy(self):
        self.post(kind="open_copy", entry=self.ids[0], link="https://repo.example.org/x", page=self.PAGE)
        self.collect()
        self.settle()
        self.assertEqual(self.rows("review_link, access_type")[0], ("https://repo.example.org/x", "Open"))

    def test_not_a_review_is_removed_for_good(self):
        self.post(kind="not_review", entry=self.ids[2], page="/book/anarchie-und-ordnung-writer")
        self.collect()
        self.settle()
        self.assertEqual(len(self.rows()), 2)
        self.assertTrue(db.review_link_exists("https://example.org/2"))

    def test_a_translation_is_joined(self):
        self.post(kind="same_book", other_book="Anarchie und Ordnung", relation="translation", page=self.PAGE)
        self.collect()
        self.assertEqual(self.settle()[0], {})   # one language still missing
        self.settle(language_other="de")
        work, = json.loads(self.file.read_text(encoding="utf-8"))["works"]
        self.assertEqual([e["language"] for e in work["editions"]], ["en", "de"])

    def test_a_translation_with_its_language_needs_no_editing(self):
        self.post(kind="translation", other_book="Anarchie und Ordnung", other_language="de", page=self.PAGE)
        self.collect()
        self.assertEqual(self.settle(), ({"apply": 1}, []))
        work, = json.loads(self.file.read_text(encoding="utf-8"))["works"]
        self.assertEqual([e["language"] for e in work["editions"]], ["en", "de"])

    def test_one_book_listed_twice(self):
        self.post(kind="same_book", other_book="https://philreviews.org/book/anarchie-und-ordnung-writer", relation="same", page=self.PAGE)
        self.collect()
        self.settle()
        self.assertEqual({db.split_symposium_label(r[0])[0] for r in self.rows("book_title")}, {"Anarchy and Order"})

    def test_a_missing_review(self):
        self.post(kind="add", link="10.1000/ABC", reviewer_last_name="Typed")
        self.collect({"doi": "10.1000/abc", "book_title": "New Book", "publication_source": "Ethics", "publication_date": "2024-05",
                      "reviewer_last_name": "Found"})
        self.settle()
        row = self.rows("book_title, reviewer_last_name, review_link, doi, reviewed")[-1]
        self.assertEqual(row, ("New Book", "Typed", "https://doi.org/10.1000/abc", "10.1000/abc", 1))

    def test_a_flag_reaches_claude_without_the_address(self):
        self.post(kind="people", comment="Two Ann Readers", email="a@example.org", page="/reviewer/ann-reader")
        self.collect()
        self.settle("flag")
        with db._connect() as conn:
            note = conn.execute("SELECT note FROM review_flags").fetchone()[0]
        self.assertIn("Two Ann Readers", note)
        self.assertNotIn("a@example.org", note)

    def test_the_review_app_escapes_what_readers_write(self):
        self.post(kind="other", comment="<script>alert(1)</script>", page='/"><img src=x>')
        self.collect()
        out = review_app.render_submissions([submissions.card(s) for s in submissions.waiting()])
        self.assertNotIn("<script>", out)
        self.assertNotIn("<img", out)


if __name__ == "__main__":
    unittest.main()
