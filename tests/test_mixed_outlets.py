"""European Legacy and Œconomia: what counts as a review, and what may be taken from the model's reading."""
import json
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

import db
import mixed_outlets as mo


def work(title, page="10-12", year=2020, family="Reader", given="Ann"):
    return {"title": [title], "page": page, "issued": {"date-parts": [[year, 3]]}, "DOI": "10.1080/X.1",
            "author": [{"given": given, "family": family}]}


def client(answer):
    reply = types.SimpleNamespace(content=[types.SimpleNamespace(type="text", text=json.dumps(answer))])
    return types.SimpleNamespace(messages=types.SimpleNamespace(create=lambda **k: reply))


class Items(unittest.TestCase):
    def test_a_legacy_review_is_short_and_carries_a_real_title(self):
        item = mo.crossref_item(work("The Tyranny of Metrics"), mo.LEGACY)
        self.assertEqual((item["date"], item["link"], item["reviewer"]), ("2020-03-01", "https://doi.org/10.1080/x.1", ("Ann", "Reader")))
        for bad in (work("The Tyranny of Metrics", page="10-25"), work("The Tyranny of Metrics", page=""), work("Books Received"),
                    work("Corrigendum"), {**work("The Tyranny of Metrics"), "author": []}):
            self.assertIsNone(mo.crossref_item(bad, mo.LEGACY))

    def test_an_oeconomia_review_names_the_author_first(self):
        self.assertTrue(mo.crossref_item(work("Philip Kitcher, On John Stuart Mill", page="1-9"), mo.OECONOMIA))
        self.assertIsNone(mo.crossref_item(work("Monnaie et immortalité : une autre histoire du Bitcoin"), mo.OECONOMIA))

    def test_a_title_deposited_twice_over_and_a_misplaced_initial(self):
        item = mo.crossref_item(work("Actor Training in Anglophone Countries Actor Training in Anglophone Countries", family="W. Schweizer", given="Karl"), mo.LEGACY)
        self.assertEqual((item["title"], item["reviewer"]), ("Actor Training in Anglophone Countries", ("Karl W.", "Schweizer")))


class Reading(unittest.TestCase):
    def read(self, title, answer, source=mo.LEGACY):
        item, = mo.read([mo.crossref_item(work(title), source)], client([{"item": 1, **answer}]))
        return item

    def test_only_what_the_title_says_is_taken(self):
        item = self.read("On Inequality", {"review": True, "keep": True, "books": [{"title": "On Inequality", "authors": ["Harry Frankfurt"]}], "likely": "Harry Frankfurt"})
        self.assertEqual((item["verdict"], item["books"], item["likely"]), ("keep", [("On Inequality", [])], "Harry Frankfurt"))
        item = self.read("On Inequality", {"review": True, "keep": True, "books": [{"title": "Another Book Entirely", "authors": []}]})
        self.assertEqual(item["verdict"], "not a review")

    def test_a_reason_piece_is_judged_from_its_text(self):
        text = "Opening words about liberty. " * 40 + "Anarchy, State, and Utopia, by Robert Nozick, Basic Books, 367 pages, $12.95 And so on. " + "More. " * 80
        item = mo.reason_item({"link": "https://reason.com/1/", "date": "1975-02-01T00:00:00", "title": {"rendered": "Minimal &#038; Just"}, "content": {"rendered": f"<p>{text}</p>"}})
        self.assertEqual((item["title"], item["date"]), ("Minimal & Just", "1975-02-01"))
        self.assertIn("by Robert Nozick, Basic Books, 367 pages, $1", mo.shown(item))
        self.assertLess(len(mo.shown(item)), 1100)
        answer = {"review": True, "keep": True, "books": [{"title": "Anarchy, State, and Utopia", "authors": ["Robert Nozick"]}, {"title": "Liberty State Anarchy", "authors": []}]}
        mo.read([item], client([{"item": 1, **answer}]))
        self.assertEqual(item["books"], [("Anarchy, State, and Utopia", ["Robert Nozick"])])

    def test_a_failure_leaves_the_item_for_next_week(self):
        broken = types.SimpleNamespace(messages=types.SimpleNamespace(create=mock.Mock(side_effect=RuntimeError("down"))))
        item, = mo.read([mo.crossref_item(work("On Inequality"), mo.LEGACY)], broken)
        self.assertIsNone(item["verdict"])

    def test_names(self):
        self.assertEqual(mo.authors(["Holmes Rolston III"]), ("Holmes", "Rolston III"))
        self.assertEqual(mo.authors(["Carlos de la Torre"]), ("Carlos", "de la Torre"))
        self.assertEqual(mo.authors(["A B", "C D", "E F"]), ("A B, C D and E", "F"))


class Weekly(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        for name, value in (("DB_PATH", str(Path(tmp.name) / "r.db")),):
            p = mock.patch.object(db, name, value)
            p.start()
            self.addCleanup(p.stop)
        db.close_read_conn()
        self.addCleanup(db.close_read_conn)
        db.init_db()
        with db._connect() as conn:
            conn.execute("CREATE TABLE IF NOT EXISTS excluded_dois (doi TEXT PRIMARY KEY, reason TEXT)")
            conn.execute("CREATE TABLE IF NOT EXISTS excluded_links (review_link TEXT PRIMARY KEY, reason TEXT)")
        db.insert_review(dict(book_title="On Inequality", book_author_first_name="Harry G.", book_author_last_name="Frankfurt",
                              publication_source="Mind", review_link="https://example.org/1", publication_date="2016-01-01"))

    def test_an_author_comes_from_the_index_and_a_guess_must_be_confirmed(self):
        with db._connect() as conn, mock.patch.object(mo, "_library", return_value=[]):
            self.assertEqual(mo.find_author("On Inequality", "2018", conn), ("Harry G.", "Frankfurt"))
            self.assertIsNone(mo.find_author("Bergson", "2021", conn, "Mark Sinclair"))
        shelf = [{"title": "Bergson", "author_name": ["Mark Sinclair"], "first_publish_year": 2019}, {"title": "Bergson", "author_name": ["Vladimir Jankélévitch"]}]
        with db._connect() as conn, mock.patch.object(mo, "_library", return_value=shelf):
            self.assertEqual(mo.find_author("Bergson", "2021", conn, "Mark Sinclair"), ("Mark", "Sinclair"))
            self.assertIsNone(mo.find_author("Bergson", "2021", conn))
        shelf = [{"title": "Hebrew Bible", "author_name": ["Robert Alter"]}, {"title": "On Empson", "author_name": ["Wood, Michael"]}]
        with db._connect() as conn, mock.patch.object(mo, "_library", return_value=shelf):
            self.assertIsNone(mo.find_author("Hebrew Bible: A Critical Companion", "2021", conn, "John Barton"))
            self.assertEqual(mo.find_author("On Empson", "2021", conn, "Michael Wood"), ("Michael", "Wood"))

    def test_a_run_adds_what_is_kept_and_does_not_ask_twice(self):
        a, b = work("On Inequality"), {**work("Belarus: The Last Dictatorship"), "DOI": "10.1080/x.2"}
        answers = client([{"item": 1, "review": True, "keep": True, "books": [{"title": "On Inequality"}], "reason": ""},
                          {"item": 2, "review": True, "keep": False, "books": [{"title": "Belarus: The Last Dictatorship"}], "reason": "politics"}])
        items = lambda source, since: [mo.crossref_item(w, source) for w in (a, b)] if source == mo.LEGACY else []
        with mock.patch.object(mo, "crossref", items), mock.patch.object(mo, "reason", lambda since: []):
            first, second = mo.run(client=answers), mo.run(client=answers)
        self.assertEqual((first["new"], len(first["gated_out"]), second["new"], len(second["gated_out"])), (1, 1, 0, 0))
        with db._connect() as conn:
            self.assertEqual(conn.execute("SELECT book_author_last_name, reviewer_last_name FROM reviews WHERE doi = '10.1080/x.1'").fetchone(), ("Frankfurt", "Reader"))


if __name__ == "__main__":
    unittest.main()
