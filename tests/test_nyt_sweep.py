"""The one-off search of the Times for every well-reviewed book.

The Times deletes API accounts from 4 January 2027, so each book gets one
search and there is no second pass: a hit must be saved when it is found, and
a book must not be written off because a request failed.
"""
import os
import shutil
import sys
import tempfile
import unittest
from datetime import date
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import requests  # noqa: E402

import db as real_db  # noqa: E402
import mainstream_review_scraper as ms  # noqa: E402
import nyt_sweep  # noqa: E402

LINK = "https://www.nytimes.com/1981/08/09/books/after-virtue.html"


def book(title, last, first_year="1981", key=None):
    return {"book_title": title, "book_author_first_name": "A.", "book_author_last_name": last,
            "review_count": 5, "key": key or f"{title.lower()}|{last.lower()}",
            "first_year": first_year, "needs_attribution_check": False}


def doc(url=LINK, headline="Morality After the Fall", date_="1981-08-09", byline="By JOHN GRAY"):
    return {"web_url": url, "headline": {"main": headline}, "pub_date": date_ + "T05:00:00+0000",
            "byline": {"original": byline}}


class _Searcher:
    """Answers from a script: a list of docs, None (refused) or an exception name."""

    def __init__(self, answers, status=200):
        self.answers, self.asked = list(answers), []
        self.last_status, self.last_error = None, ""
        self._refused = status

    def search(self, title, last):
        self.asked.append(title)
        a = self.answers.pop(0)
        self.last_status, self.last_error = 200, ""
        if a is None:
            self.last_status = self._refused
        elif isinstance(a, str):
            self.last_status, self.last_error, a = None, a, []
        return a

    def verify_and_extract(self, d, title, last):
        return ms.NYTSearcher._extract_nyt_fields(None, d, d["headline"]["main"])


class SearcherAnswers(unittest.TestCase):
    """The API sends "docs": null when nothing matches. Read as the stop signal,
    that ended every run at the first book the Times never reviewed."""

    def search(self, status, payload=None, error=None):
        s = ms.NYTSearcher("k")
        resp = mock.Mock(status_code=status)
        resp.json.return_value = payload or {}
        resp.raise_for_status.side_effect = (
            requests.HTTPError("500") if status >= 500 else None)
        s.session = mock.Mock()
        s.session.get.side_effect = error or (lambda *a, **k: resp)
        return s, s.search("After Virtue", "MacIntyre")

    def test_no_hits_is_an_empty_list(self):
        s, docs = self.search(200, {"response": {"docs": None, "metadata": {"hits": 0}}})
        self.assertEqual((docs, s.last_status, s.last_error), ([], 200, ""))

    def test_refusals_are_none_with_the_status_kept(self):
        for status in (401, 403, 429):
            s, docs = self.search(status)
            self.assertIsNone(docs)
            self.assertEqual(s.last_status, status)

    def test_failed_request_is_told_apart_from_no_hits(self):
        s, docs = self.search(500)
        self.assertEqual((docs, s.last_error), ([], "HTTPError"))
        s, docs = self.search(200, error=requests.ConnectionError("down"))
        self.assertEqual((docs, s.last_error), ([], "ConnectionError"))


def times_doc(headline, byline, abstract, people=(), titles=()):
    return {"web_url": LINK, "headline": {"main": headline}, "abstract": abstract,
            "snippet": abstract, "pub_date": "2017-02-15T05:00:00+0000",
            "byline": {"original": byline},
            "keywords": [{"name": "Person", "value": p} for p in people]
                        + [{"name": "Title", "value": t} for t in titles]}


class WhichBookIsReviewed(unittest.TestCase):
    """A search for a book also finds pieces that only mention it."""

    def verify(self, doc, title, last):
        return ms.NYTSearcher("k").verify_and_extract(doc, title, last)

    def test_review_of_the_authors_next_book(self):
        doc = times_doc("Review: ‘Homo Deus’ Foresees a Godlike Future", "By Jennifer Senior",
                        "Yuval Noah Harari’s “Sapiens,” from 2015, looked at mankind’s history "
                        "up to the present. His new work is subtitled “A Brief History of Tomorrow.”",
                        ["Harari, Yuval Noah"], ["Homo Deus: A Brief History of Tomorrow (Book)"])
        self.assertIsNone(self.verify(doc, "Sapiens: A Brief History of Humankind", "Harari"))
        self.assertTrue(self.verify(doc, "Homo Deus", "Harari"))

    def test_book_named_in_the_reviewers_biography(self):
        doc = times_doc("THE CASE AGAINST SOCIOBIOLOGY", "By Philip Kitcher",
                        "Philip Kitcher, a professor of philosophy, is the author of "
                        "''The Nature of Mathematical Knowledge.'' NOT IN OUR GENES",
                        ["Kitcher, Philip", "Lewontin, R C"], ["NOT IN OUR GENES (BOOK)"])
        self.assertIsNone(self.verify(doc, "The Nature of Mathematical Knowledge", "Kitcher"))
        self.assertTrue(self.verify(
            doc, "Not in Our Genes: Biology, Ideology, and Human Nature", "Lewontin"))

    def test_piece_by_the_author_with_no_book_keyword(self):
        doc = times_doc("THE CASE AGAINST SOCIOBIOLOGY", "By Philip Kitcher",
                        "Philip Kitcher is the author of ''The Nature of Mathematical Knowledge.''")
        self.assertIsNone(self.verify(doc, "The Nature of Mathematical Knowledge", "Kitcher"))

    def test_old_review_with_no_book_keyword_still_counts(self):
        doc = times_doc("The World as a Work of Art", "By Karsten Harries",
                        "NIETZSCHE: Life as Literature. By Alexander Nehamas. 261 pp.")
        self.assertTrue(self.verify(doc, "Nietzsche: Life as Literature", "Nehamas"))


class Sweep(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._db, self._state = real_db.DB_PATH, ms.STATE_FILE
        real_db.DB_PATH = os.path.join(self.tmp, "t.db")
        ms.STATE_FILE = os.path.join(self.tmp, "state.json")
        real_db.init_db()
        self.books = [book("After Virtue: A Study in Moral Theory", "MacIntyre"),
                      book("Reasons and Persons", "Parfit", "1984"),
                      book("The View from Nowhere", "Nagel", "1986")]
        p = mock.patch.object(nyt_sweep.m, "get_candidate_books",
                              side_effect=lambda *a, **k: list(self.books))
        p.start()
        self.addCleanup(p.stop)
        self.pauses = []

    def tearDown(self):
        real_db.DB_PATH, ms.STATE_FILE = self._db, self._state
        shutil.rmtree(self.tmp)

    def sweep(self, answers, status=200, **kw):
        self.searcher = _Searcher(answers, status)
        return nyt_sweep.run("k", searcher=self.searcher, log=lambda m: None,
                             pause=self.pauses.append, **kw)

    def rows(self):
        conn = real_db._connect()
        try:
            return conn.execute(
                "SELECT book_title, reviewer_first_name, reviewer_last_name, "
                "publication_date, review_link FROM reviews ORDER BY id").fetchall()
        finally:
            conn.close()

    def flags(self):
        conn = real_db._connect()
        try:
            return [r[0] for r in conn.execute("SELECT note FROM review_flags")]
        finally:
            conn.close()

    def done(self):
        return set(ms.load_state().get("nyt_completed", []))

    def test_candidates_leave_out_only_books_the_times_has_reviewed(self):
        nyt_sweep.remaining_books()
        _, kw = nyt_sweep.m.get_candidate_books.call_args
        self.assertEqual(set(kw["exclude_venues"]),
                         {"The New York Times", "The New York Times Book Review"})

    def test_hit_is_saved_at_once_and_every_answered_book_is_marked(self):
        st = self.sweep([[doc()], [], []])
        self.assertEqual((st["searched"], st["inserted"], st["remaining_after"]), (3, 1, 0))
        self.assertEqual(self.rows(), [(
            "After Virtue: A Study in Moral Theory", "John", "Gray", "1981-08-09",
            "https://nytimes.com/1981/08/09/books/after-virtue.html")])
        self.assertEqual(len(self.done()), 3)
        self.assertEqual(nyt_sweep.remaining_books(), [])

    def test_refusal_stops_the_night_without_marking_the_book(self):
        st = self.sweep([[doc()], None], status=403)
        self.assertEqual((st["searched"], st["inserted"]), (1, 1))
        self.assertIn("allowance", st["stopped"])
        self.assertEqual(self.searcher.asked, [b["book_title"] for b in self.books[:2]])
        self.assertEqual(self.done(), {self.books[0]["key"]})

    def test_rate_limit_is_waited_out_before_giving_up(self):
        st = self.sweep([None, [], [], []], status=429)
        self.assertEqual((st["searched"], st["stopped"]), (3, ""))
        self.assertIn(nyt_sweep.THROTTLE_WAIT, self.pauses)

    def test_rate_limit_that_does_not_lift_stops_the_night(self):
        st = self.sweep([None, None, None], status=429)
        self.assertEqual((st["searched"], st["stopped"]), (0, "rate limit"))
        self.assertEqual(self.done(), set())

    def test_failed_request_leaves_the_book_for_another_night(self):
        st = self.sweep(["ConnectionError", [], []])
        self.assertEqual((st["searched"], st["errors"]), (2, 1))
        self.assertNotIn(self.books[0]["key"], self.done())

    def test_run_of_failures_ends_the_night(self):
        self.books = [book(f"Book Number {i} of Many", "Author") for i in range(9)]
        st = self.sweep(["Timeout"] * 9)
        self.assertEqual((st["searched"], st["errors"]), (0, nyt_sweep.MAX_ERRORS))
        self.assertEqual(self.done(), set())

    def test_budget_caps_the_night(self):
        st = self.sweep([[], [], []], max_queries=2)
        self.assertEqual((st["searched"], st["remaining_after"]), (2, 1))

    def test_dry_run_writes_nothing(self):
        st = self.sweep([[doc()], [], []], dry_run=True)
        self.assertEqual((st["found"], st["inserted"], self.rows(), self.done()),
                         (1, 0, [], set()))

    def test_roundups_are_not_reviews(self):
        st = self.sweep([[doc(headline="7 New Books We Love This Week")], [], []])
        self.assertEqual((st["found"], self.rows()), (0, []))

    def test_same_review_under_another_link_form_is_not_added_twice(self):
        real_db.insert_reviews([{"book_title": "After Virtue", "book_author_last_name": "",
                                 "publication_source": "The New York Times Book Review",
                                 "entry_type": "review", "review_link": LINK}])
        st = self.sweep([[doc()], [], []])
        self.assertEqual((st["found"], st["inserted"], len(self.rows())), (1, 0, 1))

    def test_article_already_listed_for_another_book_gets_a_book_link(self):
        real_db.insert_reviews([{"book_title": "Whose Justice? Which Rationality?",
                                 "book_author_last_name": "MacIntyre",
                                 "publication_source": "The New York Times",
                                 "entry_type": "review", "review_link": LINK}])
        self.sweep([[doc()], [], []])
        self.assertEqual(self.rows()[-1][4],
                         "https://nytimes.com/1981/08/09/books/after-virtue.html#book2")

    def test_piece_dated_far_from_our_first_review_is_flagged(self):
        self.sweep([[doc()], [doc(url=LINK.replace("after-virtue", "parfit"),
                                  date_="2011-07-01")], []])
        notes = self.flags()
        self.assertEqual(len(notes), 1)
        self.assertIn("Reasons and Persons", notes[0])
        self.assertIn("2011", notes[0])
        self.assertIn("1984", notes[0])

    def test_one_stray_early_date_does_not_set_the_window(self):
        nehamas = book("Nietzsche: Life as Literature", "Nehamas", "1942")
        for source, when in (("The Philosophical Review", "1942-09-00"),
                             ("Journal of Aesthetics", "1986-12-01"),
                             ("London Review of Books", "1987-01-08")):
            real_db.insert_reviews([{
                "book_title": nehamas["book_title"], "book_author_last_name": "Nehamas",
                "publication_source": source, "publication_date": when,
                "entry_type": "review", "review_link": f"https://example.org/{when}"}])
        self.assertEqual(nyt_sweep.first_review_year(nehamas), "1986")
        self.assertFalse(nyt_sweep.date_looks_off(nehamas, "1986-01-19"))
        self.assertTrue(nyt_sweep.date_looks_off(nehamas, "2007-05-06"))

    def test_sunday_leaves_room_for_the_weekly_run(self):
        self.assertEqual(nyt_sweep.nightly_budget(date(2026, 12, 6)), nyt_sweep.SUNDAY_QUERIES)
        self.assertEqual(nyt_sweep.nightly_budget(date(2026, 12, 7)), nyt_sweep.NIGHTLY_QUERIES)
        self.assertLess(nyt_sweep.SUNDAY_QUERIES, nyt_sweep.NIGHTLY_QUERIES)
        self.assertLess(nyt_sweep.NIGHTLY_QUERIES, 500)


if __name__ == "__main__":
    unittest.main()
