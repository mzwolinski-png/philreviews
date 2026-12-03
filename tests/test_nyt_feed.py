"""New Times reviews come from its public Books feeds.

The Times is closing the Article Search API the weekly ingest used. Its Books
feeds carry the same reviews for about a week, mixed with roundups, book club
pieces, profiles and videos. A review is the item headed
"Book Review: ‘Title,’ by Author".
"""
import os
import shutil
import sys
import tempfile
import unittest
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import db as real_db  # noqa: E402
import nyt_feed  # noqa: E402

KW = "http://www.nytimes.com/namespaces/keywords/"


def item(title, link, creator="", people=(), books=(), extra=()):
    cats = "".join(f'<category domain="{KW}nyt_per">{p}</category>' for p in people)
    cats += "".join(f'<category domain="{KW}nyt_ttl">{b}</category>' for b in books)
    cats += "".join(f'<category domain="{KW}{d}">{t}</category>' for d, t in extra)
    by = f"<dc:creator>{creator}</dc:creator>" if creator else ""
    return (f"<item><title>{title}</title><link>{link}</link>"
            f"<description>What the piece is about.</description>{by}"
            f"<pubDate>Wed, 02 Dec 2026 10:00:42 +0000</pubDate>{cats}</item>")


def feed(*items):
    return ('<?xml version="1.0" encoding="UTF-8"?><rss '
            'xmlns:dc="http://purl.org/dc/elements/1.1/" version="2.0"><channel>'
            "<title>NYT &gt; Book Review</title>" + "".join(items) +
            "</channel></rss>").encode("utf-8")


BUTLER = "https://www.nytimes.com/2026/12/01/books/review/judith-butler-whos-afraid-of-gender.html"
BOHR = "https://www.nytimes.com/2026/12/02/books/review/the-man-who-broke-reality-philip-ball.html"
SAMPLE = feed(
    item("The 10 Best Books of 2026",
         "https://www.nytimes.com/2026/12/01/books/review/10-best-books-2026.html",
         people=["Whitehead, Colson"], books=["Cool Machine (Book)", "Kin (Book)"]),
    item("Book Review: ‘The Man Who Broke Reality,’ by Philip Ball", BOHR + "?smid=rss",
         creator="Jennifer Szalai", people=["Bohr, Niels", "Ball, Philip", "Einstein, Albert"],
         books=["The Man Who Broke Reality: Niels Bohr and the Making of Modern Physics (Book)"],
         extra=[("des", "Physics")]),
    item("Book Review: ‘Who’s Afraid of Gender?’ by Judith Butler", BUTLER,
         creator="Katha Pollitt", people=["Butler, Judith"],
         books=["Who's Afraid of Gender? (Book)"]),
    item("Book Club: Read ‘The End of Everything,’ by M. John Harrison, With the Book Review",
         "https://www.nytimes.com/2026/11/27/books/review/the-end-of-everything-book-club.html",
         creator="MJ Franklin", books=["The End of Everything: A Novel (Book)"]),
    item("The Top Books of 2026",
         "https://www.nytimes.com/video/books/100000011273361/the-top-books-of-2026.html",
         books=["The Disappearers (Book)"]),
)


def review(headline, people=(), books=(), link=BOHR):
    return nyt_feed.books_reviewed(
        {"headline": headline, "link": link, "people": list(people), "books": list(books)})


class WhichItemsAreReviews(unittest.TestCase):
    def setUp(self):
        self.items = nyt_feed.parse(SAMPLE)

    def test_only_items_headed_book_review(self):
        self.assertEqual(len(self.items), 5)
        self.assertEqual([bool(nyt_feed.books_reviewed(i)) for i in self.items],
                         [False, True, True, False, False])

    def test_tracking_parameters_are_dropped_from_the_link(self):
        self.assertEqual(self.items[1]["link"], BOHR)

    def test_full_title_comes_from_the_keyword(self):
        self.assertEqual(nyt_feed.books_reviewed(self.items[1]), [(
            "The Man Who Broke Reality: Niels Bohr and the Making of Modern Physics",
            "Philip", "Ball")])

    def test_title_ending_in_a_question_mark(self):
        self.assertEqual(nyt_feed.books_reviewed(self.items[2]),
                         [("Who’s Afraid of Gender?", "Judith", "Butler")])

    def test_stray_double_quote_after_the_title(self):
        self.assertEqual(review("Book Review: ‘The Bridge,” by Colm Toibin"),
                         [("The Bridge", "Colm", "Toibin")])

    def test_first_of_two_authors(self):
        self.assertEqual(review("Book Review: ‘Reading the Bones,’ by Marc Aronson and John S. Mead"),
                         [("Reading the Bones", "Marc", "Aronson")])

    def test_compound_surname_from_the_person_keyword(self):
        self.assertEqual(
            review("Book Review: ‘Dom Casmurro,’ by Machado de Assis",
                   people=["Machado de Assis, Joaquim Maria"]),
            [("Dom Casmurro", "Joaquim Maria", "Machado de Assis")])
        self.assertEqual(
            review("Book Review: ‘Mama’s Last Hug,’ by Frans de Waal", people=["de Waal, Frans"]),
            [("Mama’s Last Hug", "Frans", "de Waal")])

    def test_two_books_in_one_review(self):
        self.assertEqual(
            review("Book Review: ‘Justice,’ by Michael Sandel, and ‘Liberalism,’ by Edmund Fawcett"),
            [("Justice", "Michael", "Sandel"), ("Liberalism", "Edmund", "Fawcett")])

    def test_review_headed_another_way_uses_the_book_keywords(self):
        self.assertEqual(review("Book Review: New Books on Kant", books=["Kant: A Life"]),
                         [("Kant: A Life", "", "")])
        self.assertEqual(review("Book Review: New Books on Kant", books=list("abcd")), [])

    def test_date_comes_from_the_address_not_the_last_update(self):
        self.assertEqual(nyt_feed.review_date({"link": BUTLER, "pub_date": ""}), "2026-12-01")


class DailyRun(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._db, self._state = real_db.DB_PATH, nyt_feed.STATE
        real_db.DB_PATH = os.path.join(self.tmp, "t.db")
        nyt_feed.STATE = os.path.join(self.tmp, "feed_state.json")
        real_db.init_db()
        self.gated = []

    def tearDown(self):
        real_db.DB_PATH, nyt_feed.STATE = self._db, self._state
        shutil.rmtree(self.tmp)

    def gate(self, title, author, blurb):
        self.gated.append(title)
        return ("Gender" in title, "feminist", "")

    def run_feed(self, **kw):
        kw.setdefault("gate", self.gate)
        return nyt_feed.run(fetch=lambda url: SAMPLE, log=lambda m: None, **kw)

    def rows(self):
        conn = real_db._connect()
        try:
            return conn.execute(
                "SELECT book_title, book_author_last_name, reviewer_last_name, "
                "publication_source, publication_date, review_link, subfield_primary "
                "FROM reviews").fetchall()
        finally:
            conn.close()

    def test_philosophy_review_is_inserted_and_the_rest_are_not(self):
        st = self.run_feed()
        self.assertEqual((st["reviews"], st["new"], st["inserted"]), (2, 2, 1))
        self.assertEqual(self.rows(), [(
            "Who’s Afraid of Gender?", "Butler", "Pollitt", "The New York Times Book Review",
            "2026-12-01", BUTLER, "feminist")])

    def test_second_day_asks_the_gate_nothing(self):
        self.run_feed()
        self.gated.clear()
        st = self.run_feed()
        self.assertEqual((st["new"], st["inserted"], self.gated), (0, 0, []))

    def test_review_already_indexed_under_another_link_form_is_skipped(self):
        real_db.insert_reviews([{
            "book_title": "Who's Afraid of Gender?", "book_author_last_name": "Butler",
            "publication_source": "The New York Times", "entry_type": "review",
            "review_link": BUTLER.replace("https://www.", "https://")}])
        st = self.run_feed()
        self.assertEqual(st["inserted"], 0)
        self.assertNotIn("Who’s Afraid of Gender?", self.gated)

    def test_failing_gate_leaves_the_item_for_tomorrow(self):
        def dead(*a):
            raise RuntimeError("Anthropic auth/credit error")
        with self.assertRaises(RuntimeError):
            self.run_feed(gate=dead)
        self.assertEqual(self.run_feed()["new"], 2)

    def test_dry_run_writes_nothing(self):
        st = self.run_feed(dry_run=True)
        self.assertEqual((st["gate_pass"], st["inserted"], self.rows()), (1, 0, []))
        self.assertFalse(os.path.exists(nyt_feed.STATE))

    def test_unreadable_feeds_are_counted_and_do_not_reset_the_clock(self):
        def down(url):
            raise nyt_feed.requests.ConnectionError("no route")
        st = nyt_feed.run(gate=self.gate, fetch=down, log=lambda m: None)
        self.assertEqual(st["failed_feeds"], len(nyt_feed.FEEDS))
        self.assertIsNone(nyt_feed.days_since_ok())
        self.run_feed()
        self.assertEqual(nyt_feed.days_since_ok(), 0)
        self.assertEqual(nyt_feed.days_since_ok(date.today() + timedelta(days=5)), 5)


if __name__ == "__main__":
    unittest.main()
