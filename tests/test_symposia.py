"""A symposium belongs to the book it discusses, on its page and in alerts."""
import re
import unittest
from contextlib import closing
from unittest import mock

import app
import db
import notify
from scripts import build_books, contribution_titles, send_follow_alerts as alerts
from tests import catalog_fixture

TITLE = "Good as Usual: Essays"
GROUP = "Philosophical Studies|2026|good-as-usual"


def setUpModule():
    catalog_fixture.use_catalog()


class Labels(unittest.TestCase):
    def test_only_known_labels(self):
        for label in ("Précis", "Author's Reply", "Author’s Reply", "Author's Reply to Peláez", "Introduction",
                      "Symposium Introduction", "Symposium", "Reviewer's Rejoinder"):
            self.assertEqual(db.split_symposium_label(f"{TITLE} [{label}]"), (TITLE, label))
        for title in ("Bioethics [with Commentaries]", "Inleiding [Introduction to Indian Thought]",
                      "About Earth's Child [Earth Bible Commentary 2]", "[Précis]", "", None):
            self.assertEqual(db.split_symposium_label(title), (title or "", ""))

    def test_contribution_titles(self):
        for raw, want in (("Kant after Virtue<sup>1</sup>", "Kant after Virtue"),
                          ("Comments on <i>Good as Usual</i>", "Comments on Good as Usual"),
                          ("Replies to Critics", "Replies to Critics"),
                          ("Précis of <i>Good as Usual</i>", ""), ("Précis", ""), ("Replies", ""),
                          ("MEASURING LIFE'S GOODNESS OF THE WHOLE", "Measuring Life's Goodness of the Whole"),
                          ("Good as Usual: Essays, by T. Williamson", ""), ("", "")):
            self.assertEqual(contribution_titles.clean(raw, TITLE + " [Précis]"), want, raw)


class Page(unittest.TestCase):
    def add(self, reviewer, label="", kind="symposium", access="", group=GROUP, title=TITLE):
        db.insert_review(dict(book_title=title + (f" [{label}]" if label else ""),
                              book_author_first_name="Timothy", book_author_last_name="Williamson",
                              reviewer_last_name=reviewer, publication_source="Philosophical Studies",
                              publication_date="2026-05-01", entry_type=kind, access_type=access,
                              symposium_group=group if kind == "symposium" else "",
                              review_link=f"https://example.org/{reviewer}/{label}/{title}"))

    def setUp(self):
        self.client = app.app.test_client()
        with closing(db._connect()) as c, c:
            c.execute("DELETE FROM reviews WHERE book_author_last_name='Williamson'")
        for who, label in (("Dreier", ""), ("Williamson", "Author's Reply"), ("Williamson", "Précis"),
                           ("Editor", "Introduction")):
            self.add(who, label)
        self.add("Ordinary", kind="review", access="open")
        build_books.rebuild()

    def book(self):
        with closing(db._connect()) as c:
            return c.execute("SELECT slug,title,review_count FROM books WHERE author_last='Williamson'").fetchall()

    def test_one_book_with_its_own_title(self):
        (slug, title, count), = self.book()
        self.assertEqual((title, count), (TITLE, 5))
        html = self.client.get("/book/" + slug).get_data(as_text=True)
        self.assertIn("1 review and 1 symposium (4 contributions)", html)
        body = html[html.index('id="symposium-philosophical-studies-2026-good-as-usual"'):]
        order = [body.index(x) for x in ("Editor <", "Précis</span>", "Dreier<", "Reply</span>")]
        self.assertEqual(order, sorted(order))
        self.assertIn("Show known open-access reviews (1)", html)
        self.assertNotIn("[Précis]", html)

    def test_reviews_and_contributions_are_counted_apart(self):
        (slug, _, _), = self.book()
        html = self.client.get("/book/" + slug).get_data(as_text=True)
        self.assertIn('<a href="#reviews">1 review</a> and '
                      '<a href="#symposium-philosophical-studies-2026-good-as-usual">1 symposium</a> (4 contributions)', html)
        self.assertIn('<span data-total="4">4</span> contributions', html)
        self.assertIn('(<span data-total="1">1</span>)', html)
        rows = self.client.get("/api/reviews?group=book&author=Williamson").get_json()["reviews"]
        self.assertEqual({r["book_counts"] for r in rows}, {"1 review, 4 symposium contributions"})
        self.assertEqual(sorted(r["contributes"] for r in rows), [False] + [True] * 4)

    def test_labels(self):
        self.assertEqual(app.count_label(1), "1 review")
        self.assertEqual(app.count_label(1200, 0), "1,200 reviews")
        self.assertEqual(app.count_label(4, 4), "4 symposium contributions")

    def test_a_missing_reviewer_says_so(self):
        self.add("", kind="review")
        build_books.rebuild()
        (slug, _, _), = self.book()
        html = self.client.get("/book/" + slug).get_data(as_text=True)
        self.assertIn("<td>Reviewer not recorded</td>", html)
        self.assertIn(">Read review&nbsp;&#8599;</a>", html)
        self.assertNotIn("Reviewed by </span>Reviewer", html)

    def test_old_addresses_still_lead_to_the_book(self):
        with closing(db._connect()) as c, c:
            c.execute("DELETE FROM reviews WHERE reviewer_last_name IN ('Dreier','Ordinary','Editor')")
            c.execute("DELETE FROM books WHERE author_last='Williamson'")
            for label, words in (("Précis", "precis"), ("Author's Reply", "author s reply")):
                key = f"good as usual essays {words}|williamson"
                slug = "good-as-usual-essays-" + words.replace(" ", "-") + "-williamson"
                c.execute("INSERT INTO books(book_key,slug,title,author_last,review_count) VALUES(?,?,?,?,1)",
                          (key, slug, f"{TITLE} [{label}]", "Williamson"))
                c.execute("UPDATE reviews SET book_key=? WHERE book_title=?", (key, f"{TITLE} [{label}]"))
        build_books.rebuild()
        (slug, title, _), = self.book()
        self.assertEqual((slug, title), ("good-as-usual-essays-williamson", TITLE))
        for old in ("precis", "author-s-reply"):
            res = self.client.get(f"/book/good-as-usual-essays-{old}-williamson")
            self.assertEqual((res.status_code, res.headers["Location"]), (301, "/book/" + slug))
        build_books.rebuild()
        self.assertEqual(self.book()[0][0], slug)

    def test_single_contribution_is_listed_with_the_reviews(self):
        with closing(db._connect()) as c, c:
            c.execute("DELETE FROM reviews WHERE symposium_group=? AND reviewer_last_name!='Dreier'", (GROUP,))
        build_books.rebuild()
        html = self.client.get("/book/" + self.book()[0][0]).get_data(as_text=True)
        self.assertIn("2 reviews", html)
        self.assertNotIn('class="book-section symposium"', html)


class Alerts(unittest.TestCase):
    def matches(self, **kw):
        rows = [dict(id=i, book_title=TITLE + label, book_author_first_name="Timothy",
                     book_author_last_name="Williamson", reviewer_last_name=who, created_at="2026-12-20",
                     publication_source="Philosophical Studies", entry_type="symposium", symposium_group=GROUP,
                     review_link=f"https://example.org/{i}", book_slug="good", contribution_title=own, **kw)
                for i, (who, label, own) in enumerate((("Williamson", " [Précis]", ""), ("Dreier", "", "On Norms")))]
        follow = dict(email="a@example.org", follow_type="book", follow_value="Good", norm_value="slug:old",
                      token="t", created_at="2026-01-01")
        return alerts.match_follows([follow], rows, {"old": "good"})["a@example.org"], rows, follow

    def send(self, matches):
        with mock.patch.object(notify, "send_email", return_value=True) as send:
            notify.send_follow_alert("a@example.org", matches)
        return send.call_args.args[0], send.call_args.args[1], send.call_args.kwargs["html_body"]

    def test_one_notice_with_every_contribution(self):
        subject, text, html = self.send(self.matches()[0])
        self.assertEqual(subject, "New symposium on " + TITLE)
        for body in (text, html):
            self.assertEqual(len(re.findall(re.escape(TITLE), body)), 1)
            self.assertIn("/book/good#symposium-philosophical-studies-2026-good-as-usual", body)
            self.assertIn("On Norms", body)
            self.assertIn("(Précis)", body)
            self.assertIn("https://example.org/1", body)
            self.assertNotIn("[Précis]", body)

    def test_later_contributions_say_so(self):
        subject, _, _ = self.send(self.matches(symposium_continues=True)[0])
        self.assertEqual(subject, "New in the symposium on " + TITLE)

    def test_symposium_beside_a_review_counts_once(self):
        _, rows, follow = self.matches()
        rows.append(dict(rows[1], id=9, entry_type="review", symposium_group="", reviewer_last_name="Else"))
        subject, text, _ = self.send(alerts.match_follows([follow], rows, {"old": "good"})["a@example.org"])
        self.assertEqual(subject, "2 new reviews and symposia of books you follow")
        self.assertIn("reviewed by Else", text)


if __name__ == "__main__":
    unittest.main()
