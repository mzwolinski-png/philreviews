"""Reviewer pages: names are kept apart unless something joins them."""
import unittest
from contextlib import closing

import app
import db
from scripts import build_books, build_people, people, reviewer_ids
from tests import catalog_fixture


def setUpModule():
    catalog_fixture.use_catalog()


class Names(unittest.TestCase):
    def shown(self, first, last):
        return [n.shown for n in people.reviewers(first, last)]

    def test_reading_a_field(self):
        for first, last, want in (
                ("Matt", "Zwolinski", ["Matt Zwolinski"]),
                ("David Schmidtz and Matt", "Zwolinski", ["David Schmidtz", "Matt Zwolinski"]),
                ("Lore Hühn, David", "Carus", ["Lore Hühn", "David Carus"]),
                ("Pascal Sévérac et Ariel", "Suhamy", ["Pascal Sévérac", "Ariel Suhamy"]),
                ("James G. Colbert,", "Jr.", ["James G. Colbert, Jr."]),
                ("James G.", "Colbert, Jr.", ["James G. Colbert, Jr."]),
                ("Nicole Parker,", "Ph.D.", ["Nicole Parker"]),
                ("Thomas", "White, O.P.", ["Thomas White, OP"]),
                ("G.E.M.", "Anscombe", ["G. E. M. Anscombe"]),
                ("Publishers", "Weekly", []), ("Kirkus", "Reviews", []), ("", "Kirkus", []),
                ("J", "Splett", []), ("G. C.", "S.", []), ("Jones and Mary", "Smith", [])):
            self.assertEqual(self.shown(first, last), want, (first, last))
        van = people.reviewers("James Van", "Cleve")[0]
        self.assertEqual(van.family, people.reviewers("James", "Van Cleve")[0].family)

    def pages(self, *names):
        """names: (first, last, journal, orcid)"""
        ns = [people.reviewers(f, l)[0] for f, l, *_ in names]
        keys, _ = people.group(ns, {n: (j, o, "") for n, (_, _, j, o) in zip(ns, names)})
        return [[keys[n] for n in ns].index(keys[n]) for n in ns]

    def test_what_joins_and_what_does_not(self):
        P = self.pages
        self.assertEqual(P(("Martha", "Nussbaum", "A", ""), ("Martha C.", "Nussbaum", "A", ""),
                           ("Martha Craven", "Nussbaum", "A", "")), [0, 0, 0])
        self.assertEqual(P(("Timothy", "Williamson", "A", ""), ("Timothy Luke", "Williamson", "B", "")), [0, 1])
        self.assertEqual(P(("Timothy", "Williamson", "A", "1"), ("Timothy Luke", "Williamson", "A", "2")), [0, 1])
        self.assertEqual(P(("Ann", "Lee", "A", "1"), ("Ann B.", "Lee", "B", "1")), [0, 0])
        # One clash separates every form, and the plain name is no bridge.
        self.assertEqual(P(("David", "Miller", "A", ""), ("David L.", "Miller", "A", ""), ("David W.", "Miller", "A", "")), [0, 1, 2])
        self.assertEqual(P(("J. Paul", "Ray", "A", ""), ("J. Peter", "Ray", "A", "")), [0, 1])
        self.assertEqual(P(("Bernard", "Williams", "A", ""), ("B. A. O.", "Williams", "A", "")), [0, 1])
        self.assertEqual(P(("James", "Colbert", "A", ""), ("James", "Colbert, Jr.", "A", "")), [0, 1])
        self.assertEqual(P(("José", "Pérez", "A", ""), ("Jose", "Perez", "B", "")), [0, 0])


class OwnPiece(unittest.TestCase):
    def own(self, title, author, signed):
        row = dict(book_title=title, book_author_first_name=author[0], book_author_last_name=author[1])
        return [build_people.own_piece(row, n) for n in people.reviewers(*signed)]

    def test_a_reply_is_ones_own_only_if_one_wrote_the_book(self):
        # Wanjiru Njoya alone wrote the book; the reply was signed with David Gordon.
        njoya = ("Wanjiru", "Njoya")
        self.assertEqual(self.own("Economic Freedom [Author's Reply]", njoya, ("David Gordon and Wanjiru", "Njoya")), [False, True])
        self.assertEqual(self.own("Economic Freedom", njoya, njoya), [False])
        self.assertEqual(self.own("Epistemic Justification [Author's Reply]", ("Laurence Bon Jour and Ernest", "Sosa"), ("Laurence", "Bonjour")), [True])
        self.assertEqual(self.own("Games: Agency as Art [Précis]", ("C.", "Thi Nguyen"), ("C Thi", "Nguyen")), [True])
        self.assertEqual(self.own("A Book [Précis]", ("", ""), ("Ann", "Lee")), [True])


class Pages(unittest.TestCase):
    def add(self, first, last, title, day, journal="Mind", **extra):
        db.insert_review(dict(dict(book_title=title, book_author_first_name="Ann", book_author_last_name="Writer",
                                   reviewer_first_name=first, reviewer_last_name=last, publication_source=journal,
                                   publication_date=day, entry_type="review", subfield_primary="ethics",
                                   review_link=f"https://example.org/{title}/{last}/{first}/{day}"), **extra))

    def setUp(self):
        self.client = app.app.test_client()
        with closing(db._connect()) as c, c:
            for table in ("reviews", "people_decisions", "person_slugs"):
                c.execute(f"DELETE FROM {table}")
        for i in range(3):
            self.add("Dana", "Ross", f"Book {i}", f"200{i}-01-01")
        self.add("Eve Stone and Dana", "Ross", "A Joint Venture", "2004-01-01")
        self.add("Eve", "Stone", "Solo", "2005-01-01")
        self.add("Dana Q.", "Ross", "Elsewhere", "2004-01-01", journal="Ethics")
        self.add("Dana Q.", "Ross", "Elsewhere 2", "2004-01-01", journal="Ethics")
        for year in (1905, 1906, 1990, 1991):
            self.add("Old", "Name", f"Year {year}", f"{year}-05-01")
        for label in ("Précis", "Author's Reply"):
            self.add("Ann", "Author", f"Mine [{label}]", "2001-01-01", entry_type="symposium", symposium_group="g",
                     book_author_last_name="Author")
        self.add("One", "Only", "Single", "2001-01-01")
        self.rebuild()

    def rebuild(self):
        build_books.rebuild()
        db.invalidate_caches()

    def get(self, slug, status=200):
        res = self.client.get("/reviewer/" + slug)
        self.assertEqual(res.status_code, status, slug)
        return res.get_data(as_text=True) if status == 200 else res.headers.get("Location")

    def decide(self, kind, name, value=""):
        with closing(db._connect()) as c, c:
            c.execute("INSERT INTO people_decisions (kind,name,value) VALUES (?,?,?)", (kind, name, value))
        self.rebuild()

    def test_page(self):
        html = self.get("dana-ross")
        self.assertIn("4 reviews &middot; 2000–2004", html)
        self.assertIn("signed Eve Stone and Dana Ross", html)
        self.assertIn('Listed separately: <a href="/reviewer/dana-q-ross">Dana Q. Ross</a> (2)', html)
        self.assertNotIn("noindex", html)
        self.assertIn("noindex", self.get("eve-stone"))
        self.get("one-only", 404)
        self.get("ann-author", 404)    # only a précis and a reply on their own book
        sitemap = self.client.get("/sitemap-reviewers.xml").get_data(as_text=True)
        self.assertIn("/reviewer/dana-ross<", sitemap)
        self.assertNotIn("/reviewer/eve-stone<", sitemap)

    def test_half_a_century_apart(self):
        self.assertIn("Old Name (1905–1906)", self.get("old-name-to-1906"))
        page = self.get("old-name")
        self.assertIn("2 reviews &middot; 1990–1991", page)
        self.assertIn("may belong to more than one person", page)

    def test_every_person_in_a_row_is_linked(self):
        with closing(db._connect()) as c:
            book = c.execute("SELECT slug FROM books WHERE title='A Joint Venture'").fetchone()[0]
        for url in ("/journal/Mind", "/search?q=Venture", "/book/" + book):
            html = self.client.get(url).get_data(as_text=True)
            self.assertIn('<a href="/reviewer/eve-stone">Eve Stone</a> and <a href="/reviewer/dana-ross">Dana Ross</a>', html, url)
        row = self.client.get("/api/reviews?title=Single").get_json()["reviews"][0]
        self.assertEqual(row["reviewer_parts"], [["One Only", None]])
        self.assertEqual(app.reviewer_parts("A.L. Moe & Jo Li", [("A. L. Moe", "a")]), [["A.L. Moe", "a"], [" & Jo Li", None]])

    def test_decisions_survive_rebuilds(self):
        self.decide("same", "Dana Ross", "Dana Q. Ross")
        self.assertIn("6 reviews", self.get("dana-ross"))
        self.assertTrue(self.get("dana-q-ross", 302).endswith("/reviewer/dana-ross"))
        with closing(db._connect()) as c:
            rid = c.execute("SELECT id FROM reviews WHERE book_title='Book 2'").fetchone()[0]
        self.decide("apart", str(rid), "Leeds")
        self.assertIn("5 reviews", self.get("dana-ross"))
        self.decide("shown", "Eve Stone", "Evan Stone")
        self.assertIn("Reviews by Evan Stone", self.get("eve-stone"))
        self.decide("hide", "Eve Stone")
        self.get("eve-stone", 404)
        self.assertIn("Eve Stone", self.client.get("/search?q=Solo").get_data(as_text=True))

    def test_ids_are_kept_per_name(self):
        reviewer_ids.store(reviewer_ids.rows_for("10.1/x", [("https://openalex.org/A1", "https://orcid.org/0000-1", "Dana Ross"),
                                                             ("https://openalex.org/A2", None, "Eve Stone")]))
        with closing(db._connect()) as c:
            self.assertEqual(c.execute("SELECT name,orcid,author FROM review_author_ids WHERE doi='10.1/x' ORDER BY name").fetchall(),
                             [("dana ross", "0000-1", "A1"), ("eve stone", "", "A2")])
        self.assertEqual(reviewer_ids.rows_for("10.1/y", None), {("10.1/y", "", "", "")})
