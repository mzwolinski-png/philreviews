"""An arriving DOI attaches to the review we already hold without one.

TOC-alert reviews are often entered by hand before the publisher deposits with
Crossref, and the Philosopher's Index carries no DOIs. Insert dedupe was by DOI
and link only, so the Crossref record for the same review later went in as a
second row. Measured 2026-09-25: about 500 such pairs across the database.
"""
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import db as real_db  # noqa: E402

SEARCH = "https://www.google.com/search?q=%22Democracy+Despite+Itself%22"


def rec(**kw):
    base = {"publication_source": "Political Theory",
            "book_title": "Democracy Despite Itself: Liberal Constitutionalism and Militant Democracy",
            "book_author_first_name": "Benjamin A.", "book_author_last_name": "Schupmann",
            "reviewer_first_name": "Eraldo", "reviewer_last_name": "Souza dos Santos",
            "publication_date": "2026-09-01", "access_type": "Restricted",
            "entry_type": "review"}
    base.update(kw)
    return base


class AttachDoi(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._orig = real_db.DB_PATH
        real_db.DB_PATH = os.path.join(self.tmp, "t.db")
        real_db.init_db()
        # the hand-entered row: no DOI, a search link standing in
        real_db.insert_review(rec(review_link=SEARCH, doi=None))

    def tearDown(self):
        real_db.DB_PATH = self._orig
        shutil.rmtree(self.tmp)

    def rows(self):
        c = sqlite3.connect(real_db.DB_PATH)
        return c.execute("SELECT doi, review_link FROM reviews").fetchall()

    def test_crossref_record_attaches_instead_of_duplicating(self):
        real_db.insert_reviews([rec(doi="10.1177/x1", review_link="https://doi.org/10.1177/x1")])
        self.assertEqual(self.rows(), [("10.1177/x1", "https://doi.org/10.1177/x1")])

    def test_single_insert_path_attaches_too(self):
        """The weekly delta uses insert_review, the full scrape insert_reviews."""
        real_db.insert_review(rec(doi="10.1177/x1", review_link="https://doi.org/10.1177/x1"))
        self.assertEqual(len(self.rows()), 1)

    def test_case_and_curly_apostrophes_do_not_defeat_the_match(self):
        """The PI rows that doubled up differed from Crossref by exactly this."""
        real_db.insert_review(rec(book_title="Marx's Ethical Vision", reviewer_last_name="Keller",
                                  review_link="https://ebsco.com/x", doi=None))
        real_db.insert_reviews([rec(book_title="MARX’S ETHICAL VISION", reviewer_last_name="Keller",
                                    doi="10.1515/x5", review_link="https://doi.org/10.1515/x5")])
        self.assertEqual(len(self.rows()), 2)  # the Schupmann row plus one Marx row
        c = sqlite3.connect(real_db.DB_PATH)
        self.assertEqual(c.execute("SELECT doi FROM reviews WHERE reviewer_last_name='Keller'")
                         .fetchall(), [("10.1515/x5",)])

    def test_a_different_book_with_the_same_prefix_is_not_merged(self):
        """One reviewer can review several 'Rudolf Carnap: ...' volumes for one journal."""
        real_db.insert_reviews([rec(book_title="Democracy Despite Itself: A Different Subtitle",
                                    doi="10.1177/x2", review_link="https://doi.org/10.1177/x2")])
        self.assertEqual(len(self.rows()), 2)

    def test_a_different_reviewer_is_a_different_review(self):
        real_db.insert_reviews([rec(reviewer_last_name="Kirshner", doi="10.1177/x3",
                                    review_link="https://doi.org/10.1177/x3")])
        self.assertEqual(len(self.rows()), 2)

    def test_symposium_pieces_are_never_merged(self):
        real_db.insert_reviews([rec(entry_type="symposium", doi="10.1177/x4",
                                    review_link="https://doi.org/10.1177/x4")])
        self.assertEqual(len(self.rows()), 2)

    def test_a_real_existing_link_is_kept(self):
        c = sqlite3.connect(real_db.DB_PATH)
        c.execute("UPDATE reviews SET review_link='https://journal.example/review/9'")
        c.commit()
        real_db.insert_reviews([rec(doi="10.1177/x1", review_link="https://doi.org/10.1177/x1")])
        self.assertEqual(self.rows(), [("10.1177/x1", "https://journal.example/review/9")])



class DoiCase(unittest.TestCase):
    """Crossref returns 10.1017/s0034..., a publisher's TOC shows 10.1017/S0034..."""
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._orig = real_db.DB_PATH
        real_db.DB_PATH = os.path.join(self.tmp, "t.db")
        real_db.init_db()

    def tearDown(self):
        real_db.DB_PATH = self._orig
        shutil.rmtree(self.tmp)

    def test_upper_and_lower_case_doi_are_one_review(self):
        real_db.insert_review(rec(doi="10.1017/S0034412526101917",
                                  review_link="https://doi.org/10.1017/S0034412526101917"))
        real_db.insert_reviews([rec(doi="10.1017/s0034412526101917",
                                    review_link="https://doi.org/10.1017/s0034412526101917")])
        c = sqlite3.connect(real_db.DB_PATH)
        self.assertEqual(c.execute("SELECT doi FROM reviews").fetchall(),
                         [("10.1017/s0034412526101917",)])

    def test_doi_exists_ignores_case(self):
        real_db.insert_review(rec(doi="10.1017/s0034412526101917", review_link="x"))
        self.assertTrue(real_db.doi_exists("10.1017/S0034412526101917"))


class SecondDoi(unittest.TestCase):
    """A publisher re-registers its back catalogue under new DOIs (HOPOS, 2026-10-11)."""
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._orig = real_db.DB_PATH
        real_db.DB_PATH = os.path.join(self.tmp, "t.db")
        real_db.init_db()
        real_db.insert_review(rec(doi="10.2307/26554889", review_link="https://doi.org/10.2307/26554889",
                                  publication_date="2016-03-01"))

    def tearDown(self):
        real_db.DB_PATH = self._orig
        shutil.rmtree(self.tmp)

    def count(self):
        return sqlite3.connect(real_db.DB_PATH).execute("SELECT COUNT(*) FROM reviews").fetchone()[0]

    def test_the_same_review_under_a_new_doi_is_not_added_again(self):
        real_db.insert_reviews([rec(doi="10.1086/685565", review_link="https://doi.org/10.1086/685565",
                                    publication_date="2016-03-01", book_author_last_name="")])
        self.assertEqual(self.count(), 1)
        # the copy we had, with its book author, is the one kept
        c = sqlite3.connect(real_db.DB_PATH)
        self.assertEqual(c.execute("SELECT doi, book_author_last_name FROM reviews").fetchone(),
                         ("10.2307/26554889", "Schupmann"))

    def test_single_insert_path_too(self):
        real_db.insert_review(rec(doi="10.1086/685565", review_link="https://doi.org/10.1086/685565",
                                  publication_date="2016-03-01"))
        self.assertEqual(self.count(), 1)

    def test_a_return_to_the_book_years_later_is_a_new_review(self):
        real_db.insert_reviews([rec(doi="10.1086/999999", review_link="https://doi.org/10.1086/999999",
                                    publication_date="2024-03-01")])
        self.assertEqual(self.count(), 2)

    def test_a_different_reviewer_under_a_new_doi_is_a_new_review(self):
        real_db.insert_reviews([rec(doi="10.1086/685566", review_link="https://doi.org/10.1086/685566",
                                    publication_date="2016-03-01", reviewer_last_name="Goldberg")])
        self.assertEqual(self.count(), 2)


class NoReviewer(unittest.TestCase):
    """Project MUSE re-deposited Hume Studies' back catalogue with no author
    metadata (2026-11-28). A record without a reviewer could never attach, so
    35 reviews already held from an index, with their reviewers, went in again."""
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._orig = real_db.DB_PATH
        real_db.DB_PATH = os.path.join(self.tmp, "t.db")
        real_db.init_db()
        real_db.insert_review(hume(reviewer_first_name="Eric", reviewer_last_name="Steinberg",
                                   review_link="https://ebsco.com/h1", doi=None))

    def tearDown(self):
        real_db.DB_PATH = self._orig
        shutil.rmtree(self.tmp)

    def all(self):
        c = sqlite3.connect(real_db.DB_PATH)
        return c.execute("SELECT doi, review_link, reviewer_last_name FROM reviews ORDER BY id").fetchall()

    def test_an_authorless_record_attaches_to_the_one_review_we_hold(self):
        real_db.insert_reviews([hume(doi="10.1353/hms.2011.0100",
                                     review_link="https://doi.org/10.1353/hms.2011.0100")])
        self.assertEqual(self.all(), [("10.1353/hms.2011.0100",
                                       "https://doi.org/10.1353/hms.2011.0100", "Steinberg")])

    def test_a_year_out_is_still_the_same_review(self):
        """An index dates an issue by cover year, the publisher by release."""
        real_db.insert_review(hume(doi="10.1353/hms.2011.0100", publication_date="1984-01-01",
                                   review_link="https://doi.org/10.1353/hms.2011.0100"))
        self.assertEqual(len(self.all()), 1)

    def test_a_review_from_another_decade_is_not_the_same_review(self):
        real_db.insert_reviews([hume(doi="10.1353/hms.2011.0100", publication_date="1999-04-01",
                                     review_link="https://doi.org/10.1353/hms.2011.0100")])
        self.assertEqual(len(self.all()), 2)

    def test_two_candidates_are_left_alone(self):
        real_db.insert_review(hume(reviewer_first_name="Annette", reviewer_last_name="Baier",
                                   review_link="https://ebsco.com/h2", doi=None))
        real_db.insert_reviews([hume(doi="10.1353/hms.2011.0100",
                                     review_link="https://doi.org/10.1353/hms.2011.0100")])
        self.assertEqual(len(self.all()), 3)

    def test_another_journal_is_not_touched(self):
        real_db.insert_reviews([hume(publication_source="Mind", doi="10.1093/mind/x",
                                     review_link="https://doi.org/10.1093/mind/x")])
        self.assertEqual(len(self.all()), 2)


def hume(**kw):
    base = {"publication_source": "Hume Studies",
            "book_title": "Hume's Philosophy of Common Life",
            "book_author_first_name": "Donald W.", "book_author_last_name": "Livingston",
            "reviewer_first_name": "", "reviewer_last_name": "",
            "publication_date": "1985-04-01", "access_type": "Restricted",
            "entry_type": "review"}
    base.update(kw)
    return base


if __name__ == "__main__":
    unittest.main()
