"""Hume Studies reviewers come from the Hume Society's archive index.

Project MUSE deposits Hume Studies with Crossref without any author metadata,
so every review arrived with a blank reviewer (55 of them on 2026-11-28). The
society's open index at humesociety.org/hs/ lists each piece with its author
and its MUSE article id, and the id is the tail of the DOI.
"""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import crossref_scraper as cs  # noqa: E402

INDEX = """<ul class='article-list'>
<li class='hume-article-row' data-search='Outside and inside covers'><div class='article-title-wrap'><strong>Outside and inside covers</strong></div>Volume 51, Number 2 (November 2026)<br></li>
<li class='hume-article-row' data-search='x'><div class='article-title-wrap'><strong><a href='https://muse.jhu.edu/article/1008242' target='_blank' rel='noopener'><i>David Hume on Miracles, Evidence, and Probability</i> by William L. Vanderburgh (review)</a></strong> <span class='archive-pdf archive-pdf-disabled'>Article PDF (Membership required)</span></div>Nathan Rockwood<br>Volume 51, Number 2 (November 2026)<br>pp. 439&ndash;443<br>DOI: <a href='https://doi.org/ 10.1353/hms.2026.a1008242'> 10.1353/hms.2026.a1008242</a></li>
<li class='hume-article-row' data-search='y'><div class='article-title-wrap'><strong><a href='https://muse.jhu.edu/article/383318' target='_blank'><i>A Treatise of Human Nature</i> (review)</a></strong></div>Terence Penelhum<br>Volume 26, Number 2 (November 2000)<br>pp. 339&ndash;343</li>
<li class='hume-article-row' data-search='z'><div class='article-title-wrap'><strong><a href='https://muse.jhu.edu/article/385506'><i>Reid on Ethics</i> (review)</a></strong></div>Charles L. Griswold, Jr.<br>Volume 25<br></li>
</ul>"""


def rec(doi, reviewer=""):
    return {"Publication Source": "Hume Studies", "DOI": doi, "Book Title": "A Book",
            "Reviewer First Name": "", "Reviewer Last Name": reviewer}


class ParseIndex(unittest.TestCase):
    def test_reviewers_are_keyed_by_muse_id(self):
        got = cs.parse_hume_society_index(INDEX)
        self.assertEqual(got["1008242"], ("Nathan", "Rockwood"))
        self.assertEqual(got["383318"], ("Terence", "Penelhum"))

    def test_front_matter_with_no_author_is_skipped(self):
        self.assertEqual(len(cs.parse_hume_society_index(INDEX)), 3)

    def test_a_generational_suffix_stays_on_the_surname(self):
        self.assertEqual(cs.parse_hume_society_index(INDEX)["385506"], ("Charles L.", "Griswold Jr"))


class FillReviewers(unittest.TestCase):
    def fill(self, records):
        cs.fill_hume_studies_reviewers(records, fetch=lambda: INDEX)
        return records

    def test_a_blank_reviewer_is_filled_from_the_index(self):
        r = self.fill([rec("10.1353/hms.2026.a1008242")])[0]
        self.assertEqual((r["Reviewer First Name"], r["Reviewer Last Name"]), ("Nathan", "Rockwood"))

    def test_a_reviewer_we_already_have_is_left_alone(self):
        r = self.fill([rec("10.1353/hms.2026.a1008242", reviewer="Someone")])[0]
        self.assertEqual(r["Reviewer Last Name"], "Someone")

    def test_an_unlisted_review_stays_blank(self):
        r = self.fill([rec("10.1353/hms.2026.a999")])[0]
        self.assertEqual(r["Reviewer Last Name"], "")

    def test_the_index_is_not_fetched_when_nothing_needs_it(self):
        def boom():
            raise AssertionError("fetched")
        cs.fill_hume_studies_reviewers([rec("10.1353/hms.2026.a1008242", reviewer="Rockwood"),
                                        {"Publication Source": "Mind", "DOI": "10.1093/x",
                                         "Reviewer Last Name": ""}], fetch=boom)

    def test_a_failed_fetch_leaves_the_records_as_they_were(self):
        def down():
            raise OSError("no network")
        recs = [rec("10.1353/hms.2026.a1008242")]
        cs.fill_hume_studies_reviewers(recs, fetch=down)
        self.assertEqual(recs[0]["Reviewer Last Name"], "")


if __name__ == "__main__":
    unittest.main()
