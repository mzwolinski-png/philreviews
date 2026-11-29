"""The import's Crossref DOI resolver must not hand a review somebody else's DOI.

Accepting on a title match alone gave reviews the DOI of the book itself, of
another journal's review of the same book, or of a sibling piece in the same
symposium -- and when that DOI was already in the index the review was dropped
as a duplicate."""
import os, sqlite3, sys, unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import pi_import as pi


def item(doi, title, volume='', page='', authors=(), type_='journal-article', journal='Mind'):
    return {'DOI': doi, 'title': [title], 'volume': volume, 'page': page, 'type': type_,
            'container-title': [journal],
            'author': [{'given': g, 'family': f} for g, f in authors]}


class PickCrossrefMatch(unittest.TestCase):
    def pick(self, items, **kw):
        args = dict(title='The Sweep of Probability', volume='101', page_start='395',
                    reviewer_last='Urbach', journal_name='Mind', issn_filtered=True)
        args.update(kw)
        return pi._pick_crossref_match(items, **args)

    def test_title_alone_is_not_enough(self):
        self.assertIsNone(self.pick([item('10.1/x', 'The Sweep of Probability')]))

    def test_accepts_title_with_matching_volume_and_page(self):
        self.assertEqual(self.pick([item('10.1/x', 'The Sweep of Probability', '101', '395-398')]), '10.1/x')

    def test_rejects_another_reviewers_piece(self):
        # same journal, same book, different reviewer: a sibling review or a reply
        self.assertIsNone(self.pick([item('10.1/x', 'The Sweep of Probability', '101', '',
                                          authors=[('David', 'Miller')])]))

    def test_accepts_when_the_reviewer_wrote_it(self):
        self.assertEqual(self.pick([item('10.1/x', 'The Sweep of Probability',
                                         authors=[('Peter', 'Urbach')])]), '10.1/x')

    def test_rejects_a_different_volume_or_page(self):
        self.assertIsNone(self.pick([item('10.1/x', 'The Sweep of Probability', '34', '395',
                                          authors=[('Peter', 'Urbach')])]))
        self.assertIsNone(self.pick([item('10.1/x', 'The Sweep of Probability', '101', '12-13',
                                          authors=[('Peter', 'Urbach')])]))

    def test_page_start_is_compared_whole(self):
        # '39' is a substring of '395-398' but not the same first page
        self.assertIsNone(self.pick([item('10.1/x', 'The Sweep of Probability', '', '395-398')],
                                    volume='', page_start='39', reviewer_last=''))

    def test_rejects_the_book_itself(self):
        self.assertIsNone(self.pick([item('10.4324/9781315830223', 'The Sweep of Probability',
                                          authors=[('Peter', 'Urbach')], type_='book')]))

    def test_without_an_issn_filter_the_journal_must_match(self):
        other = item('10.1/x', 'The Sweep of Probability', '101', '395', journal='Philosophical Books')
        self.assertIsNone(self.pick([other], issn_filtered=False))
        same = item('10.1/y', 'The Sweep of Probability', '101', '395', journal='Mind')
        self.assertEqual(self.pick([same], issn_filtered=False), '10.1/y')

    def test_one_word_title_inside_a_longer_one_is_not_a_match(self):
        self.assertIsNone(self.pick([item('10.1/x', 'Probability and Evidence', '101', '395')],
                                    title='Probability'))


    def test_shared_stopwords_do_not_make_titles_agree(self):
        # 'The Concept of Probability' / 'The Concept of Justice' share 3 of 4 words
        self.assertIsNone(self.pick([item('10.1/x', 'The Concept of Justice', '101', '395')],
                                    title='The Concept of Probability'))

    def test_reworded_title_still_agrees(self):
        self.assertEqual(self.pick([item('10.1/x', 'Moral Education: Theory and Practice', '101', '395')],
                                   title='Moral Education in Theory and Practice'), '10.1/x')

    def test_journal_names_compare_without_accents(self):
        it = item('10.1/x', 'The Sweep of Probability', '101', '395', journal='Nous')
        self.assertEqual(self.pick([it], journal_name='Noûs', issn_filtered=False), '10.1/x')


class DoiHolder(unittest.TestCase):
    def setUp(self):
        self.conn = sqlite3.connect(':memory:')
        self.conn.execute("CREATE TABLE reviews (doi TEXT, reviewer_last_name TEXT)")
        self.conn.execute("INSERT INTO reviews VALUES ('10.1/x', 'Miller')")
        self.conn.execute("INSERT INTO reviews VALUES ('10.1/blank', '')")

    def test_same_reviewer_is_the_same_review(self):
        self.assertEqual(pi._doi_holder(self.conn, '10.1/x', 'Miller'), 'same')

    def test_another_reviewer_holds_the_doi(self):
        self.assertEqual(pi._doi_holder(self.conn, '10.1/x', 'Urbach'), 'other')

    def test_unknown_reviewer_counts_as_same(self):
        self.assertEqual(pi._doi_holder(self.conn, '10.1/blank', 'Urbach'), 'same')
        self.assertEqual(pi._doi_holder(self.conn, '10.1/x', ''), 'same')

    def test_doi_not_in_the_index(self):
        self.assertIsNone(pi._doi_holder(self.conn, '10.1/none', 'Urbach'))


if __name__ == '__main__':
    unittest.main()
