"""The import's matching step decides whether a record is a review we already
hold. It used to decide on journal and title alone -- and "title" meant one
inside the other, so a held row called "Essays" or "Ethics" matched every
import title containing the word. Each such record was then dropped as already
held, after overwriting the held row's reviewer and book author with its own.
Found 2026-11-29: about 7,300 reviews never added, e.g. Consuelo Preti on
"Themes from G. E. Moore" (Philosophical Quarterly, 2009), matched to a 1955
review titled "Essays"."""
import os, shutil, sqlite3, sys, tempfile, unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
import db as real_db  # noqa: E402
import pi_import as pi  # noqa: E402


def held(**kw):
    base = {'id': 1, 'book_title': 'Themes from G. E. Moore: New Essays in Epistemology and Ethics',
            'book_author_first_name': 'Susana', 'book_author_last_name': 'Nuccetelli',
            'reviewer_first_name': 'Consuelo', 'reviewer_last_name': 'Preti',
            'publication_source': 'The Philosophical Quarterly', 'publication_date': '2009-07-01'}
    base.update(kw)
    return base


def record(**kw):
    base = {'book_title': 'Themes from G. E. Moore: New Essays in Epistemology and Ethics',
            'book_author_first': 'Susana', 'book_author_last': 'Nuccetelli',
            'reviewer_first': 'Consuelo', 'reviewer_last': 'Preti',
            'journal_name': 'The Philosophical Quarterly', 'pub_date': '2009-07-01'}
    base.update(kw)
    return base


class FindMatch(unittest.TestCase):
    def match(self, rec, *cands):
        found, _ = pi._find_match(rec, list(cands))
        return found and found['id']

    def test_the_same_review_matches(self):
        self.assertEqual(self.match(record(), held()), 1)

    def test_a_one_word_title_does_not_swallow_longer_ones(self):
        self.assertIsNone(self.match(record(), held(book_title='Essays', reviewer_last_name='Janaway',
                                                    publication_date='1955-07-01')))
        self.assertIsNone(self.match(record(), held(book_title='Essays')))

    def test_another_reviewer_of_the_same_book_is_another_review(self):
        self.assertIsNone(self.match(record(reviewer_first='Thomas', reviewer_last='Baldwin'), held()))

    def test_the_same_reviewer_years_later_is_another_review(self):
        self.assertIsNone(self.match(record(pub_date='2016-01-01'), held()))

    def test_a_date_a_year_or_two_out_is_the_same_review(self):
        """An index dates by cover year, a publisher by release."""
        self.assertEqual(self.match(record(pub_date='2010-01-01'), held()), 1)
        self.assertEqual(self.match(record(pub_date='2011-01-01'), held()), 1)

    def test_surname_variants_are_the_same_reviewer(self):
        for ours, theirs in (('Lienhard, S.J.', 'Lienhard'), ('Cosker-Rowland', 'Rowland'), ('King\u2010Farlow', 'Farlow'),
                             ('Nys', 'De Nys'), ('García Rodríguez', 'Garcia Rodriguez'),
                             ('Hitiinger', 'Hittinger')):
            self.assertEqual(self.match(record(reviewer_last=theirs),
                                        held(reviewer_last_name=ours)), 1, (ours, theirs))

    def test_a_notice_signed_with_initials_is_its_reviewers(self):
        """The Review of Metaphysics signed its short notices 'J. M. V.'."""
        initials = held(reviewer_first_name='J. M.', reviewer_last_name='V.')
        self.assertEqual(self.match(record(reviewer_first='Joseph Michael', reviewer_last='Vertin'), initials), 1)
        self.assertEqual(self.match(record(reviewer_first='Joseph', reviewer_last='Vertin'), initials), 1)
        self.assertIsNone(self.match(record(reviewer_first='Harold A', reviewer_last='Durfee'), initials))
        self.assertIsNone(self.match(record(reviewer_first='John', reviewer_last='Mavrodes'), initials))

    def test_a_surname_inside_another_is_not_the_same_reviewer(self):
        for ours, theirs in (('Chang', 'Chan'), ('Mullis', 'Li'), ('Madigan', 'Gan')):
            self.assertIsNone(self.match(record(reviewer_last=theirs),
                                         held(reviewer_last_name=ours)), (ours, theirs))

    def test_a_near_surname_with_another_first_name_is_someone_else(self):
        self.assertIsNone(self.match(record(reviewer_first='Mark', reviewer_last='Johnston'),
                                     held(reviewer_first_name='Robert', reviewer_last_name='Johnson')))

    def test_the_candidate_by_this_reviewer_is_chosen_over_a_sibling(self):
        self.assertEqual(self.match(record(), held(id=7, reviewer_last_name='Baldwin'), held(id=8)), 8)

    def test_a_held_row_with_no_reviewer_matches_and_says_so(self):
        found, gap = pi._find_match(record(), [held(reviewer_first_name='', reviewer_last_name='')])
        self.assertEqual((found['id'], gap), (1, True))
        self.assertFalse(pi._find_match(record(), [held()])[1])


class StageMatch(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._db, self._pi = real_db.DB_PATH, pi.DB_PATH
        real_db.DB_PATH = pi.DB_PATH = os.path.join(self.tmp, "t.db")
        real_db.init_db()
        self.c = sqlite3.connect(pi.DB_PATH)
        self.c.row_factory = sqlite3.Row
        pi.init_staging(self.c)

    def tearDown(self):
        self.c.close()
        real_db.DB_PATH, pi.DB_PATH = self._db, self._pi
        shutil.rmtree(self.tmp)

    def hold(self, **kw):
        h = held(**kw)
        h.pop('id')
        cur = self.c.execute(
            "INSERT INTO reviews (%s) VALUES (%s)" % (", ".join(h), ", ".join("?" * len(h))), list(h.values()))
        self.c.commit()
        return cur.lastrowid

    def stage(self, an, **kw):
        r = record(**kw)
        self.c.execute("INSERT INTO pi_staging (an, %s) VALUES (?, %s)" % (", ".join(r), ", ".join("?" * len(r))),
                       [an] + list(r.values()))
        self.c.commit()

    def run_match(self):
        with open(os.devnull, "w") as quiet:
            out, sys.stdout = sys.stdout, quiet
            try:
                pi.stage_match()
            finally:
                sys.stdout = out
        return {r['an']: (r['status'], r['match_id']) for r in self.c.execute("SELECT * FROM pi_staging")}

    def review(self, rid):
        return self.c.execute("SELECT * FROM reviews WHERE id = ?", (rid,)).fetchone()

    def test_a_second_reviewer_is_left_to_be_added_and_overwrites_nothing(self):
        rid = self.hold()
        self.stage('a1')
        self.stage('a2', reviewer_first='Thomas', reviewer_last='Baldwin')
        got = self.run_match()
        self.assertEqual(got['a1'], ('matched', rid))
        self.assertEqual(got['a2'], ('unmatched', None))
        self.assertEqual(self.review(rid)['reviewer_last_name'], 'Preti')

    def test_a_held_name_is_never_replaced(self):
        rid = self.hold(book_author_first_name='Susana', book_author_last_name='Nuccetelli')
        self.stage('a1', reviewer_first='C.', reviewer_last='Preti',
                   book_author_first='Gary', book_author_last='Seay')   # the co-editor
        self.assertEqual(self.run_match()['a1'], ('matched', rid))
        r = self.review(rid)
        self.assertEqual((r['reviewer_first_name'], r['book_author_last_name']), ('Consuelo', 'Nuccetelli'))

    def test_blank_names_are_filled(self):
        rid = self.hold(reviewer_first_name='', reviewer_last_name='',
                        book_author_first_name='', book_author_last_name='')
        self.stage('a1')
        self.assertEqual(self.run_match()['a1'], ('matched', rid))
        r = self.review(rid)
        self.assertEqual((r['reviewer_first_name'], r['reviewer_last_name'], r['book_author_last_name']),
                         ('Consuelo', 'Preti', 'Nuccetelli'))

    def test_two_reviewers_claiming_one_unsigned_row_are_both_kept(self):
        rid = self.hold(reviewer_first_name='', reviewer_last_name='')
        self.stage('a1')
        self.stage('a2', reviewer_first='Thomas', reviewer_last='Baldwin')
        got = self.run_match()
        self.assertEqual((got['a1'][0], got['a2'][0]), ('unmatched', 'unmatched'))
        self.assertEqual(self.review(rid)['reviewer_last_name'], '')


if __name__ == "__main__":
    unittest.main()
