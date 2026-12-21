"""The language filter and best-match ordering (2026-12-21)."""
import os
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import assign_languages as al
import build_books
import db

TABLE = {"Die Zeit": "de", "Dialogue": ["en", "fr"]}


class LanguageOf(unittest.TestCase):
    def test_journal_decides_not_the_title(self):
        self.assertEqual(al.language_of("Mind", "Die Welt als Wille und Vorstellung", TABLE), "en")
        self.assertEqual(al.language_of("Die Zeit", "The Right to Sex", TABLE), "de")

    def test_title_decides_only_for_journals_in_several_languages(self):
        self.assertEqual(al.language_of("Dialogue", "Le droit et la justice", TABLE), "fr")
        self.assertEqual(al.language_of("Dialogue", "The Limits of Reason", TABLE), "en")
        # a German title says nothing about which of the two was used
        self.assertEqual(al.language_of("Dialogue", "Die Frage nach dem Ding", TABLE), "und")
        self.assertEqual(al.language_of("Dialogue", "Spinoza", TABLE), "und")

    def test_unlisted_foreign_name_is_not_assumed_english(self):
        self.assertEqual(al.language_of("Revista Nueva de Filosofía", "Kant", TABLE), "und")
        self.assertEqual(al.language_of("", "Kant", TABLE), "und")

    def test_vocabulary_settles_titles_without_small_words(self):
        vocab = al.learn_vocabulary(["la phénoménologie et la perception"] * 40
                                    + ["the theory of knowledge"] * 40)
        self.assertEqual(al.language_of("Dialogue", "Phénoménologie", TABLE, vocab), "fr")
        self.assertEqual(al.language_of("Dialogue", "Heidegger", TABLE, vocab), "und")

    def test_every_language_in_the_table_has_a_name_on_the_page(self):
        with open(os.path.join(ROOT, "static", "app.js"), encoding="utf-8") as f:
            names = f.read().split("LANGUAGE_NAMES = {")[1].split("};")[0]
        for value in al.load_table().values():
            for code in [value] if isinstance(value, str) else value:
                self.assertIn(f"{code}: ", names)


class Search(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._orig = db.DB_PATH
        db.DB_PATH = os.path.join(self.tmp, "t.db")
        db.init_db()
        db.invalidate_caches()
        rows = [
            ("Republic", "Plato", "", "Ann", "Old", "Mind", "1990-01-01"),
            ("Republic", "Plato", "", "Bob", "Older", "Mind", "1980-01-01"),
            ("Republic of Letters", "Dena", "Goodman", "Cy", "New", "Mind", "2020-01-01"),
            ("Plato's Republic: A Study", "Stanley", "Rosen", "Di", "Newer", "Mind", "2021-01-01"),
            ("On Being", "Eve", "Smith", "Flo", "Republic", "Mind", "2024-01-01"),
            ("Something Else", "Gil", "Jones", "Hal", "Newest", "The New Republic", "2026-01-01"),
            ("Der Staat", "Plato", "", "Ida", "Zeit", "Die Zeit", "2022-01-01"),
        ]
        for i, (t, af, al_, rf, rl, src, d) in enumerate(rows):
            db.insert_review({"book_title": t, "book_author_first_name": af,
                              "book_author_last_name": al_, "reviewer_first_name": rf,
                              "reviewer_last_name": rl, "publication_source": src,
                              "publication_date": d, "review_link": f"https://x.org/{i}",
                              "entry_type": "review"})
        build_books.rebuild()
        db.invalidate_caches()

    def tearDown(self):
        db.DB_PATH = self._orig
        db.invalidate_caches()
        shutil.rmtree(self.tmp)

    def titles(self, **kw):
        return [r["book_title"] for r in db.search_reviews(**kw)["reviews"]]

    def test_best_match_first(self):
        self.assertEqual(self.titles(q="republic", sort="relevance"),
                         ["Republic", "Republic", "Republic of Letters",
                          "Plato's Republic: A Study", "On Being", "Something Else"])

    def test_same_results_whatever_the_order(self):
        self.assertEqual(sorted(self.titles(q="republic", sort="relevance")),
                         sorted(self.titles(q="republic", sort="date")))

    def test_relevance_without_words_is_newest_first(self):
        self.assertEqual(self.titles(sort="relevance"), self.titles(sort="date"))

    def test_the_last_word_may_be_cut_short(self):
        self.assertEqual(self.titles(q="goodm"), ["Republic of Letters"])
        self.assertEqual(self.titles(q="rosen stud"), ["Plato's Republic: A Study"])
        self.assertEqual(self.titles(q="stud rosen"), [])      # only the last word

    def test_whole_words_come_before_longer_ones(self):
        # "new" is a reviewer's whole surname, and starts two others
        found = [r["reviewer_last_name"]
                 for r in db.search_reviews(q="new", sort="relevance")["reviews"]]
        self.assertEqual(found[0], "New")
        self.assertEqual(sorted(found), ["New", "Newer", "Newest"])

    def test_a_short_ending_is_not_extended(self):
        self.assertEqual(db._fts_escape("Kant's"), '"Kant\'s"')
        self.assertEqual(db._fts_escape("on be"), '"on" "be"')
        self.assertEqual(db._fts_escape("rawl"), '"rawl"*')

    def test_odd_queries_do_not_fail(self):
        for q in ("rawl*", "...", "c++", "100%", "_", '"', "עיון", "a:b", "(", "*"):
            db.search_reviews(q=q, sort="relevance")

    def test_rebuild_stamps_languages_and_the_filter_uses_them(self):
        self.assertEqual(self.titles(languages=["de"]), ["Der Staat"])
        self.assertEqual(db.search_reviews(languages=["en", "de"])["total"], 7)
        self.assertEqual({x["code"] for x in db.get_metadata()["languages"]}, {"en", "de"})

    def test_a_hand_correction_survives_a_rebuild(self):
        with db._connect() as conn:
            conn.execute("UPDATE reviews SET language = 'fr' WHERE book_title = 'On Being'")
        build_books.rebuild()
        db.invalidate_caches()
        self.assertEqual(self.titles(languages=["fr"]), ["On Being"])


if __name__ == "__main__":
    unittest.main()
