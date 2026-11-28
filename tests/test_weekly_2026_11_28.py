"""Parser and detector faults found in the weekly review of 2026-11-28."""
import os
import shutil
import sqlite3
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import crossref_parsing as cp  # noqa: E402
import db as real_db  # noqa: E402
import integrity_check as ic  # noqa: E402
import perlentaucher_scraper as pt  # noqa: E402


class FootnoteMark(unittest.TestCase):
    """Philosophia Mathematica hangs a footnote mark on the author's name."""
    def test_mark_is_not_part_of_the_surname(self):
        r = cp.parse_review_title(
            "Penelope Maddy∗\n   <i>A Plea for Natural Philosophy and Other Essays</i>")
        self.assertEqual((r["book_author_first"], r["book_author_last"]), ("Penelope", "Maddy"))
        self.assertEqual(r["book_title"], "A Plea for Natural Philosophy and Other Essays")

    def test_plain_asterisk_and_dagger(self):
        for mark in ("*", "†", "‡"):
            r = cp.parse_review_title(f"Penelope Maddy{mark} <i>A Plea for Natural Philosophy</i>")
            self.assertEqual(r["book_author_last"], "Maddy", mark)


class EditedByReview(unittest.TestCase):
    """Project MUSE: 'Title ed. by A and B (review)'."""
    T = ("The Scottish Enlightenment: Human Nature, Social Theory and Moral Philosophy. "
         "Essays in Honor of Christopher J. Berry ed. by R. J. W. Mills and Craig Smith (review)")

    def test_the_editor_marker_is_not_left_on_the_title(self):
        r = cp.parse_review_title(self.T)
        self.assertEqual(r["book_title"],
                         "The Scottish Enlightenment: Human Nature, Social Theory and Moral "
                         "Philosophy. Essays in Honor of Christopher J. Berry")
        self.assertEqual((r["book_author_first"], r["book_author_last"]), ("R. J. W.", "Mills"))
        self.assertTrue(r["is_edited_volume"])

    def test_translated_by_and_comma_forms(self):
        r = cp.parse_review_title("Hume's Essays, edited by Jane Doe (review)")
        self.assertEqual((r["book_title"], r["book_author_last"]), ("Hume's Essays", "Doe"))
        r = cp.parse_review_title("Dialogues trans. by Jane Doe (review)")
        self.assertEqual(r["book_title"], "Dialogues")

    def test_a_title_that_ends_in_a_real_word_is_untouched(self):
        r = cp.parse_review_title("The Sceptical Realism of David Hume by John P. Wright (review)")
        self.assertEqual(r["book_title"], "The Sceptical Realism of David Hume")


def article(title, refs, abstract="We argue that ..."):
    return {"type": "journal-article", "title": [title], "abstract": abstract,
            "reference-count": refs, "author": [{"given": "A", "family": "B"}]}


class ArticlesWithColonTitles(unittest.TestCase):
    """Online-first articles carry no page range, so the long-article gate
    never fires and 'Phrase: Subtitle' read as 'Author: Title'."""
    def test_bitcoin_article_is_not_a_review(self):
        self.assertFalse(cp.is_book_review(article(
            "Bitcoin as Private Fiat: The Regression Theorem and the Limits of "
            "Nonanchored Digital Assets", 32), "all"))

    def test_constitutivism_article_is_not_a_review(self):
        self.assertFalse(cp.is_book_review(article(
            "Existentialist Constitutivism: Sartrean Authenticity and Kantian Synthesis", 70), "all"))

    def test_a_phrase_with_a_lowercase_word_is_not_a_name(self):
        self.assertFalse(cp._looks_like_author_name("Bitcoin as Private Fiat"))

    def test_an_ism_is_not_a_surname(self):
        self.assertFalse(cp._looks_like_author_name("Existentialist Constitutivism"))

    def test_real_names_still_pass(self):
        for name in ("Dale Jamieson", "J. Baird Callicott", "Ludwig von Mises",
                     "Mary Anne Warren", "Simone de Beauvoir", "A. W. Moore",
                     "Holmes Rolston III", "Bryan G. Norton and Michael Hutchins",
                     "John of Salisbury", "Ngugi wa Thiong'o",
                     "Peter d’Hoine and Marije Martijn",
                     "Michael Stocker with Elizabeth Hegeman"):
            self.assertTrue(cp._looks_like_author_name(name), name)

    def test_author_colon_title_review_is_still_admitted(self):
        self.assertTrue(cp.is_book_review(
            {"type": "journal-article", "author": [{"given": "A", "family": "B"}],
             "title": ["Dale Jamieson: Reason in a Dark Time"], "reference-count": 2}, "all"))


class MuseTitlesAreVerbatim(unittest.TestCase):
    """Project MUSE deposits "<Book Title> (review)", so an authorless MUSE row
    holds the book's own title. The integrity check read "Adam Smith's
    Marketplace of Life" as Adam Smith's book "Marketplace of Life"."""
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self._orig = real_db.DB_PATH
        real_db.DB_PATH = os.path.join(self.tmp, "t.db")
        real_db.init_db()

    def tearDown(self):
        real_db.DB_PATH = self._orig
        shutil.rmtree(self.tmp)

    def add(self, title, doi, source="Hume Studies"):
        real_db.insert_review({
            "publication_source": source, "book_title": title,
            "book_author_first_name": "", "book_author_last_name": "",
            "reviewer_first_name": "Ryan", "reviewer_last_name": "Hanley",
            "publication_date": "2004-04-01", "access_type": "Restricted",
            "review_link": "https://doi.org/" + doi, "doi": doi, "entry_type": "review"})

    def row(self, doi):
        c = sqlite3.connect(real_db.DB_PATH)
        try:
            return c.execute("SELECT book_title, book_author_first_name, book_author_last_name "
                             "FROM reviews WHERE doi = ?", (doi,)).fetchone()
        finally:
            c.close()

    def test_possessive_title_is_left_whole(self):
        self.add("Adam Smith's Marketplace of Life", "10.1353/hms.2004.a385808")
        ic.run_integrity_check()
        self.assertEqual(self.row("10.1353/hms.2004.a385808"),
                         ("Adam Smith's Marketplace of Life", "", ""))

    def test_comma_title_is_left_whole(self):
        self.add("David Hume, Moral and Political Theorist", "10.1353/hms.2008.a385767")
        ic.run_integrity_check()
        self.assertEqual(self.row("10.1353/hms.2008.a385767")[0],
                         "David Hume, Moral and Political Theorist")

    def test_other_publishers_still_split(self):
        self.add("Susan Mendus, Impartiality in Moral and Political Philosophy",
                 "10.1177/1478929912345", source="Political Studies Review")
        ic.run_integrity_check()
        self.assertEqual(self.row("10.1177/1478929912345"),
                         ("Impartiality in Moral and Political Philosophy", "Susan", "Mendus"))


class RezensierendeReviewer(unittest.TestCase):
    """Perlentaucher often names the critic as "der rezensierende <Beruf> Vorname
    Nachname" rather than "Rezensent Vorname Nachname"."""
    def name(self, text):
        return " ".join(pt._reviewer(text)).strip()

    def test_role_then_name(self):
        self.assertEqual(self.name(
            "Der hier rezensierende Strafrechtler und Rechtsphilosoph Michael Pawlik "
            "nimmt das Buch ernst."), "Michael Pawlik")
        self.assertEqual(self.name(
            "Dem rezensierenden Philosophen Enno Rudolph ist der Grundriss zu lang."),
            "Enno Rudolph")
        self.assertEqual(self.name("So der rezensierende Kollege Daniel-Pascal Zorn. Die "
                                   "Philosophin denkt nach."), "Daniel-Pascal Zorn")

    def test_place_adjective_and_particle(self):
        self.assertEqual(self.name(
            "Der rezensierende Münchner Sinologie-Professor Hans van Ess empfiehlt das Buch."),
            "Hans van Ess")
        self.assertEqual(self.name(
            "Mit Vorbehalt geht der rezensierende Bremer Philosophieprofessor Hans Jörg "
            "Sandkühler an diesen Band."), "Hans Jörg Sandkühler")

    def test_a_preposition_after_the_name_is_not_a_particle(self):
        self.assertEqual(self.name(
            "So der rezensierende Romanist und Publizist Hans-Ulrich Gumbrecht zu Giorgio "
            "Agambens Kritik an der Politik."), "Hans-Ulrich Gumbrecht")

    def test_middle_names(self):
        self.assertEqual(self.name(
            "Der rezensierende Theologe Johann Hinrich Claussen lobt dieses Buch."),
            "Johann Hinrich Claussen")
        self.assertEqual(self.name(
            "Die rezensierende Kunsthistorikerin und Anglistin Kerstin Maria Pahl dieses Buch "
            "gelesen."), "Kerstin Maria Pahl")

    def test_unsure_stays_blank(self):
        for text in (
            # no name at all
            "Der Autor sei kein rezensierende Jurist, und darum sei die Frage zu stellen.",
            # the critic's name runs straight into the author's
            "Der rezensierende Afrikanist Andreas Eckert Adom Getachews, seiner Meinung nach "
            "wegweisendes Werk.",
            # a role and a bare surname
            "Der rezensierende Münchner Philosoph Nida-Rümelin widerspricht.",
            # used as a participle, not a label
            "Er nähert sich diesem Buch eher essayistisch als rezensierend. Deutlich wird das.",
        ):
            self.assertEqual(self.name(text), "", text)

    def test_the_existing_patterns_still_win(self):
        self.assertEqual(self.name("Rezensent Jürgen Kaube lobt das Buch."), "Jürgen Kaube")


if __name__ == "__main__":
    unittest.main()
