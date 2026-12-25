"""New translation pairs are proposed, checked against library records and decided in the review app."""
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

import db
import review_app
from scripts import build_books, find_translations as ft

sys.path.insert(0, str(Path(db.__file__).parent / "scripts"))
import build_books as plain_build_books  # noqa: E402  the review app imports scripts by bare name


def book(title, language, n=1, review=1, last="Nguyen"):
    return dict(key=build_books.book_key(title, last), title=title, first="C. Thi", last=last, n=n,
                years=["2026", "2026"], review=review, focus=True, language=language)


EN, DE = "The Score: How to Stop Playing", "Der Score. Wie wir aufhören"


class Finding(unittest.TestCase):
    def test_an_all_english_shelf_is_not_asked_about(self):
        self.assertTrue(ft.looks_english("The Philosophy of Right"))
        self.assertFalse(ft.looks_english("Die Phänomenologie des Geistes"))
        self.assertFalse(ft.looks_english("Systemsturz"))

    def test_a_record_of_the_original_confirms(self):
        s = {"books": [book(EN, "en"), book(DE, "de")]}
        with patch.object(ft, "catalogue", lambda name, t, last: [("Der Score : wie wir aufhören", "The score")] if t == DE else []):
            self.assertTrue(ft.evidence(s)["confirmed"])

    def test_a_record_of_another_original_does_not(self):
        s = {"books": [book("The End of History and the Last Man", "en", last="Fukuyama"), book("Der letzte Mensch", "de", last="Fukuyama")]}
        with patch.object(ft, "catalogue", lambda name, t, last: [("Der letzte Mensch", "In the realm of the last man")] if t.startswith("Der") else []):
            self.assertFalse(ft.evidence(s)["confirmed"])

    def test_a_title_inside_another_books_title_does_not_confirm(self):
        self.assertFalse(ft.names("The robbery of nature : capitalism and the ecological rift", "The Ecological Rift: Capitalism's War on the Earth"))
        self.assertFalse(ft.names("Edvard Munch - Kunst und Leben", "Kunst"))
        self.assertFalse(ft.names("Denkerin der Stunde : über Hannah Arendt", "Hannah Arendt. La politica tra crisi e rivoluzione"))
        self.assertTrue(ft.names("Moral", "Moral. Die Erfindung von Gut und Böse"))
        self.assertTrue(ft.names("Translation of Die Grenzen der naturwissenschaftlichen Begriffsbildung.", "Die Grenzen der naturwissenschaftlichen Begriffsbildung"))
        self.assertTrue(ft.names("How fascism works: the politics of us and them", "How Fascism Works"))

    def test_two_translations_of_one_original(self):
        s = {"books": [book("La sociedad del cansancio", "es", last="Han"), book("The Burnout Society", "en", last="Han")]}
        with patch.object(ft, "catalogue", lambda name, t, last: [(t, "Müdigkeitsgesellschaft")]):
            self.assertTrue(ft.evidence(s)["confirmed"])

    def test_a_library_that_is_down_is_left_alone(self):
        calls = []

        def broken(name, *_):
            calls.append(name)
            raise ft.requests.ConnectionError
        with patch.object(ft, "catalogue", broken), patch.object(ft.time, "sleep"):
            down = {}
            for _ in range(10):
                self.assertFalse(ft.evidence({"books": [book(EN, "en"), book(DE, "de")]}, down)["confirmed"])
        self.assertLessEqual(len(calls), 6 * len(ft.CATALOGUES))


class Deciding(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.file = self.tmp / "t.json"
        self.file.write_text(json.dumps({"works": [], "separate": []}), encoding="utf-8")
        self.patches = [patch.object(m, "TRANSLATIONS", str(self.file)) for m in (build_books, plain_build_books)]
        self.patches.append(patch.object(db, "DB_PATH", str(self.tmp / "t.db")))
        for p in self.patches:
            p.start()
        db.init_db()
        for n, t in enumerate((EN, DE)):
            db.insert_review(dict(book_title=t, book_author_first_name="C. Thi", book_author_last_name="Nguyen",
                                  reviewer_last_name="Reader", publication_source="Mind", publication_date="2026-05-01",
                                  review_link=f"https://example.org/{n}", access_type="", entry_type="review"))
        with db._connect() as conn:
            self.ids = [r[0] for r in conn.execute("SELECT id FROM reviews ORDER BY id")]

    def tearDown(self):
        for p in self.patches:
            p.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def hold(self, **more):
        s = {"books": [book(DE, "de", review=self.ids[1]), book(EN, "en", review=self.ids[0])], "original": f"{EN} (English)",
             "kind": "translation", "confidence": "high", "confirmed": True, "evidence": ["a record"], **more}
        with patch.object(ft, "find", lambda focus: (ft.undecided([s]), [])):
            return ft.hold()[0]

    def saved(self):
        return json.loads(self.file.read_text(encoding="utf-8"))

    def test_apply_joins_under_the_english_title(self):
        self.assertEqual(self.hold(), 1)
        item, = review_app.load_holds()
        self.assertEqual(item["suggest"], "fix")
        self.assertIn(DE, item["changes"][0][2])
        review_app.apply_decisions([], [], [], [item["id"]])
        work, = self.saved()["works"]
        self.assertEqual([e["language"] for e in work["editions"]], ["en", "de"])
        self.assertEqual(self.hold(), 0)

    def test_leave_as_is_is_remembered(self):
        self.hold()
        review_app.apply_decisions([review_app.load_holds()[0]["id"]], [], [])
        self.assertEqual(len(self.saved()["separate"]), 1)
        self.assertEqual(self.hold(), 0)

    def test_a_waiting_pair_is_not_asked_twice(self):
        self.assertEqual((self.hold(), self.hold()), (1, 0))

    def test_an_unconfirmed_pair_has_no_suggestion_and_a_guess_is_dropped(self):
        self.assertEqual(self.hold(confirmed=False, confidence="medium"), 0)
        self.assertEqual(self.hold(confirmed=False), 1)
        self.assertEqual(review_app.load_holds()[0]["suggest"], "")

    def test_a_third_edition_goes_to_the_work_already_listed(self):
        pair = lambda *t: {"editions": [{"title": x, "author": "Nguyen", "language": "xx"} for x in t], "original": "", "basis": "", "evidence": ""}
        ft.join(pair(EN, DE))
        ft.join(pair(DE, "El marcador"))
        work, = self.saved()["works"]
        self.assertEqual([e["title"] for e in work["editions"]], [EN, DE, "El marcador"])


if __name__ == "__main__":
    unittest.main()
