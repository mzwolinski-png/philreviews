"""Reviews whose page does not exist yet wait outside the site."""
import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import db
from scripts import not_yet_online as nyo


class NotYetOnline(unittest.TestCase):
    def setUp(self):
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d)
        p = patch.object(db, "DB_PATH", str(Path(d) / "r.db"))
        p.start()
        self.addCleanup(p.stop)
        db.init_db()
        self.run_sql("INSERT INTO reviews (book_title, publication_date, review_link, doi, created_at) VALUES "
                     "('Future', '2999-01-01', 'https://doi.org/10.1/f', '10.1/f', '2020-01-01'), "
                     "('Past', '2020-01-01', 'https://doi.org/10.1/p', '10.1/p', '2020-01-01')")

    def run_sql(self, sql):
        conn = sqlite3.connect(db.DB_PATH)
        try:
            rows = conn.execute(sql).fetchall()
            conn.commit()
            return rows
        finally:
            conn.close()

    def sweep(self, answer):
        with patch.object(nyo, "missing", lambda link: answer):
            return nyo.sweep(pause=0)

    def titles(self):
        return [t for t, in self.run_sql("SELECT book_title FROM reviews ORDER BY book_title")]

    def test_goes_and_comes_back_as_new(self):
        self.assertEqual(self.sweep(True), (0, 1))
        self.assertEqual(self.titles(), ["Past"])
        self.assertEqual(self.sweep(None), (0, 0))
        self.assertEqual(self.sweep(False), (1, 0))
        self.assertEqual(self.titles(), ["Future", "Past"])
        self.assertGreater(self.run_sql("SELECT created_at FROM reviews WHERE book_title='Future'")[0][0], "2021")
        self.assertEqual(self.run_sql("SELECT count(*) FROM not_yet_online"), [(0,)])

    def test_a_live_or_unclear_page_stays(self):
        self.assertEqual((self.sweep(False), self.sweep(None)), ((0, 0), (0, 0)))
        self.assertEqual(self.titles(), ["Future", "Past"])

    def test_found_again_by_the_scraper(self):
        self.sweep(True)
        again = ("INSERT INTO reviews (book_title, publication_date, review_link, doi) "
                 "VALUES ('Future', '2999-01-01', 'https://doi.org/10.1/f', '10.1/f')")
        self.run_sql(again)
        self.assertEqual(self.sweep(True), (0, 0))
        self.assertEqual(self.titles(), ["Past"])
        self.run_sql(again)
        self.assertEqual(self.sweep(False), (0, 0))
        self.assertEqual(self.titles(), ["Future", "Past"])


if __name__ == "__main__":
    unittest.main()
