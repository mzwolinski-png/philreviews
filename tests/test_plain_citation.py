"""Whole citations deposited as titles, often with the spaces round the names lost."""
import os, sys, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from crossref_parsing import parse_review_title

CASES = [
    ("Speed Limits: Where Time Went and Why We Have So Little Left. Mark C.Taylor. Pp. 395, Yale University Press2014, $18.17.",
     "Speed Limits: Where Time Went and Why We Have So Little Left", "Mark C.", "Taylor"),
    ("Charles Darwin: Victorian Mythmaker. By A. N.Wilson. Pp. 438, London,John Murray, 2017, £25.00.",
     "Charles Darwin: Victorian Mythmaker", "A. N.", "Wilson"),
    ("Edith Stein: Selected Writings. Edited by MarianMaskulak, CPS. Foreword by Sarah BordenSharkey. Pp. xviii, 294, NY/Mahwah, NJ,Paulist Press, 2016.",
     "Edith Stein: Selected Writings", "Marian", "Maskulak, C.P.S."),
    ("Art Seeking Understanding. Edited by David LyleJeffrey and Robert C.Roberts. Waco: Baylor University Press, 2024. Pp. 270. $54.99.",
     "Art Seeking Understanding", "David Lyle Jeffrey and Robert C.", "Roberts"),
    ("Hegel's logic and metaphysics. By Jacob McNulty, Cambridge: Cambridge University Press. 2023. xxi + 264 pp. ISBN: 978-1-316-51256-2",
     "Hegel's logic and metaphysics", "Jacob", "McNulty"),
    ("Critical theory and social transformation. GerardDelantyLondon: Routledge, 2020",
     "Critical theory and social transformation", "Gerard", "Delanty"),
    ("Jamie A. Thomas and Christina Jackson (editors), Embodied Difference: Divergent Bodies in Public Discourse. Lanham, Md.: Lexington Books, 2019 (ISBN: 978-1-4985-6386-4)",
     "Embodied Difference: Divergent Bodies in Public Discourse", "Jamie A. Thomas and Christina", "Jackson"),
    ("Joseph D. Martin, Solid State Insurrection: How the Science of Substance Made American Physics Matter. Pittsburgh, PA: University of Pittsburgh Press, 2018. Pp. ix + 280.",
     "Solid State Insurrection: How the Science of Substance Made American Physics Matter", "Joseph D.", "Martin"),
    ("All Great Art is Praise: Art and Religion in John Ruskin by Aidan NicholsOP, Catholic University of America Press, Washington, D.C., 2016, pp. xiii + 613, £80.95, hbk",
     "All Great Art is Praise: Art and Religion in John Ruskin", "Aidan", "Nichols, O.P."),
]


class PlainCitation(unittest.TestCase):
    def test_cases(self):
        for raw, title, first, last in CASES:
            with self.subTest(raw[:40]):
                r = parse_review_title(raw)
                self.assertEqual((r['book_title'], r['book_author_first'], r['book_author_last']), (title, first, last))


if __name__ == '__main__':
    unittest.main()
