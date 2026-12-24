""""Title: Subtitle" must not be read as "Author: Title" (884 clipped titles, 2026-12-23)."""
import unittest
from crossref_parsing import parse_review_title


def read(title):
    p = parse_review_title(title, '', {}) or {}
    return p.get('book_title'), p.get('book_author_first'), p.get('book_author_last')


class TitleOrAuthor(unittest.TestCase):
    def test_title_keeps_its_opening_words(self):
        for t in ("Sentimental Rules: On the Natural Foundations of Moral Judgment",
                  "Wittgenstein's Copernican Revolution: The Question of Linguistic Idealism",
                  "Hume, Reason, and Morality: A Legacy of Contradiction"):
            self.assertEqual(read("Review: " + t), (t, '', ''))
        for t in ("Liberal Languages: Ideological Imaginations and Twentieth-Century Progressive Thought",
                  "Reading Frege's Grundgesetze"):
            self.assertEqual(read(t), (t, '', ''))

    def test_byline_at_the_end(self):
        self.assertEqual(read("Dependent Rational Animals: Why Human Beings Need the Virtues by Alasdair MacIntyre"),
                         ("Dependent Rational Animals: Why Human Beings Need the Virtues", "Alasdair", "MacIntyre"))
        self.assertEqual(read("Leo Baeck: Teacher of Teresienstadt by Albert H. Friedlander"),
                         ("Leo Baeck: Teacher of Teresienstadt", "Albert H.", "Friedlander"))

    def test_religious_order_follows_the_surname(self):
        self.assertEqual(read("The Philosophical Approach to God by W. Norris Clarke, S.J."),
                         ("The Philosophical Approach to God", "W. Norris", "Clarke, S.J."))

    def test_real_names_still_read(self):
        self.assertEqual(read("Review: Jonardon Ganeri: The Concealed Art of the Soul"),
                         ("The Concealed Art of the Soul", "Jonardon", "Ganeri"))
        self.assertEqual(read("Peter Singer's Practical Ethics"), ("Practical Ethics", "Peter", "Singer"))
        self.assertEqual(read("J. L. Mackie: The Miracle of Theism"), ("The Miracle of Theism", "J. L.", "Mackie"))

    def test_two_books_are_not_read_as_one(self):
        self.assertIsNone(parse_review_title(
            "Let the Future Come by Wilfred Desan, and: Toward a Just Social Order by Derek L. Phillips", '', {}))


if __name__ == '__main__':
    unittest.main()
