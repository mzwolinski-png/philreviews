"""Dao prints its books as "Surname, Given, Title"."""
import unittest

from crossref_parsing import parse_review_title

DAO = {'container-title': ['Dao']}


class DaoTitles(unittest.TestCase):
    def check(self, raw, first, last, title):
        got = parse_review_title(raw, '', DAO)
        self.assertEqual((first, last, title), (
            got['book_author_first'], got['book_author_last'], got['book_title']))

    def test_authors(self):
        for case in (
            ('Wang, Youru, The Ethical Dimension of Forgetfulness: Engaging the Daoist Zhuangzi',
             'Youru', 'Wang', 'The Ethical Dimension of Forgetfulness: Engaging the Daoist Zhuangzi'),
            ('Cheng, Chung-yi 鄭宗義, Inheritance and Reinvention: Neo-Confucian Philosophy 從宋明理學到當代新儒家',
             'Chung-yi', 'Cheng', 'Inheritance and Reinvention: Neo-Confucian Philosophy 從宋明理學到當代新儒家'),
            ('Poo, Mu-Chou, H. A. Drake, and Lisa Raphals, eds., Old Society, New Belief',
             'Mu-Chou Poo, H. A. Drake and Lisa', 'Raphals', 'Old Society, New Belief'),
            ('Ma, Lin, and Jaap van Brakel, Fundamentals of Comparative and Intercultural Philosophy',
             'Lin Ma and Jaap', 'van Brakel', 'Fundamentals of Comparative and Intercultural Philosophy'),
            ('Van Norden, Bryan W. (tr.), Mengzi: With Selections', 'Bryan W.', 'Van Norden', 'Mengzi: With Selections'),
            ('Sigurðsson, Geir, Confucian Propriety and Ritual Learning: A Philosophical Interpretation',
             'Geir', 'Sigurðsson', 'Confucian Propriety and Ritual Learning: A Philosophical Interpretation'),
        ):
            with self.subTest(case[0]):
                self.check(*case)

    def test_titles_that_are_lists_are_not_split(self):
        for raw in ('Daoism, Confucianism, and Modern Society', 'Laozi, Dao De Jing: A Philosophical Translation'):
            got = parse_review_title(raw, '', DAO)
            self.assertNotEqual('inverted_author_title', (got or {}).get('format'))

    def test_other_journals_unaffected(self):
        got = parse_review_title('Classes, Nations, Literatures', '', {'container-title': ['Philosophy and Literature']})
        self.assertNotEqual('inverted_author_title', (got or {}).get('format'))


if __name__ == '__main__':
    unittest.main()
