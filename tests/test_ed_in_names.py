"""'ed.' after an editor's name is dropped; the same letters inside a name are not."""
import os, sys, unittest
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from crossref_parsing import _extract_first_author, parse_review_title


class EdInNames(unittest.TestCase):
    def test_names_ending_in_ed_survive(self):
        for name, want in (("Yitzhak Y. Melamed", ("Yitzhak Y.", "Melamed")), ("Sara Ahmed", ("Sara", "Ahmed")),
                           ("Baron Reed", ("Baron", "Reed")), ("Alfred North Whitehead", ("Alfred North", "Whitehead")),
                           ("Charlene Haddock Seigfried", ("Charlene Haddock", "Seigfried")), ("Ed Zalta", ("Ed", "Zalta"))):
            self.assertEqual(_extract_first_author(name)[:2], want)

    def test_editor_marks_still_go(self):
        for name in ("Mary Warnock, ed.", "Mary Warnock ed.", "Mary Warnock, eds", "Mary Warnock, editor", "Mary Warnock, trans."):
            self.assertEqual(_extract_first_author(name)[:2], ("Mary", "Warnock"))
        self.assertEqual(_extract_first_author("ed. Mary Warnock")[:2], ("Mary", "Warnock"))

    def test_whole_title(self):
        r = parse_review_title("Spinoza’s Ethics: A Critical Guide ed. by Yitzhak Y. Melamed")
        self.assertEqual((r['book_author_first'], r['book_author_last']), ("Yitzhak Y.", "Melamed"))


if __name__ == '__main__':
    unittest.main()
