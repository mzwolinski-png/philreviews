"""Citations the publisher splits between the title and subtitle fields."""
import unittest

import crossref_parsing as cp


def item(title, subtitle="", **extra):
    return {"title": [title], "subtitle": [subtitle] if subtitle else [], "author": [{"family": "Reviewer"}], **extra}


class Split(unittest.TestCase):
    def check(self, title, subtitle, want):
        got = cp.parse_review_title(title, subtitle, {})
        self.assertEqual((got["book_title"], got["book_author_first"], got["book_author_last"]), want)
        for mode in ("italic_only", "citation_required", "no_abstract", "bib_required", "all"):
            self.assertTrue(cp.is_book_review(item(title, subtitle), mode), mode)

    def test_taylor_and_francis(self):
        self.check("In the scholar’s workshop: hidden histories",
                   "by Ann Blair, Princeton &amp; Oxford, Princeton University Press, 2026, 360pp, $32.00/£28.00 (hb), ISBN 9780691279633",
                   ("In the scholar's workshop: hidden histories", "Ann", "Blair"))
        self.check("Materialism", "by Robin Gordon Brown and James Ladyman, London &amp; New York: Routledge, 2019, 158 pp., ISBN 9780367201340",
                   ("Materialism", "Robin Gordon Brown and James", "Ladyman"))
        self.check("Hans Kelsen on constitutional democracy", "edited by Sandrine Baume and David Ragazzoni, Cambridge, "
                   "Cambridge University Press, 2026, 392 pp., ISBN 978-1-009-23037-7",
                   ("Hans Kelsen on constitutional democracy", "Sandrine Baume and David", "Ragazzoni"))
        self.check("The World of the Enlightenment", "by Vincenzo Ferrone, translated by Martin Mclaughlin, London, Routledge, 2025, 234 pp, ISBN 9781032489582",
                   ("The World of the Enlightenment", "Vincenzo", "Ferrone"))
        self.check("Spinoza", "by Piet van der Berg, Leiden, Brill, 2025, pp. 217, ISBN 978-0-19-780806-1", ("Spinoza", "Piet", "van der Berg"))

    def test_review_essay_and_springer(self):
        self.check("Review essay: the feminism of the enlightenment",
                   "Louise de Keralio. Enlightenment Intellectual by Vicki Mistacco, Oxford, Oxford University Press, 2026, 405pp, ISBN 9780198988311.",
                   ("Louise de Keralio. Enlightenment Intellectual", "Vicki", "Mistacco"))
        self.check("Adrienne Mayor, The First Fossil Hunters: Dinosaurs", "Princeton: Princeton University Press, 2nd ed., 2011, ISBN: 9780691245607, 400 pp.",
                   ("The First Fossil Hunters: Dinosaurs", "Adrienne", "Mayor"))

    def test_ordinary_subtitles_are_not_citations(self):
        for title, subtitle in (("Freedom", "An essay on Kant's 1785 Groundwork"), ("Ideas", "by way of an introduction"),
                                ("War and Peace", "London: a city in 1940"), ("Hope", "")):
            self.assertIsNone(cp.subtitle_citation(title, subtitle))
            self.assertFalse(cp.is_book_review(item(title, subtitle), "italic_only"))


class Titles(unittest.TestCase):
    def test_line_breaks_and_short_titles(self):
        for title in ("<i>Cavendish</i>\n                    , by Alison Peterman",
                      "<i>Uncollected Writings: Writing on Art</i>\n                    , by Richard Wollheim. Edited by Gary Kemp",
                      "Kathryn Sophia Belle , Beauvoir and Belle: A Black Feminist Critique"):
            self.assertTrue(cp.is_book_review(item(title), "italic_only"), title)
        self.assertFalse(cp.is_book_review(item("<i>E Pluribus Unum</i>\n                    : Costly Inference and Fragmented Belief"), "italic_only"))
        self.assertFalse(cp.is_book_review(item("Feminizing the City: Plato on Women, Masculinity, and Thumos – CORRIGENDUM"), "italic_only"))
