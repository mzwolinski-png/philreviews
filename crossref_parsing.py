"""Pure title/author parsing helpers for the Crossref scraper.

Extracted from crossref_scraper.py — these depend only on the stdlib
(re, urllib.parse.quote, typing), not on the scraper class or DB, so
they live here as standalone, unit-testable functions.
"""

import html
import os
import re
from typing import Dict, List, Optional, Tuple
from urllib.parse import quote


def _normalize(text: str) -> str:
    """Normalize whitespace, smart quotes, dashes."""
    text = text.replace('\xa0', ' ').replace('\u2002', ' ')
    text = text.replace('\u2018', "'").replace('\u2019', "'")
    text = text.replace('\u201c', '"').replace('\u201d', '"')
    text = text.replace('\u2010', '-').replace('\u2011', '-')
    text = text.replace('\u2013', '-').replace('\u2014', '-')
    text = re.sub(r'\s+', ' ', text)
    # Publishers sometimes emit a space before the comma ("Nature , by Alyssa"),
    # which stops the "Title, by Author" splitters from firing.
    text = re.sub(r'\s+([,;])', r'\1', text)
    return text.strip()


_CITE_PUB = re.compile(
    r'(?:University Press|Oxford|Cambridge|Princeton|Yale|Harvard|Routledge|Bloomsbury|'
    r'Palgrave|Polity|Blackwell|Wiley|MIT Press|Columbia|Cornell|Stanford|Chicago|Duke|'
    r'Rowman|Verso|Brill|Springer|Hackett|Broadview|Edinburgh|Manchester|Notre Dame|'
    r'Hart Publishing|Littlefield|Continuum|Penguin|Bristol)', re.I)

# Unambiguous publisher phrases — safe to reject a candidate book title on.
# (Bare city/university words like "Cambridge" are NOT here: they occur in
# genuine titles such as "The Cambridge Companion to ...".)
_PUB_PHRASE = re.compile(
    r'(?:University Press|\bPress\b|Publish(?:ing|ers?)\b|Verlag|Routledge|'
    r'Palgrave|Bloomsbury|Blackwell|Wiley|Springer|Polity|Brill|Rowman|'
    r'Littlefield|Hackett|Broadview|Verso|Continuum)', re.I)


# A publisher name is not a publisher when it is part of the book's own title:
# "The Routledge Handbook of ...", "The Blackwell Companion to ...", "The
# Hackett Introduction to Medical Ethics". Rejecting those silently dropped
# whole reference works from Wiley-style citations (found 2026-09-06).
_TITLE_IMPRINT = re.compile(
    r'\b(?:[A-Z][\w]*[-‐–])?'          # "Wiley-Blackwell Companion"
    r'(?:Routledge|Blackwell|Bloomsbury|Continuum|Hackett|Palgrave|Broadview|'
    r'Polity|Springer|Brill|Wiley|Verso|Rowman|Littlefield|Princeton|Cambridge|'
    r'Oxford|Columbia|Norton)\s+'
    r'(?=(?:Handbook|Companion|Introduction|Guide|Reader|Anthology|Dictionary|'
    r'Encyclopedia|Encyclopaedia|Library|Series|Casebook|Sourcebook)\b)', re.I)


def _pub_phrase(text: str):
    """True when `text` carries a real publisher phrase.

    Publisher names that head a reference-work title are ignored, so
    "The Routledge Handbook of Ethics" is a title, while "London: Routledge"
    still reads as an imprint.
    """
    return bool(_PUB_PHRASE.search(_TITLE_IMPRINT.sub('', text or '')))


# Wiley drops the space between a first and last name ("TrudoLemmens").
# Re-inserting it must not break names that legitimately carry an internal
# capital: McKeever, MacIntyre, FitzGerald. Once a name is glued the word
# boundary is gone, so the guard inspects the preceding run of characters
# rather than relying on \b (found 2026-09-06).
_GLUED_NAME = re.compile(r"([a-zà-ÿ])([A-ZÀ-Þ][a-zà-ÿ])")
_NAME_PREFIX = re.compile(r"(?:Mc|Mac|Fitz|O')$")


def _unglue_names(text: str) -> str:
    """Restore dropped spaces in a Wiley author string."""
    text = re.sub(r'(\.)([A-ZÀ-Þ])', r'\1 \2', text or '')   # K.Sonu -> K. Sonu
    text = re.sub(r'([a-zà-ÿ])([A-ZÀ-Þ]\.)', r'\1 \2', text)   # MatthewC. -> Matthew C.

    def _split(m):
        if _NAME_PREFIX.search(text[:m.end(1)]):
            return m.group(0)                              # McKeever, MacIntyre
        return m.group(1) + ' ' + m.group(2)

    return _GLUED_NAME.sub(_split, text)


def _parse_bib_citation(title: str):
    """Parse the 'Title. Author, Year. [Place,] Publisher. pp, price (binding)'
    citation format (e.g. Journal of Applied Philosophy, Wiley's non-italic review
    style). Tightly gated: requires a publisher + page/price marker, excludes the
    'By Author'/'Pp.'/italic/'Review of' styles that dedicated parsers own, and
    returns None (never a garbled record) when the split isn't clean."""
    t = title or ''
    if not (_CITE_PUB.search(t) and re.search(
            r'\d+\s*pp\b|[£$€]\s?\d|\((?:hb|pb|hbk|pbk|hardback|paperback|cloth)\)', t, re.I)):
        return None
    # formats owned by other branches — leave them alone
    if re.search(r'\breview of\b|\(review\)|<i>|<em>|\.\s+(?:by|par|edited by)\s|\bPp\.\s', t, re.I):
        return None
    t = re.sub(r'</?[a-zA-Z]+>', '', t).replace('&amp;', '&')
    for a, b in (('‐', '-'), ('‑', '-'), ('–', '-'), ('’', "'"), ('‘', "'")):
        t = t.replace(a, b)
    t = re.sub(r'\s+', ' ', t).strip()
    t = re.sub(r'(?<![A-ZÀ-Þ])([.?!])([A-ZÀ-Þ])', r'\1 \2', t)   # unglue sentence-end+Upper, NOT initials
    ym = re.search(r'(?:^|[^0-9])((?:19|20)\d{2})\b', t)
    if not ym:
        return None
    head = t[:ym.start(1)].rstrip(' .,')
    m = re.search(r'^(.*(?<![A-Z])[.?!])\s+(.+)$', head)
    if not (m and len(m.group(1)) > 4):
        return None
    book_title = m.group(1).strip().rstrip('.')
    author = m.group(2).strip()
    # a clean split has a plain person-name author and a title free of bib junk
    if (_CITE_PUB.search(author) or re.search(r'\d|\bpp\b|University|Press', author, re.I)
            or _CITE_PUB.search(book_title) or re.search(r'\d\s*pp\b|[£$€]', book_title)):
        return None
    author = _unglue_names(author)                # N.Dobos -> N. Dobos, EdmundFawcett -> Edmund Fawcett
    author = re.sub(r'\s+', ' ', author).strip().rstrip(',')
    first_seg = re.split(r'\s+(?:and|&)\s+|\s*\(eds?\.?\)|,\s*eds?\.?', author)[0].strip().rstrip('.,')
    p = first_seg.split()
    if not (1 <= len(p) <= 6) or len(book_title) < 4:
        return None
    # Keep the whole author list, following the DB convention of
    # book_author_first = everything up to the final surname
    # ("L. Brunning and N." / "McKeever"). Only the lead author is
    # sanity-checked above; a runaway list falls back to it.
    full = re.sub(r'\s*\(eds?\.?\)', '', author, flags=re.I)
    full = re.sub(r',\s*eds?\.?$', '', full, flags=re.I).strip().rstrip('.,')
    words = full.split()
    if not (2 <= len(words) <= 12):
        words = p
    af, al = (' '.join(words[:-1]), words[-1]) if len(words) > 1 else ('', first_seg)
    if not al:
        return None
    return {
        'book_title': book_title, 'book_author_first': af, 'book_author_last': al,
        'is_edited_volume': bool(re.search(r'\(eds?\.?\)', author, re.I)),
        'has_multiple_authors': author != first_seg,
        'needs_doi_scrape': False, 'format': 'bib_citation',
    }


def _parse_wiley_by_citation(title: str):
    """Parse Wiley's 'Title[: Subtitle] By Last, First, City[, Country]:
    Publisher, pp./price/ISBN' review-citation style (Bioethics, EJP).
    Handles Wiley's glued names (TrudoLemmens, K.SonuGaind) and the inverted
    'Last, First' lead author. Tightly gated; returns None on any unclean
    split (a skipped title is safer than a garbled record)."""
    t = title or ''
    if '<i>' in t or '<em>' in t:
        return None
    if not (_CITE_PUB.search(t) and re.search(
            r'\d+\s*pp\b|\bPp\.\s*\d|ISBN|[£$€]\s?\d|\b(?:19|20)\d{2}\b', t, re.I)):
        return None
    if re.search(r'\breview of\b|\(review\)', t, re.I):
        return None
    t = re.sub(r'</?[a-zA-Z]+>', '', t).replace('&amp;', '&')
    for a, b in (('‐', '-'), ('‑', '-'), ('–', '-'), ('’', "'"), ('‘', "'")):
        t = t.replace(a, b)
    t = re.sub(r'\s+', ' ', t).strip()
    # split at the LAST ' By/by ' that precedes a capitalized name
    marks = list(re.finditer(r'[.,]?\s+[Bb]y\s+(?=[A-ZÀ-Þ])', t))
    if not marks:
        return None
    m = marks[-1]
    book_title = t[:m.start()].strip().rstrip('.,')
    rest = t[m.end():].strip()
    # Reject only on an unambiguous publisher PHRASE in the title — a bare
    # "Cambridge"/"Oxford" is frequently part of a real book title
    # ("The Cambridge Companion to Augustine's Sermons").
    if (len(book_title) < 5 or _pub_phrase(book_title)
            or re.search(r'\d\s*pp\b|ISBN', book_title)):
        return None
    # Heythrop-style tail: 'Author. Pp. 451, Publisher...' — cut before Pp.
    rest = re.split(r'\.?\s*\bPp\.?\s*(?:[ivxlcIVXLC]+\b|\d)', rest)[0].strip()
    # "Title. Edited by X" / "Title. Translated by X" — the verb belongs to the
    # byline, not the title; strip it and remember that it's an edited volume.
    _tail_verb = re.search(r'[.,]?\s*(Edited|Ed|Translated|Trans|Compiled)\.?$',
                           book_title, re.I)
    if _tail_verb:
        book_title = book_title[:_tail_verb.start()].strip().rstrip('.,')
        if _tail_verb.group(1).lower() in ('edited', 'ed', 'compiled'):
            is_edited_tail = True
        else:
            is_edited_tail = False
    else:
        is_edited_tail = False
    # unglue Wiley's dropped spaces on the author side only
    rest = _unglue_names(rest)                    # K.Sonu -> K. Sonu, TrudoLemmens -> Trudo Lemmens
    segs = [s.strip() for s in rest.split(',')]
    names, is_edited = [], False
    for i, s in enumerate(segs):
        if not s:
            continue
        if re.search(r'\(eds?\.?\)', s, re.I):
            is_edited = True
            s = re.sub(r'\s*\(eds?\.?\)', '', s, flags=re.I).strip()
        if ':' in s:
            # 'Name City: Publisher' (glued) — salvage the name by dropping
            # the city token before the colon; 'London: Rowman' salvages to ''.
            pre = s.split(':')[0].strip()
            pre_words = pre.split()
            salvage = ' '.join(pre_words[:-1]).strip()
            if salvage and not names and re.match(r'^[A-ZÀ-Þ]', salvage) \
                    and not re.search(r'\d', salvage) and not _CITE_PUB.search(salvage):
                names.append(salvage)
            break
        if (re.search(r'\d', s) or _CITE_PUB.search(s)
                or re.search(r'\bpp\b|ISBN|Press|Publish', s, re.I)):
            break  # reached the location/publisher tail
        if i + 1 < len(segs) and ':' in segs[i + 1] and names:
            break  # 'City, Country: Publisher' — current seg is the city
        if not re.match(r'^(?:and\s+)?[A-ZÀ-Þ]', s):
            return None  # non-name segment where a name should be
        names.append(s)
        if len(names) > 5:
            return None
    if not names:
        return None
    # 'Last, First' inversion for a single person
    if (len(names) == 2 and len(names[0].split()) == 1
            and 1 <= len(names[1].split()) <= 2
            and not names[1].lower().startswith('and')):
        author = f"{names[1]} {names[0]}"
        has_multiple = False
    else:
        author = ', '.join(names)
        author = re.sub(r',\s+and\s+', ' and ', author)
        has_multiple = len(names) > 1 or ' and ' in author
    author = re.sub(r'\s+', ' ', author).strip().rstrip('.,')
    if not author or len(author.split()) > 12:
        return None
    af, _, al = author.rpartition(' ')
    if not al:
        return None
    return {
        'book_title': book_title, 'book_author_first': af, 'book_author_last': al,
        'is_edited_volume': is_edited or is_edited_tail,
        'has_multiple_authors': has_multiple,
        'needs_doi_scrape': False, 'format': 'wiley_by_citation',
    }


def _parse_glued_citation(title: str):
    """Parse the glued 'TitleAuthorName City[ and City]: Publisher, year. pages'
    citation style (Dialogue's older records, where the space between title and
    author is lost): e.g.
      'Science and Hypothesis...MethodologyLarry Laudan Dordrecht: D. Reidel
       Publishing Company, 1981. Pp. x, 258'
      'Common SenseLynd Forguson London and New York: Routledge, 1989. vi + 193 p.'
    Anchors on the lowercase->uppercase glue point immediately before a
    1-3 word name that is followed by 'City:'. Requires a publisher keyword
    plus a year/page marker; returns None on anything ambiguous."""
    t = re.sub(r'\s+', ' ', re.sub(r'</?[a-zA-Z]+>', '', title or '')).strip()
    if '<i>' in (title or '') or '<em>' in (title or ''):
        return None
    if not (_PUB_PHRASE.search(t) and re.search(r'\b(?:19|20)\d{2}\b', t)
            and re.search(r'\bpp?\b|\bPp\b|\d+\s*p\.', t, re.I)):
        return None
    if re.search(r'\breview of\b|\(review\)|\bby\s+[A-Z]', t, re.I):
        return None  # owned by the "by"-marker parsers
    # <title ending lowercase><Name Name> <City[ and City]>: <Publisher>
    m = re.match(
        r'^(.{6,}?[a-z])'                                      # title, ends lowercase
        r'([A-ZÀ-Þ][a-zà-ÿ]+(?:\s+[A-ZÀ-Þ][a-zà-ÿ.]+){1,2}?)'  # 2-3 word name
        r'\s+([A-ZÀ-Þ][a-zà-ÿ]+(?:\s+(?:and\s+)?[A-ZÀ-Þ][a-zà-ÿ]+){0,3})'  # city/cities
        r'\s*:\s*(.+)$', t)
    if not m:
        return None
    book_title, author, city, tail = (g.strip() for g in m.groups())
    if not _PUB_PHRASE.search(tail):
        return None
    book_title = re.sub(r'[.,;:]\s*$', '', book_title).strip()
    if len(book_title) < 5 or _pub_phrase(book_title):
        return None
    parts = author.split()
    af, al = ' '.join(parts[:-1]), parts[-1]
    if not al or not _looks_like_author_name(author):
        return None
    return {
        'book_title': book_title, 'book_author_first': af, 'book_author_last': al,
        'is_edited_volume': False, 'has_multiple_authors': False,
        'needs_doi_scrape': False, 'format': 'glued_citation',
    }


def _parse_paren_citation(title: str):
    """Parse the '[Essay Title - ]Author(s): Book Title. (City: Publisher, Year.
    Pp. N.)' review-citation style used by The Review of Politics (and kin).

    The trailing parenthetical carrying a publisher and/or 'Pp.' is the anchor —
    it is distinctive enough that this can run for any journal. Handles the
    review-essay prefix ('Consent, Fairness and Political Obligation - George
    Klosko: ...'), multi-author bylines ('A and B: ...'), and translator tails
    ('... Trans. Stephen Curtis'). Returns None on anything unclean.

    Before this existed the RoP records failed four different ways: the tail was
    kept in book_title, 'Author: Book's Subtitle' hit the possessive splitter,
    and multi-author bylines fell through to the fallback (audit 2026-08-02).
    """
    t = re.sub(r'\s+', ' ', re.sub(r'</?[a-zA-Z]+>', '', title or '')).replace('&amp;', '&').strip()
    if '<i>' in (title or '') or '<em>' in (title or ''):
        return None
    # anchor: a trailing "(...)" holding a publisher phrase or a page count
    m_par = re.search(r'\s*\(([^()]*(?:' + _PUB_PHRASE.pattern + r'|\bPp\.|\bpp\.)[^()]*)\)?\s*$', t, re.I)
    if not m_par:
        return None
    head = t[:m_par.start()].strip().rstrip('.,;')
    if not head or len(head) < 8:
        return None
    # optional review-essay prefix: "Essay Title - Author: Book"
    m_pref = re.match(r'^.{4,90}?\s[-–—]\s(?=[A-ZÀ-Þ][^:]{2,60}:\s)(.+)$', head)
    if m_pref:
        head = m_pref.group(1).strip()
    m = re.match(r'^([^:]{3,70}):\s+(.+)$', head)
    if not m:
        return None
    author, book = m.group(1).strip(), m.group(2).strip()
    # "Author, Book Title: Subtitle" — the comma, not the colon, is the
    # author/title boundary here, so the naive first-colon split swallows the
    # book's main title into the byline ('Tom Arnold-Forster, Walter Lippmann:
    # An Intellectual Biography' -> author 'Tom Arnold-Forster, Walter
    # Lippmann'). Real multi-author bylines always join with 'and'/'&', never a
    # bare comma, so a comma with no conjunction means we split in the wrong
    # place. Found 2026-08-05 after this corrupted 6 rows.
    if ',' in author and not re.search(r'\s+and\s+|\s*&\s*', author):
        first, _, rest_of_title = author.partition(',')
        first, rest_of_title = first.strip(), rest_of_title.strip()
        if first and rest_of_title:
            author, book = first, f"{rest_of_title}: {book}"
    # translator / editor / foreword tails belong to neither field
    book = re.split(
        r'\.\s+(?:Trans\.|Translated\b|Ed\.|Edited\b|Foreword\b|Introduction\b|'
        r'Preface\b|With an?\s+(?:foreword|introduction|preface)\b)'
        r'|,\s+(?:edited|translated|with an?\s+(?:foreword|introduction))\s+by\b'
        r'|\s*\(trans\.', book, flags=re.I)[0].strip().rstrip('.,;')
    if len(book) < 4 or _pub_phrase(book) or re.search(r'\bPp\.|\d+\s*pp\b', book):
        return None
    is_edited = bool(re.search(r',?\s*\beds?\.?\b|\beditors?\b', author, re.I))
    author = re.sub(r',?\s*\(?\beds?\.?\)?\s*$', '', author, flags=re.I).strip().rstrip(',')
    # the byline must read as names, not as a title fragment
    if re.search(r'\d|\bPp\b', author) or not re.match(r'^[A-ZÀ-Þ]', author):
        return None
    segs = [s for s in re.split(r',\s*|\s+and\s+|\s*&\s*', author) if s.strip()]
    if not segs or len(segs) > 4:
        return None
    _seg_stop = {'the', 'a', 'an', 'of', 'on', 'in', 'for', 'to', 'from', 'other',
                 'with', 'his', 'her', 'their', 'its', 'essays', 'studies'}
    for s in segs:
        w = s.split()
        if not (1 <= len(w) <= 5) or not re.match(r'^[A-ZÀ-Þ]', s):
            return None
        # A byline segment never opens with an article/preposition — that marks a
        # title running on after a comma ("Ellis Sandoz, The Politics of Truth…").
        if w[0].lower().rstrip('.,') in _seg_stop:
            return None
    has_multiple = len(segs) > 1
    af, _, al = author.rpartition(' ')
    if not al:
        return None
    return {
        'book_title': book, 'book_author_first': af, 'book_author_last': al,
        'is_edited_volume': is_edited, 'has_multiple_authors': has_multiple,
        'needs_doi_scrape': False, 'format': 'paren_citation',
    }


def _parse_eds_prefix(title: str):
    """Parse '<Editors> (eds.), <Book Title> (<publisher>)' — the Utilitas /
    UCL Press review style.

    Without this, the generic 'Author, Title' comma split claims the string and
    keeps only the FIRST editor ('Philip Schofield, Tim Causer and Chris Riley
    (eds.), The Correspondence…' lost Schofield's co-editors into the title,
    found 2026-08-08). The '(eds.),' marker is unambiguous, so the whole byline
    can be lifted cleanly.
    """
    t = re.sub(r'\s+', ' ', re.sub(r'</?[a-zA-Z]+>', '', title or '')).replace('&amp;', '&').strip()
    # Springer and Hypatia use a colon after the marker and spell out "editor";
    # without these the whole record was dropped (found 2026-09-06).
    m = re.match(r'^(.{3,140}?)\s*\(\s*(?:eds?|editors?|edited by)\.?\s*\)\s*[,.:]\s*(.+)$',
                 t, re.I)
    if not m:
        # same shape without parentheses: "A, B, and C, eds., <Title>"
        m = re.match(r'^(.{3,140}?),\s*(?:eds?|editors?)\.\s*[,.:]\s*(.+)$', t, re.I)
    if not m:
        return None
    author, book = m.group(1).strip().rstrip(','), m.group(2).strip()
    # drop the trailing publisher parenthetical and any page/price tail
    book = re.sub(r'\s*\([^)]*(?:' + _PUB_PHRASE.pattern + r'|(?:1[6-9]|20)\d\d)[^)]*\)?.*$',
                  '', book, flags=re.I).strip()
    # \b matters: without it this ate 'Su(pp)lementary Letters', since the
    # roman-numeral class also matches the 'l' that follows.
    book = re.sub(r'[,.;]?\s*\bpp?\.?\s*[\divxl].*$', '', book, flags=re.I).strip().rstrip('.,;: ')
    # cut a trailing imprint: "... Analytic Feminism. London: Bloomsbury, 2018".
    # A period is enough of a boundary on its own; after a comma the place must
    # be a real city, or this eats subtitles like ", Volume 14: Supplementary
    # Letters" (found 2026-09-13).
    book = re.split(r'\.\s+[A-ZÀ-Þ][\w.\s]{0,24}:\s+\S', book)[0].strip().rstrip('.,;: ')
    _cm = re.search(r',\s+([A-ZÀ-Þ][\w.\s-]{0,24}):\s+\S', book)
    if _cm and _cm.group(1).strip().lower() in _PUB_CITY:
        book = book[:_cm.start()].strip().rstrip('.,;: ')
    # a comma-separated imprint tail with no colon at all:
    # "…to the Enlightenment, Oxford, Blackwell, 1991"
    _segs = _split_outside_parens(book)
    if len(_segs) > 1:
        _cut = False
        for _i, _sg in enumerate(_segs):
            if re.match(r'^\(?(?:1[6-9]|20)\d{2}\)?[.,;]?$', _sg):
                _segs, _cut = _segs[:_i], True
                break
        _segs = _trim_citation_tail(_segs, _cut)
        if _segs:
            book = ', '.join(_segs).strip().rstrip('.,;: ')
    # drop a trailing series name that restates the title
    # ("The Blackwell Companion to Philosophy, Blackwell Companions to Philosophy")
    if ',' in book:
        head, _, tail = book.rpartition(',')
        sig = lambda x: {w for w in re.findall(r'[a-z]{4,}', x.lower())}
        if len(sig(head) & sig(tail)) >= 2:
            book = head.strip().rstrip('.,;: ')
    if len(book) < 4 or _pub_phrase(book):
        return None
    segs = [s.strip() for s in re.split(r',\s*|\s+and\s+|\s*&\s*', author) if s.strip()]
    if not segs or len(segs) > 6:
        return None
    segs = [re.sub(r'^(?:and|&)\s+', '', s, flags=re.I).strip() for s in segs]
    segs = [s for s in segs if s]
    for s in segs:
        w = s.split()
        if not (1 <= len(w) <= 5) or not re.match(r'^[A-ZÀ-Þ]', s) or re.search(r'\d', s):
            return None
    af, _, al = author.rpartition(' ')
    if not al:
        return None
    return {
        'book_title': book, 'book_author_first': af, 'book_author_last': al,
        'is_edited_volume': True, 'has_multiple_authors': len(segs) > 1,
        'needs_doi_scrape': False, 'format': 'eds_prefix',
    }


def _parse_author_title_editedby(title: str):
    """Parse '<Author>, <Book Title>, Edited by <Editor> (<publisher>)'.

    The author is the person whose work it is; the named editor is apparatus.
    Previously `title_edited_by_author` claimed this shape and produced
    nonsense bylines ('Jeremy Bentham, Essays on Logic… Edited by Philip
    Schofield (London, UCL Press, 2025)' -> author 'UCL Press, 2025), pp. lxxvi
    + 519'), found 2026-08-08.
    """
    t = re.sub(r'\s+', ' ', re.sub(r'</?[a-zA-Z]+>', '', title or '')).replace('&amp;', '&').strip()
    m = re.match(r'^([A-ZÀ-Þ][^,]{2,45}),\s+(.+?),\s+(?:Edited|Translated|Trans\.|Ed\.)\s*'
                 r'(?:by\s+)?[^(]{3,80}\(.*$', t, re.I)
    if not m:
        return None
    author, book = m.group(1).strip(), m.group(2).strip().rstrip('.,;: ')
    if len(book) < 4 or _pub_phrase(book) or re.search(r'\bpp\.|\d{4}', book):
        return None
    w = author.split()
    if not (2 <= len(w) <= 5) or re.search(r'\d', author):
        return None
    if w[0].lower().rstrip('.,') in {'the', 'a', 'an'}:
        return None
    af, _, al = author.rpartition(' ')
    if not al:
        return None
    return {
        'book_title': book, 'book_author_first': af, 'book_author_last': al,
        'is_edited_volume': False, 'has_multiple_authors': False,
        'needs_doi_scrape': False, 'format': 'author_title_editedby',
    }


def _parse_wiley_glued_authorlist(title: str):
    """Parse Wiley's '<Title><FirstLast>, <FirstLast>, and <FirstLast>, City:
    Publisher, Year. NNN pp. ISBN…' style, where the space between the title
    and the first author is lost and every name is glued (Bioethics).

    Distinct from _parse_wiley_by_citation, which needs a 'By' marker, and from
    _parse_glued_citation, which expects a single 2-3 word name before the
    city. Found 2026-08-12: 'Rethinking Conscientious Objection in Health
    CareAlbertoGiubilini, UdoSchuklenk, FrancescaMinerva, and JulianSavulescu…'
    was landing as title '265 pp' with three of the four authors lost.
    """
    t = re.sub(r'\s+', ' ', re.sub(r'</?[a-zA-Z]+>', '', title or '')).replace('&amp;', '&')
    for a, b in (('‐', '-'), ('‑', '-'), ('–', '-'), ('’', "'")):
        t = t.replace(a, b)
    t = t.strip()
    if '<i>' in (title or '') or '<em>' in (title or ''):
        return None
    if not (_PUB_PHRASE.search(t) and re.search(r'\d+\s*pp\b|ISBN', t, re.I)):
        return None
    if re.search(r'\breview of\b|\(review\)|\bby\s+[A-ZÀ-Þ]', t, re.I):
        return None                      # owned by the 'by'-marker parsers
    segs = [s.strip() for s in t.split(',')]
    # everything up to the 'City: Publisher' segment is title + authors
    cut = next((i for i, s in enumerate(segs) if ':' in s), None)
    if cut is None or cut < 1:
        return None
    head = segs[:cut]
    # trailing run of glued capitalised words on the first segment:
    # 'Health CareAlbertoGiubilini' -> ['Care','Alberto','Giubilini']
    m = re.search(r'((?:[A-ZÀ-Þ][a-zà-ÿ]+){2,})$', head[0])
    if not m:
        return None
    words = re.findall(r'[A-ZÀ-Þ][a-zà-ÿ]+', m.group(1))
    if len(words) < 3:
        return None                      # need title-word + First + Last
    book = re.sub(r'\s+', ' ',
                  head[0][:m.start()] + ' ' + ' '.join(words[:-2])).strip().rstrip('.,;: ')
    names = [' '.join(words[-2:])]
    for s in head[1:]:
        s = re.sub(r'^and\s+', '', s).strip()
        s = re.sub(r'([a-zà-ÿ])([A-ZÀ-Þ])', r'\1 \2', s)   # unglue FirstLast
        if not re.fullmatch(r"[A-ZÀ-Þ][\w.'-]*(?:\s+[A-ZÀ-Þ][\w.'-]*){0,3}", s):
            return None
        names.append(s)
    if len(book) < 5 or _pub_phrase(book) or len(names) > 6:
        return None
    joined = (', '.join(names[:-1]) + ' and ' + names[-1]) if len(names) > 1 else names[0]
    af, _, al = joined.rpartition(' ')
    if not al:
        return None
    return {
        'book_title': book, 'book_author_first': af, 'book_author_last': al,
        'is_edited_volume': False, 'has_multiple_authors': len(names) > 1,
        'needs_doi_scrape': False, 'format': 'wiley_glued_authorlist',
    }


def _collapse_duplicated_citation(title: str) -> str:
    """Collapse Sage records that print the whole citation twice.

    Political Theory (and other Sage journals) deposit titles like
        "Book Review: <Title> , by <First Last> <Title>, by <LastFirst>, <pub>"
    where the title and byline repeat. Whichever branch then parses it, the
    duplicate leaks: the author came out as "Alyssa Battistoni Free Gifts" in
    the DB, and as the inverted "Battistoni / Alyssa" when parsed fresh
    (found 2026-08-31).

    If a long opening run of the title occurs a second time, cut there. A real
    title repeating 30+ consecutive characters of itself does not happen.
    """
    t = re.sub(r'\s+', ' ', title or '').strip()
    probe_src = re.sub(r'^\s*(?:book\s+review|review)\s*:\s*', '', t, flags=re.I)
    if len(probe_src) < 60:
        return title
    probe_src = re.split(r',\s*by\s+', probe_src, maxsplit=1, flags=re.I)[0]
    probe = probe_src[:40].strip()
    if len(probe) < 20:
        return title
    second = t.find(probe, t.find(probe) + 1)
    if second > 0:
        # the second copy can carry its own "Book Review:" label
        head = re.sub(r'\s*(?:book\s+review|review)\s*:\s*$', '', t[:second], flags=re.I)
        return head.strip().rstrip(' ,;')
    return title


# ---------------------------------------------------------------------------
# Full-citation bylines: "Title, by Author. Publisher, City, Year. NNN pp. £p"
#
# New Blackfriars deposits its whole review header as the Crossref title, and
# several other journals use the same shape. Multiple books in one review are
# joined with " - ". Left unparsed these rows kept the byline inside the title
# and, when a looser branch caught them, dropped publisher text into the author
# field ("Philip Rieff. Faber").  Found 2026-08-31.
# ---------------------------------------------------------------------------

# religious-order and academic suffixes the user wants preserved on the surname
_ORDER_SUFFIX = re.compile(
    r'^(?:O\.P|S\.J|S\.S|O\.S\.B|O\.S\.A|C\.S\.C|O\.F\.M|O\.Carm|C\.SS\.R|S\.D\.B|'
    r'C\.P|O\.Cist|S\.V\.D|O\.M\.I|F\.S\.C|Jr|Sr|III?)\.?$', re.I)

# a token that can legitimately appear inside a personal name
_NAME_TOKEN = re.compile(
    r"^(?:(?:[A-ZÀ-Þ]\.-?){1,5}|[A-ZÀ-Þ][\w'’\-]*|von|van|der|den|del|de|di|du|la|le|"
    r"dos|das|ten|ter|af|al|bin|ibn|St\.?)$")

# a token that is nothing but initials ("G.P.", "F.-H.") never closes the byline
_ALL_INITIALS = re.compile(r'^(?:[A-ZÀ-Þ]\.-?){1,5}$')

# text that means the byline has ended and the imprint has begun
_IMPRINT_STOP = re.compile(
    r'^(?:trans|translated|tr|ed|eds|edited|editor|editors|with|introduction|'
    r'foreword|preface|press|publications?|publishers?|books?|ltd|inc|'
    r'university|univ|paperback|hardback|pp|vol|vols)\b\.?,?$', re.I)


def _split_citation_books(raw: str):
    """Split a multi-book citation header into one segment per book.

    Books are joined with " - " or "; ". Only split where the following segment
    is itself a citation (it carries its own ", by"/", edited by" byline), so
    hyphenated titles and volume lists like "(Vol. 1: 1815-1846; Vol. 2: ...)"
    stay intact.
    """
    text = re.sub(r'\s+', ' ', raw or '').strip()
    parts = re.split(r'(\s+[-\u2013\u2014]\s+|;\s+)', text)
    if len(parts) == 1:
        return parts
    out, buf = [], parts[0]
    for i in range(1, len(parts), 2):
        sep, nxt = parts[i], parts[i + 1] if i + 1 < len(parts) else ''
        balanced = buf.count('(') == buf.count(')')
        if balanced and re.search(r',\s*(?:by|edited by|ed\.\s*by)\s+[A-ZÀ-Þ]', nxt, re.I):
            out.append(buf)
            buf = nxt
        else:                      # separator belongs inside the title
            buf += sep + nxt
    out.append(buf)
    return out


_BARE_ORDER = re.compile(r"([a-z\u2019'])\s?(OP|SJ|OSB|OFM|OSA|CSC|CSSR|SDB|SSp|CP)\b\.?")


def _order_dots(abbrev: str) -> str:
    """OP -> O.P."""
    return '.'.join(abbrev.upper()) + '.'


def _name_group(group: str):
    """Parse one comma-delimited group into name tokens.

    Returns (tokens, reason) where reason says why the scan stopped:
    None/'period'/'suffix' mean the group was a clean personal name;
    'imprint'/'nonname' mean it was really publisher or series text.
    """
    out = []
    for tok in group.split():
        bare = tok.strip()
        if not bare:
            continue
        if _IMPRINT_STOP.match(bare) or re.match(r'^[A-Z]{2,}$', bare):
            return out, 'imprint'
        if bare.lower() in ('and', '&'):
            out.append(bare)
            continue
        if _ORDER_SUFFIX.match(bare):
            out.append(bare if bare.endswith('.') else bare + '.')
            return out, 'suffix'
        core = bare.rstrip('.')
        if not (_NAME_TOKEN.match(bare) or _NAME_TOKEN.match(core)):
            return out, 'nonname'
        out.append(bare)
        # a period after a full word (not a run of initials) ends the byline
        if bare.endswith('.') and len(core) > 1 and not _ALL_INITIALS.match(bare):
            return out, 'period'
    return out, None


def _author_from_byline(rest: str) -> str:
    """Take the personal-name run off the front of the post-'by' remainder.

    Walks comma-delimited groups. A later group is only treated as another
    author when it actually reads like a personal name (two or more name
    tokens, or an explicit "and"); this is what keeps imprints out of the
    author field -- "by Peter Tyler, Bloomsbury, London" stops at Tyler.
    """
    rest = rest.strip()
    # Wiley glues the order suffix onto the surname: "SchillebeeckxO.P.", "MooreOP"
    rest = re.sub(r"([a-z\u2019'])((?:[A-Z]\.){2,})", r'\1, \2', rest)
    rest = _BARE_ORDER.sub(lambda m: m.group(1) + ', ' + _order_dots(m.group(2)), rest)
    rest = rest.split(';')[0]

    names, first = [], True
    for group in rest.split(','):
        group = group.strip()
        if not group:
            continue
        if not first:
            lead = re.sub(r'^(?:and|&)\s+', '', group, flags=re.I)
            plausible = (len(lead.split()) >= 2 or _ORDER_SUFFIX.match(lead)
                         or group.lower().startswith(('and ', '& ')))
            if not plausible:
                break
        toks, reason = _name_group(group)
        if not toks:
            break
        real = [t for t in toks if t.lower() not in ('and', '&')]
        if not first:
            # "…, Teneo Press" / "…, Cambridge Papers in Social Anthropology"
            if reason in ('imprint', 'nonname'):
                break
            if len(real) < 2 and not (len(real) == 1 and _ORDER_SUFFIX.match(real[0])):
                break
        names.append(' '.join(toks))
        first = False
        if reason:
            break
    joined = ', '.join(names)
    joined = re.sub(r',\s*(and|&)\s+', r' \1 ', joined)
    joined = re.sub(r'\s+', ' ', joined).strip()
    joined = re.sub(r'\s*(?:and|&)$', '', joined, flags=re.I).strip()
    return joined.rstrip('.,') if joined else ''


def parse_citation_byline(raw: str):
    """Parse a 'Title, by Author. Imprint' header into one dict per book."""
    books = []
    for seg in _split_citation_books(raw):
        # earliest byline marker wins, so "X by Author, edited by Editor" keeps
        # Author rather than the editor; "edited by" is tried before bare "by"
        # so "Edited" is not left behind in the title
        m = re.search(
            r'^(.{4,}?)(,\s*|\.\s+|\s+)(?:edited by|ed\.\s*by|edited|eds?\.|by)\s+(.+)$', seg, re.I)
        if not m:
            continue
        had_comma = m.group(2).lstrip().startswith(',') or m.group(2).startswith(',')
        if not had_comma:
            # no comma -- only a byline if a real imprint follows the name
            if not re.search(r'\bpp\b|\u00a3|\b(?:18|19|20)\d{2}\b|Press|Publish|'
                             r'Books|Ltd|&', m.group(3)):
                continue
        title = m.group(1).strip().rstrip(' ,;')
        author = _author_from_byline(m.group(3))
        if not title or not author:
            continue
        # a trailing imprint fragment is not a title
        if re.search(r'\bpp\b|\u00a3|\$|\b\d{4}\b|\bPress\b|\bLondon\b|\bs\.\s*$', title):
            if not re.match(r'^[A-ZÀ-Þ]', title) or re.search(r'\bpp\b|\u00a3', title):
                continue
        edited = bool(re.search(r'(?:^|[\s,.)])(?:edited by|ed\.\s*by|edited|eds?\.)\s',
                                seg, re.I))
        # keep an order suffix attached to the surname: "Schillebeeckx, O.P."
        sm = re.match(r'^(.*?)[\s,]+((?:[A-Z]\.)+[A-Z]\.?)$', author)
        suffix = ''
        if sm:
            suffix = ', ' + sm.group(2).rstrip('.') + '.'
            author = sm.group(1).strip().rstrip(',')
        parts = author.split()
        if len(parts) < 2:
            continue
        books.append({
            'book_title': title,
            'book_author_first': ' '.join(parts[:-1]),
            'book_author_last': parts[-1] + suffix,
            'is_edited_volume': edited,
            'has_multiple_authors': ' and ' in author or ',' in author,
            'needs_doi_scrape': False,
            'format': 'citation_byline',
        })
    # A review of a boxed commentary series lists a dozen pamphlets in one
    # citation ("1 John, by B. Robinson; James, by L. Bright; ..."). Splitting
    # those produced a row per pamphlet titled "Romans", "Galatians", "Daniel".
    # A genuine combined review covers a handful of full-length books, so a long
    # run of very short titles means a series listing, not separate books.
    if len(books) > 4:
        lengths = sorted(len(b['book_title']) for b in books)
        if lengths[len(lengths) // 2] < 25:
            return books[:1]
    return books


# A reference work names itself: "<The> <Publisher?> Handbook/Companion/Guide
# of/to <subject>". Anchored at the start so "Some notes on The Palgrave
# Handbook of Russian Thought" (a symposium contribution, not a review) and
# "Introduction to the Special Issue" are both excluded.
_REFWORK_NOUN = (r'(?:handbook|companion|guide|encyclopedia|encyclopaedia|anthology|'
                 r'dictionary|reader|introduction|casebook|sourcebook)')
_REFWORK_IMPRINT = (r'(?:Routledge|Blackwell|Bloomsbury|Continuum|Hackett|Palgrave|'
                    r'Broadview|Polity|Springer|Brill|Wiley|Verso|Rowman|Oxford|'
                    r'Cambridge|Princeton|Norton|Columbia|Edinburgh|Sage)')
_REFERENCE_WORK = re.compile(
    r'^(?:'
    r'(?:the|a|an)\s+(?:[\w&.\u2019\'-]+\s+){0,3}' + _REFWORK_NOUN +
    r'|' + _REFWORK_IMPRINT + r'\s+(?:[\w&.\u2019\'-]+\s+){0,2}' + _REFWORK_NOUN +
    r')\s+(?:to|of)\s+\S', re.I)


# ---------------------------------------------------------------------------
# "Review of: <Author>, <Title>, <Place>, <Publisher>, <Year>, <N> pages, ISBN"
#
# Studies in East European Thought (and other Springer titles) deposit the whole
# citation behind a "Review of:" marker. Every generic branch mis-split these --
# 28 of 55 recent records were dropped outright and the rest kept publisher text
# in the title (found 2026-09-12).
# ---------------------------------------------------------------------------

_BIB_JUNK = re.compile(
    r'ISBN|\bpages?\b|\bpp\b|[€$£]|\b(?:hardback|paperback|hbk|pbk|cloth|e-?book|'
    r'open access|print)\b', re.I)
# a segment ENDING in "(eds.)" puts the editors before the title; one STARTING
# with "eds." puts them after it -- opposite meanings, so they are matched apart
_ED_SUFFIX = re.compile(
    r'\(?\b(?:eds?|editors?|editors?\s+and\s+compilers?|comps?)\b\.?\)?\s*:?\s*$', re.I)
_ED_PREFIX = re.compile(r'^(?:eds?\.|edited\s+by|trans\.|translated\s+by|'
                        r'with\s+an?\s+\w+\s+by)\s', re.I)
_ROLE_MARK = re.compile(r'\s*\((?:author|editor|translator|trans\.?|ed\.?)s?\)\s*$', re.I)
_PARTICLES = {'de', 'del', 'van', 'von', 'der', 'den', 'di', 'du', 'la', 'le', 'and', '&'}

# Publishing cities. Without this the tail-trimmer cannot tell a place from a
# word in the title: "Russian Political Philosophy: Anarchy, Authority,
# Autocracy, Edinburgh, Edinburgh University Press" lost two subtitle terms
# because they look exactly like city names in isolation (found 2026-09-12).
_PUB_CITY = {
    'london', 'new york', 'oxford', 'cambridge', 'chicago', 'boston', 'princeton',
    'ithaca', 'berkeley', 'stanford', 'evanston', 'madison', 'minneapolis',
    'bloomington', 'baltimore', 'philadelphia', 'pittsburgh', 'durham', 'toronto',
    'montreal', 'edinburgh', 'manchester', 'leiden', 'cham', 'dordrecht', 'berlin',
    'munich', 'münster', 'muenster', 'frankfurt', 'paris', 'moscow', 'moskva',
    'amsterdam', 'stockholm', 'helsinki', 'vienna', 'wien', 'zurich', 'zürich',
    'basel', 'milan', 'milano', 'rome', 'roma', 'madrid', 'barcelona', 'warsaw',
    'warszawa', 'prague', 'praha', 'budapest', 'kyiv', 'kiev', 'st petersburg',
    'saint petersburg', 'indianapolis', 'notre dame', 'albany', 'lanham', 'farnham',
    'aldershot', 'burlington', 'abingdon', 'basingstoke', 'houndmills', 'brighton',
    'copenhagen', 'oslo', 'tallinn', 'riga', 'vilnius', 'belgrade', 'sofia',
    'bucharest', 'istanbul', 'tokyo', 'beijing', 'singapore', 'sydney', 'melbourne',
    'los angeles', 'san francisco', 'seattle', 'atlanta', 'nashville', 'lincoln',
    'lawrence', 'athens', 'columbia', 'charlottesville', 'ann arbor', 'east lansing',
    'dublin', 'cardiff', 'swansea', 'leuven', 'louvain', 'brussels', 'ghent',
    # Central and Eastern European imprints show up constantly in this corpus
    'zielona gora', 'zielona góra', 'zeliona gura', 'lublin', 'krakow', 'kraków',
    'katowice', 'poznan', 'poznań', 'gdansk', 'gdańsk', 'torun', 'toruń',
    'wroclaw', 'wrocław', 'lodz', 'łódź', 'minsk', 'tbilisi', 'yerevan', 'baku',
    'almaty', 'novosibirsk', 'kazan', 'ekaterinburg', 'yekaterinburg', 'perm',
    'voronezh', 'rostov', 'nizhnii novgorod', 'sankt-peterburg', 'oberägeri',
    'fairfax', 'cham', 'wiesbaden', 'göttingen', 'tübingen', 'heidelberg',
    'hamburg', 'cologne', 'köln', 'stuttgart', 'leipzig', 'dresden', 'bern',
    # BJHS imprints (2026-11)
    'new haven', 'new jersey', 'new brunswick', 'turnhout', 'chennai',
    'hong kong', 'shanghai', 'beijing', 'taipei', 'abingdon', 'basingstoke',
    'new delhi', 'cape town', 'pune', 'mexico city', 'buenos aires',
}


def _split_outside_parens(text):
    """Split on commas that are not inside brackets.

    "(Galle, 1887-1901)" and "[Marxism and the classics: from Lenin, to X]"
    are single units; splitting inside them stranded half a title and made the
    year-anchor fire in the middle of a book's own title.
    """
    out, buf, depth = [], [], 0
    for ch in text or '':
        if ch in '([{\u201c\u2018':
            depth += 1
        elif ch in ')]}\u201d\u2019':
            depth = max(0, depth - 1)
        if ch == ',' and depth == 0:
            out.append(''.join(buf))
            buf = []
        else:
            buf.append(ch)
    out.append(''.join(buf))
    return [x.strip() for x in out]


def _seg_is_name(seg):
    """A comma-segment that reads as a personal name, or a short "A and B" list."""
    seg = _ROLE_MARK.sub('', (seg or '').strip())
    seg = _ED_SUFFIX.sub('', seg).strip().rstrip(',')
    seg = re.sub(r'^(?:and|&)\s+', '', seg, flags=re.I).strip()
    if not seg or re.search(r'\d', seg) or _BIB_JUNK.search(seg):
        return False
    names = [n.strip() for n in re.split(r'\s+and\s+|\s*&\s*', seg) if n.strip()]
    if not (1 <= len(names) <= 4):
        return False
    for name in names:
        toks = name.split()
        if not (1 <= len(toks) <= 4):
            return False
        for t in toks:
            if t.lower() in _PARTICLES:
                continue
            # allow deGraffenried / d'Alembert / O'Neill as well as plain caps
            if not re.match(r"^(?:[A-ZÀ-Þ]|[a-z]{1,3}(?=[A-ZÀ-Þ])|[dolDOL][’'])"
                            r"[\w.’'-]*$", t):
                return False
    return True


def strip_trailing_imprint(title):
    """Cut "… Place: Publisher, Year. Pp. …" off the end of a book title.

    BJHS deposits the whole citation with no separator between title and
    place: "Proxies: The Cultural Work of Standing In London: MIT Press,
    2021. Pp. 228". The place must be a known publishing city (or a list of
    them, or "City, ST"), followed by a colon, then a publisher and a year;
    a greedy capitalised-words rule would eat the title instead.
    """
    m = re.search(r':\s*[^:]{2,120}?,\s*(?:1[5-9]|20)\d\d\b', title)
    if m:
        head = title[:m.start()]
        words = head.split(' ')
        best = None
        for k in range(1, min(len(words), 25) + 1):
            place = ' '.join(words[-k:]).strip(' .,')
            parts = [x.strip().lower() for x in re.split(r',\s*|\s+and\s+|\s*&\s*|/', place) if x.strip()]
            if parts and all(x in _PUB_CITY or re.fullmatch(r'[a-z]{2}', x) for x in parts) \
                    and parts[0] in _PUB_CITY:
                best = len(' '.join(words[:-k]))
        if best:
            return title[:best].rstrip(' .,;:')
    return title


def _strong_imprint(seg):
    """Unmistakable publisher or physical-description text.

    Deliberately excludes a bare city (_CITE_PUB lists "Oxford", "Edinburgh"
    and friends, which are equally at home in a book's title).
    """
    seg = (seg or '').strip()
    if not seg:
        return True
    if _BIB_JUNK.search(seg):
        return True
    if re.fullmatch(r'[^A-Za-zÀ-ÿ]*(?:1[6-9]|20)\d{2}[^A-Za-zÀ-ÿ]*', seg):
        return True                       # a bare year / year range
    if _pub_phrase(seg):        # reference-work aware: "The Blackwell Companion…"
        return True                # is a title, "Oxford: Blackwell" is an imprint
    return bool(re.search(r'\b(?:Press|University|Univ|Verlag|Publications?|Publishers?|'
                          r'Publishing|Books|Editions?|Edizioni|Editrice|Izdatel\w*|Nauka|House)\b', seg, re.I))


def _is_place(seg):
    seg = (seg or '').strip().rstrip('.')
    if not seg:
        return False
    if re.match(r'^[A-Z]{2}$', seg):             # US state code: "MA", "IL"
        return True
    parts = [x.strip() for x in re.split(r'\s+and\s+|\s*&\s*|/', seg) if x.strip()]
    return bool(parts) and all(p.lower() in _PUB_CITY or re.match(r'^[A-Z]{2}$', p)
                               for p in parts)


def _trim_citation_tail(segs, cut_at_year):
    """Drop the place/publisher tail without eating the title.

    A greedy rule ate whole titles here -- "Marx's Russian Moment" and even
    "Vesa Oittinen" look like capitalised place names in isolation. So: strong
    imprint text unbounded, known cities unbounded, and at most one unknown
    segment where the year told us a publisher must sit.
    """
    segs = list(segs)
    floor = 1 if segs else 0          # something must survive the trim
    # The one segment we may drop on faith is the publisher sitting immediately
    # before the year -- and only there. Spending this budget later ate real
    # titles ("Vremya antiistorii", ", Ideas").
    unknown_budget = 1 if cut_at_year else 0
    first = True
    while len(segs) > floor:
        last = segs[-1].strip()
        if _strong_imprint(last) or _is_place(last):
            state_code = bool(re.match(r'^[A-Z]{2}$', last.strip().rstrip('.')))
            segs.pop()
            first = False
            if state_code and segs and len(segs) > 2 and len(segs[-1].split()) <= 2 \
                    and re.match(r'^[A-ZÀ-Þ]', segs[-1].strip()):
                segs.pop()               # "Fairfax, VA" -- the town before the code
            continue
        if (first and unknown_budget and len(segs) > 2
                and len(last.split()) <= 3 and re.match(r'^[A-ZÀ-Þ]', last)):
            segs.pop()
            unknown_budget = 0
            first = False
            continue
        break
    return segs


def _parse_review_of_citation(title):
    """'Review of: <Author>, <Title>, <Place>, <Publisher>, <Year>, <N> pages, ISBN'

    Studies in East European Thought and other Springer journals deposit the
    whole citation behind a "Review of:" marker. Every generic branch mis-split
    these: 28 of 55 recent records were dropped outright and the rest kept
    publisher text in the title (found 2026-09-12).
    """
    t = re.sub(r'\s+', ' ', re.sub(r'</?[a-zA-Z]+>', '', title or '')).replace('&amp;', '&').strip()
    m = re.match(r'^review\s+of\s*:\s*(.+)$', t, re.I)
    if not m:
        # Springer journals sometimes head the piece with an essay title:
        # "Kojève Without Unison: A Polyphonic Volume…—Review of: Tyrants at
        # Work…". Only an em/en dash introduces it, so ordinary hyphenated
        # titles are unaffected (found 2026-09-20).
        # _normalize() has already folded em/en dashes to "-", so accept any of
        # them; "- Review of:" is specific enough not to fire on ordinary text
        m = re.match(r'^.{0,160}?[\u2014\u2013-]\s*review\s+of\s*:\s*(.+)$', t, re.I)
    if not m:
        return None
    body = m.group(1).strip()
    # "Cucciolla (ed.): Dimensions and challenges…" has no comma after the
    # marker, so the whole citation arrives as one segment
    body = re.sub(r'\s*\((eds?|editors?)\.?\)\s*:\s*', r' (\1.), ', body, flags=re.I)
    segs = _split_outside_parens(body)

    cut_at_year = False
    for i, seg in enumerate(segs):
        # a bare year segment, or a year immediately followed by an extent
        # ("2021", "2021.", "1998, 300 pages"). A year that merely opens a
        # longer segment belongs to the title: "(1906-1943): Idee - Institution".
        if (re.match(r'^\(?(?:1[6-9]|20)\d{2}\)?[.,;]?$', seg)
                or re.match(r'^\(?(?:1[6-9]|20)\d{2}\)?[.,;]?\s+\d+\s*(?:pp|pages)\b',
                            seg, re.I)):
            segs, cut_at_year = segs[:i], True
            break
    # people credited AFTER the title end it ("…, eds. Barbara Hallensleben, …")
    trailing_editors = ''
    for i, seg in enumerate(segs):
        if _ED_PREFIX.match(seg):
            # "…, eds. Marco Filoni and Massimo Palma, Pisa, …" — the title ends
            # here, but for an edited volume those names ARE the book's author
            tail = [re.sub(r'^(?:eds?\.|edited by)\s*', '', seg, flags=re.I).strip()]
            for nxt in segs[i + 1:]:
                # a further editor is a full name; a single capitalised word is
                # the city ("Pisa") and ends the list
                if (len(nxt.split()) >= 2 and _seg_is_name(nxt)
                        and not _is_place(nxt) and not _strong_imprint(nxt)):
                    tail.append(nxt.strip())
                else:
                    break
            if re.match(r'^eds?\.|^edited by', seg, re.I):
                trailing_editors = ', '.join(x for x in tail if x)
            segs, cut_at_year = segs[:i], False
            break
    segs = [s for s in _trim_citation_tail(segs, cut_at_year) if s]
    if not segs:
        return None

    author, title_segs, edited = '', [], False
    roles = [bool(re.search(r'\((?:author|editor|translator)s?\)', s, re.I)) for s in segs]

    # "<Name> (author), <Name> (translator), <Title>"
    if any(roles):
        keep = [s for s in segs if re.search(r'\((?:author|editor)s?\)', s, re.I)]
        rest = [s for s in segs if not re.search(r'\((?:author|editor|translator)s?\)', s, re.I)]
        if keep and rest:
            author = ', '.join(_ROLE_MARK.sub('', k).strip() for k in keep)
            title_segs = rest
            edited = any(re.search(r'\(editors?\)', k, re.I) for k in keep)
    if not title_segs:
        # "<Editors…> (eds.), <Title>"  /  "<A>, <B>, and <C> eds., <Title>"
        # A title whose own commas make a list ("Poles, Polonia, and the Quest
        # for Liberty") must not be read as "<Author>, <Title>". A continuation
        # segment starting with a lowercase connective gives it away, but only
        # when the first segment is a lone word that could belong to the list.
        _list_title = (len(segs[0].split()) == 1
                       and any(re.match(r'^(?:and|or|the|a|an|with|in|of)\s', x, re.I)
                               for x in segs[1:]))

        def _closes_editor_list(x):
            return _ED_SUFFIX.search(x) and (_seg_is_name(x)
                                             or re.fullmatch(r'\(?eds?\b\.?\)?', x.strip(), re.I))
        ed_at = next((i for i, s in enumerate(segs) if _closes_editor_list(s)), None)
        if (ed_at is not None and ed_at + 1 < len(segs)
                and all(_seg_is_name(s) or _closes_editor_list(s) for s in segs[:ed_at + 1])):
            names = [_ED_SUFFIX.sub('', s).strip().rstrip(',') for s in segs[:ed_at + 1]]
            author = ', '.join(n for n in names if n)
            title_segs, edited = segs[ed_at + 1:], True
        # inverted "Last, First, <Title>"
        elif _list_title:
            title_segs = segs
        elif (len(segs) >= 3 and len(segs[0].split()) == 1 and _seg_is_name(segs[0])
              and _seg_is_name(segs[1]) and len(segs[1].split()) <= 2
              and not _seg_is_name(segs[2])
              and re.match(r'^[A-ZÀ-Þ\u201c\u2018\"\'(\[]', segs[2])):
            author, title_segs = f'{segs[1]} {segs[0]}', segs[2:]
        # "<Author>, <Title>"
        elif _seg_is_name(segs[0]) and len(segs) >= 2:
            author, title_segs = segs[0], segs[1:]
        # "<Title>, <Author>"
        elif len(segs) >= 2 and _seg_is_name(segs[-1]) and not _is_place(segs[-1]):
            author, title_segs = segs[-1], segs[:-1]
        else:
            title_segs = segs

    book = ', '.join(title_segs).strip().rstrip('.,;: ')
    if len(book) < 4 or _pub_phrase(book):
        return None
    if not author and trailing_editors:
        author, edited = trailing_editors, True
    author = re.sub(r'^(?:and|&)\s+', '', author).strip().rstrip('.,')
    parts = author.split()
    af, al = (' '.join(parts[:-1]), parts[-1]) if len(parts) > 1 else ('', author)
    return {
        'book_title': book,
        'book_author_first': af,
        'book_author_last': al,
        'is_edited_volume': edited,
        'has_multiple_authors': bool(re.search(r',|\band\b|&', author)),
        'needs_doi_scrape': not al,
        'format': 'review_of_citation',
    }


def _parse_author_period_title(title: str):
    """Parse the Symbolic Logic house style:
    "<Author>. <Title>. <Series>, <Publisher>, <Year>, <extent>."

    The Journal and Bulletin of Symbolic Logic lead with the author, then the
    title, then the imprint, all period-separated. Generic branches split on
    the wrong period and produced things like author "Peter Smith. An
    introduction to" / title "theorems" (found 2026-09-20).
    """
    t = re.sub(r'\s+', ' ', re.sub(r'</?[a-zA-Z]+>', '', title or '')).replace('&amp;', '&').strip()
    if re.match(r'^\s*(?:book\s+)?review\s*(?::|of\b)', t, re.I):
        return None                      # owned by the review-of branches
    m = re.match(
        r"^([A-ZÀ-Þ][\w.’'-]*(?:\s+[A-ZÀ-Þ][\w.’'-]*){0,3})\.\s+(.{6,}?)\.\s+(.+)$", t)
    if not m:
        return None
    author, book, tail = (x.strip() for x in m.groups())
    # the tail must read as an imprint, or this is just prose with full stops
    if not re.search(r'\b(?:19|20)\d{2}\b|\bpp\b|\bPress\b|University|Verlag|'
                     r'\bISBN\b|\bvol\b', tail, re.I):
        return None
    if not _looks_like_author_name(author) or re.search(r'\d', author):
        return None
    # an author run is 2-4 words; one bare word is usually a title fragment
    if not (2 <= len(author.split()) <= 4):
        return None
    if len(book) < 6 or _pub_phrase(book) or re.search(r'\d\s*pp\b|ISBN', book):
        return None
    first, _, last = author.rpartition(' ')
    return {
        'book_title': book.rstrip('.,;: '),
        'book_author_first': first,
        'book_author_last': last,
        'is_edited_volume': bool(re.search(r'\beds?\b\.?|\beditors?\b', tail, re.I)),
        'has_multiple_authors': False,
        'needs_doi_scrape': False,
        'format': 'author_period_title',
    }



def _parse_title_translator(title: str):
    """"<Title>. Tr./Trans. <Translator>, <Publisher>, <Year>. Pp. N."

    Dialogue and others cite a translation with no author in the string at all
    ("Aristotle's Categories and De Interpretatione. Tr. J. L. Ackrill, Oxford
    University Press, 1963."). Generic branches split at the wrong period and
    made the translator the title (found 2026-09-20).
    """
    t = re.sub(r'\s+', ' ', re.sub(r'</?[a-zA-Z]+>', '', title or '')).strip()
    m = re.match(r'^(.{6,}?)[.,]\s+(?:Tr|Trans|Translated)\.?\s+(?:by\s+)?([A-ZÀ-Þ].{2,})$',
                 t, re.I)
    if not m:
        return None
    book, tail = m.group(1).strip().rstrip('.,;: '), m.group(2)
    if not re.search(r'\b(?:19|20)\d{2}\b|\bpp\b|Press|University', tail, re.I):
        return None
    if len(book) < 6 or _pub_phrase(book):
        return None
    return {
        'book_title': book,
        'book_author_first': '',
        'book_author_last': '',
        'is_edited_volume': False,
        'has_multiple_authors': False,
        'needs_doi_scrape': True,      # author resolved by enrichment
        'format': 'title_translator',
    }



# ---------------------------------------------------------------------------
# "<Authors>[, eds.] <i>Title</i>. City: Publisher, Year. Pp. N." (HOPOS)
#
# The University of Chicago Press house style puts the book's authors or
# editors first and the title in italics. Nothing matched it, so the generic
# splitters took the names for the title and the first words of the real title
# for the author: 38 HOPOS rows on 2026-10-11 read "Michael Heidelberger and
# Gregor Schiemann" by "The Significance". The italics settle it: the span is
# the title, and a plain list of names in front of it is who wrote the book.
# ---------------------------------------------------------------------------
_IC_PARTICLES = {"van", "von", "de", "der", "den", "del", "della", "di", "du", "da", "la", "le", "ten", "ter"}
_IC_NOT_NAMES = {"the", "a", "an", "of", "in", "on", "and", "for", "to", "review", "reviews", "book",
                 "essay", "symposium", "introduction", "response", "reply", "comments", "remarks"}


def _ic_is_name(name: str) -> bool:
    toks = name.replace(",", " ").split()
    if not (2 <= len(toks) <= 6):
        return False
    for t in toks:
        if re.fullmatch(r"[A-Z]\.", t):          # an initial; "A." is not the word "a"
            continue
        low = t.lower().strip(".")
        if low in _IC_PARTICLES or low in ("jr", "sr", "ii", "iii"):
            continue
        if low in _IC_NOT_NAMES or not re.match(r"^[A-Z\u00C0-\u024F]", t):
            return False
        if re.search(r"\d", t):
            return False
    return True


def _ic_split_names(lead: str):
    lead = re.sub(r"\s+", " ", lead).strip(" .,;:")
    names = [n.strip() for n in re.split(r"\s*,\s*(?:and\s+)?|\s+and\s+|\s*&\s*", lead) if n.strip()]
    return names if names and all(_ic_is_name(n) for n in names) else None


def _parse_italic_citation(title: str):
    m = re.match(r"^(?P<lead>[^<]{4,260}?)\s*<i>(?P<book>.+?)</i>\s*(?P<rest>.*)$", title, re.S)
    if not m:
        return None
    rest = m.group("rest")
    # only a real citation: the publisher, year and page count follow the title
    if not re.search(r"\b(1[5-9]|20)\d\d\b|\bPp\.", rest):
        return None
    lead = m.group("lead").strip()
    edited = bool(re.search(r",?\s*\beds?\.?\s*$", lead, re.I))
    lead = re.sub(r",?\s*\beds?\.?\s*$", "", lead, flags=re.I)
    names = _ic_split_names(lead)
    if names is None:
        # A review essay's own heading can be glued on in front of the names:
        # "...Seventeenth-Century ScienceDaniel Garber and Sophie Roux". Take the
        # names after the last glued boundary, if what remains is a heading.
        for b in reversed([x.start() + 1 for x in re.finditer(r"[a-z\"\u201d'](?=[A-Z][a-z])", lead)]):
            if len(lead[:b].split()) >= 3:
                names = _ic_split_names(lead[b:])
                if names:
                    break
    if not names:
        return None
    book = re.sub(r"<[^>]+>", "", m.group("book"))
    book = re.sub(r"\s+", " ", book).strip(" .,;")
    if len(book) < 3:
        return None

    def split(n):
        toks = n.split()
        i = len(toks) - 1
        if toks[i].lower().strip(".") in ("jr", "sr", "ii", "iii") and i > 1:
            i -= 1
        while i > 1 and toks[i - 1].lower() in _IC_PARTICLES:
            i -= 1
        return " ".join(toks[:i]), " ".join(toks[i:])

    if len(names) == 1:
        first, last = split(names[0])
    else:
        lf, last = split(names[-1])
        first = (", ".join(names[:-1]) + " and " + lf).strip()
    return {
        'book_title': book, 'book_author_first': first, 'book_author_last': last,
        'is_edited_volume': edited, 'has_multiple_authors': len(names) > 1,
        'needs_doi_scrape': False, 'format': 'italic_citation',
    }


def _strip_footnote_marks(title: str) -> str:
    """Drop a footnote mark hung on a name or title: Philosophia Mathematica
    deposits "Penelope Maddy∗ <i>A Plea ...</i>", and the mark became part of
    the surname. A plain asterisk goes only from the end of a word, so a title
    like "M*A*S*H" keeps its own."""
    title = re.sub(r'\s?[∗†‡]+', '', title or '')
    return re.sub(r'(?<=\w)\*+(?=\s|<|$)', '', title)


_INV_TOK = r"[A-Z\u00c0-\u017d][\w.'\u2019-]*"
_INV_CJK = r"(?:\s*[\u3400-\u9fff]+)?"
_INV_PAREN = r"(?:\s*\((?![^)]*\b(?:eds?|tr|trans)\.)[^)]*\))?"
_INV_ROLE = (r"(?:\s*,?\s*\(?\b(?:eds?\.|editors?\b|trans\.|tr\.)"
             r"(?:\s+and\s+(?:eds?\.|trans\.|tr\.|annot\.))?\)?\s*[,.:]?\s*)")
_INV_CO = r"(?!(?:The|A|An)\s)" + _INV_TOK + r"(?:\s+(?:[Vv]an\s+)?" + _INV_TOK + r"){1,3}" + _INV_CJK
_INV_HEAD = re.compile(
    r"^(?P<last>(?:[Vv]an\s+(?:de[rn]\s+)?)?" + _INV_TOK + r"(?:\s+Jr\.?|,\s+Jr\.)?),\s*"
    r"(?P<given>" + _INV_TOK + r"(?:\s+" + _INV_TOK + r"){0,2}(?:\s+(?:III|II|IV))?)"
    + _INV_CJK + _INV_PAREN + _INV_CJK
    + r"(?P<co>(?:,\s+" + _INV_CO + r")*,?\s+and\s+" + _INV_CO + r"(?=\s*[,(]|\s+(?:eds?|trans|tr)\.))?"
    + r"(?:\s+et\.? al\.?)?"
    + r"(?:(?P<role>" + _INV_ROLE + r")|\s*[,:]\s*)(?P<title>\S.*)$")


def _parse_inverted_author_title(title: str):
    """Dao's house style: "Surname, Given[, Given Surname, and Given Surname]
    [, eds.], Title". Only called for that journal: elsewhere the same shape is
    usually a title that happens to be a list ("Classes, Nations, Literatures").
    """
    m = _INV_HEAD.match(title)
    if not m:
        return None
    last = re.sub(r",?\s+Jr\.?$", " Jr", m.group('last'))
    given = m.group('given')
    book = re.sub(r"^translated by [^,]+,\s*", "", m.group('title').strip())
    # "Daoism, Confucianism, and Modern Society" is a title, and in "Laozi, Dao
    # De Jing: A Philosophical Translation" the words before the colon are too.
    if re.match(r"and\b", book) or (
            not m.group('co') and ' ' in given
            and title[m.end('given'):].lstrip().startswith(':')):
        return None
    suffix = re.search(r"\s+(III|II|IV)$", given)
    if suffix:
        given, last = given[:suffix.start()], last + suffix.group(0)
    people = [(given, last)]
    if m.group('co'):
        for name in re.split(r",?\s+and\s+|,\s+", m.group('co')):
            name = re.sub(r"\s*[\u3400-\u9fff]+", "", name).strip()
            if name:
                first, surname = re.match(
                    r"(.+?)\s+((?:[Vv]an\s+)?\S+)$", name).groups()
                people.append((first, surname))
    names = [f"{f} {l}" for f, l in people[:-1]]
    first, surname = people[-1]
    if names:
        first = ', '.join(names) + ' and ' + first
    return {
        'book_title': book,
        'book_author_first': first,
        'book_author_last': surname,
        'is_edited_volume': bool(re.search(r"\bed", m.group('role') or '')),
        'has_multiple_authors': len(people) > 1,
        'needs_doi_scrape': False,
        'format': 'inverted_author_title',
    }


# --- Plain citations: "Title. [By] Names. Place, Publisher, year. Pp." ------
# Heythrop, Bioethics, EJP, Constellations, Hypatia and others deposit the whole
# citation as the title, often with the spaces round the names lost. Read only
# when the names are names and what follows them is an imprint; otherwise the
# older parsers have their turn. Checked against 790 citations read by hand and
# by model (2026-12-23).
_PC_PARTICLE = r"(?:van|von|de|der|den|di|da|del|della|la|le|du|dos|ten|ter|zu|af|al|bin|ibn|O['’]|d['’])"
_PC_WORD = r"(?:[A-ZÀ-ÞĀ-Ž][\w'’À-ɏ]*(?:-[\w'’À-ɏ]+)*)"
_PC_NAME = re.compile(r"^(?:%s|[A-Z]\.(?:-?[A-Z]\.)*)(?:\s+(?:%s|%s|[A-Z]\.(?:-?[A-Z]\.)*)){0,4}\s+%s(?:,?\s+(?:Jr|Sr|III|II)\.?)?$"
                      % (_PC_WORD, _PC_PARTICLE, _PC_WORD, _PC_WORD))
_PC_ORDER = re.compile(r"(?:,?\s+|(?<=[a-zà-ÿ]),?)(S\.\s?J|O\.\s?P|O\.\s?S\.\s?B|O\.\s?F\.\s?M|O\.\s?Cist|S\.\s?V\.\s?D|SJ|OP|OSB|OFM|CPS)\.?(?=$|[,;.\s])")
_PC_TITLEWORD = re.compile(r"\b(?:The|Of|And|In|On|For|To|An|A(?=\s)|With|From|First|Second|Third|World|Women|Writings|Academic|Library|Philosophy|Ethics|Theory|Politics|History|Essays?|Society|Studies|Press|"
                           r"Publish\w*|Books|University|Verlag|Volume|Vol|Edition|Series|New|Introduction|Reader|Companion|Handbook)\b")
_PC_PLACE = (r"(?:(?:St\.\s)?[A-ZÀ-Þ][\w'’À-ɏ]+(?:[\s/-]+(?:am|on|upon|de|and|&|[A-ZÀ-Þ][\w'’À-ɏ]*)){0,6}(?:,\s*(?:and\s)?[A-Z][\w. ]{0,18}){0,4}\s?:\s)")
_PC_IMPRINT = re.compile(
    r"^[\s.,;]*(?:(?:Foreword|Translated|Edited|Introduction|With an?)\b|\(?Pp?\.\s*[\dxvil]|\d+\s*pp\b|ISBN|%s|(?:London|New York|NY|Cambridge|Oxford|Princeton|Chicago|Leiden|Berlin|Paris)\b|"
    r"\(?(?:[A-ZÀ-Þ][\w.&'’-]*\s+){0,5}(?:University|Press|Publish\w*|Books|Verlag|Routledge|Bloomsbury|Brill|Palgrave|Springer|Polity|Norton)\b)" % _PC_PLACE)
_PC_EDITOR = re.compile(r"\s*\(?\b(?:[Ee]ds?\.|[Ee]ditors?\b)\)?")
_PC_SIGN = re.compile(r"\bPp?\.\s*[\dxvil]|\d\s*pp\b|\bISBN|\bPress\b.*\b(?:19|20)\d\d\b|:\s[^:]{3,60},\s*(?:19|20)\d\d\b")


def _pc_people(text):
    """['Ben P. White', 'Lindy Willmott'], or None if any part is not a name."""
    text = re.split(r",\s*(?:[Ee]ds?\.|edited by)\s+(?=[A-Z])", text)[0]
    text = _PC_ORDER.sub('', _unglue_names(_PC_EDITOR.sub('', text)).strip(' .,;'))
    text = re.sub(r"([A-Z]\.)(?=[A-Z][a-z])", r"\1 ", text)
    text = re.sub(r",?\s+et al$", '', text)
    text = re.sub(r",\s*(Jr|Sr)\b\.?", r" \1.", text)
    parts = [p.strip() for p in re.split(r"\s*,\s*(?:and\s+|&\s*)?|\s+(?:and|&)\s+", text) if p.strip()]
    if len(parts) == 2 and ',' in text and re.fullmatch(_PC_WORD, parts[0]) and re.fullmatch(r"%s(?:\s+[A-Z]\.?)?" % _PC_WORD, parts[1]):
        parts = [parts[1] + ' ' + parts[0]]            # "Groll, Daniel"
    if not 1 <= len(parts) <= 8:
        return None
    for part in parts:
        if not _PC_NAME.match(part) or re.search(r"(?:^|\s)(?:[A-Z]|Mc|Mac|De|Di|Du|La|Le|Van|Von|Del|St|Grand|San|Los|South|North|West|East|Ann|Notre|Fort|Baton|Santa|Den|Saint|Buenos|Tel|Hong|Hill|Haven|York|Rapids|Angeles|Francisco|Arbor|Bend|Oxford|Cambridge|London|Princeton|Chicago|Leiden|Berlin|Paris|Stanford|Routledge|Indiana|Yale|Harvard|Duke|Fordham|Cornell|Columbia|Polity|Brill)$", part) or _PC_TITLEWORD.search(part) or _CITE_PUB.search(part):
            return None
    return parts


def _pc_lead(rest):
    """(people, edited) for the names opening `rest`, when an imprint follows them."""
    # A stop, comma or bracket ends the names; failing that the last space, or
    # the last place two words were run together ("ScottShapiro Cambridge: ...").
    ends = []
    order_of = _PC_ORDER.search(rest[:80])
    for shape, order in ((r"[.,;]\s|\s?\(|(?<=[a-zà-ÿ])\.(?=[A-Z])", 1), (r"\s", -1), (r"(?<=[a-zà-ÿ])(?=[A-Z])", -1)):
        ends += [m.start() for m in re.finditer(shape, rest[:300])][::order]
    for end in ends:
        after = rest[end:]
        mark = re.match(r"[\s,]*\(?(?:[Ee]ds?\.?|[Ee]ditors?)\)[\s.,]*", after)
        if not _PC_IMPRINT.match(after[mark.end():] if mark else after):
            continue
        people = _pc_people(rest[:end])
        if people:
            if order_of and len(people) == 1 and order_of.start() <= end + 8:
                people = [people[0] + '|' + '.'.join(re.findall(r"Cist|[A-Z]", order_of.group(1))) + '.']
            return people, bool(mark)
    return None


def _pc_result(title, people, edited):
    title = re.sub(r"\s+([.,:;])", r"\1", title).strip(' ,;')
    title = re.sub(r"[.,]\s+[Tt]rans(?:lated)?\.?$", '', title)
    title = title if title.endswith('...') else title.rstrip('.')
    if len(title) < 4 or not re.search(r"[A-Za-zÀ-ɏ]{3}", title) or title.count('(') != title.count(')') or re.search(r"\bPp\.|\bpp\b|\bISBN|University Press|Verlag|[£€$]\s?\d", title):
        return None
    name, _, religious = people[-1].partition('|')
    head, _, last = name.rpartition(' ')
    if last.rstrip('.') in ('Jr', 'Sr', 'II', 'III'):
        head, _, sur = head.rpartition(' ')
        last = f"{sur} {last}"
    first = (', '.join(people[:-1]) + ' and ' if len(people) > 1 else '') + head
    last += ', ' + religious if religious else ''
    return {'book_title': title, 'book_author_first': first, 'book_author_last': last, 'is_edited_volume': edited,
            'has_multiple_authors': len(people) > 1, 'needs_doi_scrape': False, 'format': 'plain_citation'}


def _parse_plain_citation(title: str):
    bold = re.search(r"<b>.{4,}?</b>.*\d", title or '', re.S)      # "Headline <b>Title</b>, by X, Place, ..."
    t = re.sub(r"</?[a-zA-Z]+>", '', bold.group(0) if bold else title or '').replace('&amp;', '&')
    t = re.sub(r"\s+", ' ', re.sub('[\u2010\u2011]', '-', t)).strip()
    if not _PC_SIGN.search(t) or re.match(r"(?:book )?review", t, re.I) or ' - ' in t or re.search(r"\d\d?\.\s*[A-Z].*\bPp?\.\s*\d.*\bPp?\.\s*\d", t):
        return None
    # "Names (editors), Title. Place: Publisher" (Hypatia)
    m = re.match(r"^([^:]{5,200}?)\s*\((?:editors?|[Ee]ds?\.?)\)[,:]?\s+(?=[\"'“‘]?[A-ZÀ-Þ])", t)
    edited = bool(m)
    if not m and not re.search(r"\beds?\b|\(editor|\(author|[Ee]dited by", t[:260]):
        m = re.match(r"^([^:,]{5,60}),\s*(?=[\"'“‘]?[A-ZÀ-Þ])", t)
    if m:
        people, body = _pc_people(m.group(1)), t[m.end():]
        tail = (re.search(r"(?<![A-Z]\.[A-Z])\.\s+(?=%s)" % _PC_PLACE, body)
                or (list(re.finditer(r",\s+(?=[A-ZÀ-Þ][\w'’/-]+(?:\s(?:and\s)?[A-ZÀ-Þ][\w'’/-]+){0,3}(?:,\s[A-Z][\w.]{1,12})?\s?:\s?[A-ZÀ-Þ])", body)) or [None])[0])
        if people and tail and (edited or not _pc_people(body.split(',')[0])):
            got = _pc_result(body[:tail.start()], people, edited)
            if got:
                return got
    # "Title. Edited by Names. Pp. ..." and the same with the full stop or space lost
    for m in re.finditer(r"[.,]?(?:(?<=[a-zà-ÿ?!.,)])|\s)\s*(?:([Ee]dited(?: and (?:translated|introduced))? [Bb]y|[Ee]ds?\. by)|[Bb]y)\s*(?=[A-ZÀ-Þ])", t):
        got = _pc_lead(t[m.end():])
        if got and not re.search(r"\b(?:[Tt]ranslat(?:ed|ion)|[Ee]dited|[Ff]oreword|[Ii]ntroduction|Commentary|Preface|[Ee]ds?|edited)[,.]?$", t[:m.start()]):
            return _pc_result(t[:m.start()] + (t[m.start()] if t[m.start()] in '?!' else ''), got[0], bool(m.group(1)) or got[1])
    # "Title. Names. Place: Publisher" -- never when the opening words are themselves a name
    for m in re.finditer(r"[.?!]\s*(?=[A-ZÀ-Þ])", t):
        head = t[:m.start()] + (t[m.start()] if t[m.start()] != '.' else '')
        if (len(head.split()) < 4 and ':' not in head and not head.isupper() and not re.search(r"\s[a-z]+\s", head)
                or _pc_people(head) or re.search(r"\b(?:Tr|Trans|Eds?|Vol|St|Dr|[A-Z])$|\bby\b[^.]*$", head)):
            continue
        got = _pc_lead(t[m.end():])
        if got:
            return _pc_result(head, *got)
    return None


def parse_review_title(title: str, subtitle: str = '', crossref_data: dict = None) -> Optional[Dict]:
    """
    Auto-detect the format of a Crossref book review title and parse it.

    Returns dict with: book_title, book_author_first, book_author_last,
                       is_edited_volume, has_multiple_authors,
                       needs_doi_scrape (bool)
    Or None if we can't parse it at all.
    """
    _split = subtitle_citation(title, subtitle)
    if _split:
        _split['book_title'] = _normalize(_split['book_title'])
        return _split
    title = _normalize(_strip_footnote_marks(title))
    title = _collapse_duplicated_citation(title)
    subtitle = _normalize(subtitle) if subtitle else ''

    if 'Dao' in ((crossref_data or {}).get('container-title') or []):
        _inv = _parse_inverted_author_title(title)
        if _inv:
            return _inv

    # --- "Authors[, eds.] <i>Title</i>. City: Publisher, Year. Pp." (HOPOS) ---
    _ic = _parse_italic_citation(title)
    if _ic:
        return _ic

    # --- "Review of: Author, Title, Place, Publisher, Year, pp, ISBN" ---
    # Runs before the generic splitters, which mistake the publisher or the
    # reviewer's own byline for the book author on these records.
    _roc = _parse_review_of_citation(title)
    if _roc:
        return _roc

    _plain = _parse_plain_citation(title)
    if _plain:
        return _plain

    # --- "Title. Author, Year. Publisher. pp, price" citation (JAP-style) ---
    # High-priority, tightly gated so it can't hijack other formats.
    _cite = _parse_bib_citation(title)
    if _cite:
        return _cite

    # --- Wiley "Title By Last, First, City: Publisher, pp/ISBN" (Bioethics) ---
    _wby = _parse_wiley_by_citation(title)
    if _wby:
        return _wby

    # --- Wiley glued author LIST: "TitleFirstLast, FirstLast, and FirstLast, City: Pub" ---
    _wgl = _parse_wiley_glued_authorlist(title)
    if _wgl:
        return _wgl

    # --- Glued "TitleAuthor City: Publisher, year. pp" (older Dialogue) ---
    _glued = _parse_glued_citation(title)
    if _glued:
        return _glued

    # --- "<Editors> (eds.), <Title> (<publisher>)" (Utilitas / UCL Press) ---
    _eds = _parse_eds_prefix(title)
    if _eds:
        return _eds

    # --- "<Author>, <Title>, Edited by <Editor> (<publisher>)" ---
    _ate = _parse_author_title_editedby(title)
    if _ate:
        return _ate

    # --- "Author: Book Title. (City: Publisher, Year. Pp. N.)" (Review of Politics) ---
    _paren = _parse_paren_citation(title)
    if _paren:
        return _paren

    # --- "<Title>. Tr. <Translator>, <Publisher>, <Year>." ---
    _ttr = _parse_title_translator(title)
    if _ttr:
        return _ttr

    # --- "<Author>. <Title>. <Publisher>, <Year>, <pp>." (Symbolic Logic) ---
    # Runs after the established citation parsers: its shape is broad, so the
    # tightly-gated formats get first refusal.
    _apt = _parse_author_period_title(title)
    if _apt:
        return _apt

    # --- Full-citation byline: "Title, by Author. Publisher, City, Year. pp." ---
    # New Blackfriars and several other journals deposit the whole review header
    # as the Crossref title. Gated on an imprint signature so ordinary titles are
    # never touched; runs after the specialised citation parsers but ahead of the
    # looser ones, which otherwise read the
    # publisher as the author on these records (found 2026-08-31).
    if (re.search(r'\bpp\b|\u00a3\s?\d|\b\d+s\.\s|\bPress\b|\bPublish', title, re.I)
            and not re.match(r'\s*(?:book\s+)?review\s*(?::|\s+of\b)', title, re.I)):
        _cit = parse_citation_byline(re.sub(r'<[^>]+>', '', title))
        if _cit:
            _head = dict(_cit[0])
            if len(_cit) > 1:
                _head['extra_books'] = _cit[1:]
            return _head

    # --- Format SUB-A: Subtitle contains "Author: Title. City: Publisher, Year" (Metascience) ---
    if subtitle:
        sub_a = re.match(
            r'^(.+?):\s+(.+?)\.\s+(?:[A-Z][a-z]+(?:\s+[A-Z][a-z]+)?:\s+)?'
            r'(.+?),\s+(\d{4})',
            subtitle
        )
        if sub_a:
            author_str = sub_a.group(1).strip()
            book_title_str = sub_a.group(2).strip()
            # Remember if this is an edited volume BEFORE stripping annotations
            is_edited = bool(re.search(r'\(\s*[Ee]ds?\.?\s*\)|\b[Ee]ds?\b\.?', author_str))
            # Strip "(eds)", "(Eds.)", "(ed.)" annotations for name validation
            author_clean = re.sub(r'\s*\(\s*[Ee]ds?\.?\s*\)\s*', '', author_str).strip()
            # For multi-author lists (2+ authors separated by commas), extract just the first author
            # "A, B, C and D" → "A"; "A and B" → "A and B" (handled by _extract_first_author)
            first_author_str = author_clean
            has_multiple_commas = author_clean.count(',') >= 2 or (
                author_clean.count(',') >= 1 and ' and ' in author_clean.lower()
            )
            if has_multiple_commas:
                # Take first segment before any comma
                first_author_str = author_clean.split(',')[0].strip()
            if len(book_title_str) > 5 and _looks_like_author_name(first_author_str):
                first, last, has_multiple = _extract_first_author(first_author_str)
                # Track multiple authors at the original level
                if author_clean != first_author_str:
                    has_multiple = True
                if last:
                    return {
                        'book_title': book_title_str,
                        'book_author_first': first,
                        'book_author_last': last,
                        'is_edited_volume': is_edited,
                        'has_multiple_authors': has_multiple,
                        'needs_doi_scrape': False,
                        'format': 'SUB-A',
                    }

        # --- Format SUB-B: Subtitle contains "Author, Publisher, Year, pages, ISBN" (CPT) ---
        # Subtitle may start with book subtitle: "[Subtitle,] Author, Publisher, Year..."
        # Strategy: find publisher segment, take the segment immediately before it as author.
        _pub_kw = (r'Press|University|Books|Publishing|Verlag|Routledge|Springer|Polity|'
                   r'Palgrave|Bloomsbury|MIT|Verso|Penguin|Harper|Edinburgh')
        parts_sub = [p.strip() for p in subtitle.split(',')]
        pub_idx = None
        for i, part in enumerate(parts_sub):
            if re.search(_pub_kw, part, re.IGNORECASE):
                pub_idx = i
                break
        if pub_idx is not None:
            author_str = None
            is_edited = False
            if pub_idx >= 1:
                # Author is the segment immediately before the publisher
                candidate = parts_sub[pub_idx - 1].strip()
                edited_match = re.match(r'^[Ee]dited\s+by\s+(.+)', candidate)
                if edited_match:
                    candidate = edited_match.group(1).strip()
                    is_edited = True
                if _looks_like_author_name(candidate):
                    author_str = candidate
            elif pub_idx == 0:
                # "Author Publisher" without comma: extract name before publisher keyword
                name_match = re.match(r'^(.+?)\s+(?:' + _pub_kw + r')', parts_sub[0])
                if name_match and _looks_like_author_name(name_match.group(1).strip()):
                    author_str = name_match.group(1).strip()
            book_title_clean = re.sub(r'<[^>]+>', '', title).strip()
            # If title is generic ("Book Review" etc.), extract the book title
            # from the subtitle: it's the segment(s) between the author and publisher.
            generic_titles = {'book review', 'book reviews', 'review', 'reviews',
                              'book review.', 'books received', 'book notes'}
            if book_title_clean.lower().strip('.').strip() in generic_titles and author_str and pub_idx >= 1:
                # Take everything between author (pub_idx - 1) and publisher (pub_idx).
                # For Law & Philosophy format the title is entirely in parts_sub[pub_idx - 1]
                # is author — so title is in parts_sub between author and publisher? No:
                # subtitle format is "Author, Title possibly with commas (Publisher, Year)..."
                # The author is parts_sub[pub_idx - 1], so the title comes before that.
                # Actually for Law & Philosophy: "Author, Title (Publisher" — author=parts[0],
                # parts[1] = "Title (Publisher" so title is the part before "(" in parts[pub_idx].
                # Extract title from the publisher segment by splitting at '(' or first publisher word.
                pub_segment = parts_sub[pub_idx]
                # Split at "(" or " Publisher"
                title_match = re.match(r'^([^(]+?)\s*(?:\(|' + _pub_kw + r')', pub_segment)
                if title_match:
                    extracted = title_match.group(1).strip().rstrip(',').rstrip('.')
                    if len(extracted) > 5:
                        book_title_clean = extracted
            if author_str:
                first, last, has_multiple = _extract_first_author(author_str)
                if last:
                    return {
                        'book_title': book_title_clean,
                        'book_author_first': first,
                        'book_author_last': last,
                        'is_edited_volume': is_edited,
                        'has_multiple_authors': has_multiple,
                        'needs_doi_scrape': False,
                        'format': 'SUB-B',
                    }
            # Have a subtitle with publisher but couldn't parse author — use title as book title
            if book_title_clean and len(book_title_clean) > 3:
                return {
                    'book_title': book_title_clean,
                    'book_author_first': '',
                    'book_author_last': '',
                    'is_edited_volume': False,
                    'has_multiple_authors': False,
                    'needs_doi_scrape': True,
                    'format': 'SUB-B',
                }

    # --- Format R: "Book Review:Title. Author Name" (old Ethics format, pre-1940) ---
    # Also handles "Book Review: Title" (no author, e.g. QJAE) → title-only with enrichment
    # Must check BEFORE stripping prefix, since the "Book Review:" is the signal
    br_colon = re.match(r'^(?:Commissioned\s+)?Book\s*Review\s*:\s*(.+)', title, re.IGNORECASE)
    if br_colon:
        remainder = br_colon.group(1).strip()
        # Split at the last ". AuthorName" — author is 1-5 capitalized words at end
        author_end = re.search(r'\.\s+([A-Z][a-zA-Z.\s-]+?)$', remainder)
        if author_end:
            author_str = author_end.group(1).strip()
            # Validate it looks like a name (not a title fragment)
            if _looks_like_author_name(author_str):
                book_title = remainder[:author_end.start()].strip().rstrip('.')
                if book_title and len(book_title) > 3:
                    first, last, has_multiple = _extract_first_author(author_str)
                    if last:
                        return {
                            'book_title': book_title,
                            'book_author_first': first,
                            'book_author_last': last,
                            'is_edited_volume': False,
                            'has_multiple_authors': has_multiple,
                            'needs_doi_scrape': False,
                            'format': 'book_review_colon',
                        }
        # "<Title>, by <Author>" — Sage's usual shape once the duplicated
        # citation is collapsed. Try it before falling back to title-only,
        # which would otherwise swallow the byline into book_title.
        # An imprint may follow the byline: "…, by Author. Philadelphia:
        # University of Pennsylvania Press, 2024. 280 pp." Cut it off first so
        # the byline is the tail of what we match against.
        _byline_part = re.split(
            r'\.\s+(?=[A-ZÀ-Þ][\w\s]*:\s|\d)|,\s*(?=[A-ZÀ-Þ][a-z]+:\s)',
            remainder, maxsplit=1)[0].strip().rstrip('.,;')
        # the inverted form is "Surname, Given" or "Surname, Given Given"
        # ("Temin, David Myer"); two given names only after a one-word surname,
        # so "by John Rawls, Harvard University" is not read as a name.
        _by_re = (r"^(.{4,}?)\s*,\s*by\s+((?:[A-ZÀ-Þ][^,\s]{1,30},\s*[A-ZÀ-Þ][\w.'-]{1,30}"
                  r"\s+[A-ZÀ-Þ][\w.'-]{0,30})|"
                  r"[A-ZÀ-Þ][^,]{2,40}(?:,\s*[A-ZÀ-Þ][\w.'-]{1,30})?)$")
        by_m = (re.match(_by_re, _byline_part, re.I)
                or re.match(_by_re, remainder, re.I))
        if by_m:
            cand_title = by_m.group(1).strip().rstrip('.,;')
            cand_author = by_m.group(2).strip().rstrip('.,;')
            # "Theuns, Tom" -> "Tom Theuns"
            if cand_author.count(',') == 1:
                _l, _f = [x.strip() for x in cand_author.split(',', 1)]
                if _l and _f and len(_f.split()) <= 2:
                    cand_author = f"{_f} {_l}"
            if _looks_like_author_name(cand_author) and len(cand_title) > 3:
                first, last, has_multiple = _extract_first_author(cand_author)
                if last:
                    return {
                        'book_title': cand_title,
                        'book_author_first': first,
                        'book_author_last': last,
                        'is_edited_volume': False,
                        'has_multiple_authors': has_multiple,
                        'needs_doi_scrape': False,
                        'format': 'book_review_colon_by',
                    }
        # No author found — if remainder has italic tags or "Author, Title" pattern,
        # let other formats (italic handler, Format N) try after prefix stripping
        if remainder and ('<i>' in remainder or '<em>' in remainder):
            pass  # Fall through to italic/other format handlers
        elif remainder and len(remainder) > 3:
            clean_remainder = re.sub(r'<[^>]+>', '', remainder).strip().rstrip('.')
            if clean_remainder:
                return {
                    'book_title': clean_remainder,
                    'book_author_first': '',
                    'book_author_last': '',
                    'is_edited_volume': False,
                    'has_multiple_authors': False,
                    'needs_doi_scrape': True,
                    'format': 'book_review_colon_title_only',
                }

    # --- Format S: "Review of Author, Title" or "Review of Title, by Author" ---
    review_of_match = re.match(r'^Review\s+(?:of|Essay:)\s+(.+)', title, re.IGNORECASE)
    if review_of_match:
        remainder = review_of_match.group(1).strip()
        # "Review of Title, by Author" pattern
        by_match = re.match(r'^(.+?),\s+by\s+(.+?)$', remainder, re.IGNORECASE)
        if by_match:
            book_title = by_match.group(1).strip().rstrip('.')
            author_str = by_match.group(2).strip().rstrip('.')
            first, last, has_multiple = _extract_first_author(author_str)
            if book_title and last:
                return {
                    'book_title': book_title,
                    'book_author_first': first,
                    'book_author_last': last,
                    'is_edited_volume': False,
                    'has_multiple_authors': has_multiple,
                    'needs_doi_scrape': False,
                    'format': 'review_of_by',
                }
        # "Review of Title, ed(s). Editor(s)" — editors are the volume's authors
        # (EiP audit 2026-07-19: these previously landed whole in book_title)
        ed_match = re.match(r'^(.+?),\s+[Ee]ds?\.\s+(.+?)$', remainder)
        if ed_match:
            book_title = ed_match.group(1).strip().rstrip('.')
            editor_str = ed_match.group(2).strip().rstrip('.')
            # Multi-editor lists ("A, B and C") fail the whole-string name
            # check; validate on the first name-segment instead.
            _first_seg = re.split(r',\s+|\s+and\s+', editor_str)[0].strip()
            if _looks_like_author_name(editor_str) or _looks_like_author_name(_first_seg):
                if re.search(r',|\band\b', editor_str):
                    # Multi-editor: DB convention keeps the joined list in the
                    # first-name field with the final surname split off.
                    first, _, last = editor_str.rpartition(' ')
                    has_multiple = True
                else:
                    first, last, has_multiple = _extract_first_author(editor_str)
                if book_title and last:
                    return {
                        'book_title': book_title,
                        'book_author_first': first,
                        'book_author_last': last,
                        'is_edited_volume': True,
                        'has_multiple_authors': has_multiple,
                        'needs_doi_scrape': False,
                        'format': 'review_of_eds',
                    }
        # "Review of <Author>'s <Title>" / "Review of <Author>, <Title>"
        plain = re.sub(r'<[^>]+>', '', remainder).strip()
        plain = re.sub(r'\s+', ' ', plain)

        # "Review of <Author(s)>. <Year>. \u201c<Title>\u201d" (Public Choice)
        ym = re.match(r'^(.{4,80}?)\.\s*(?:19|20)\d{2}\.\s*[\u201c\u2018"\']'
                      r'(.{6,200}?)[\u201d\u2019"\']', plain)
        if ym:
            names = re.split(r'\s+and\s+|\s*,\s*', ym.group(1))
            lead = (names[0] or '').split()
            if len(lead) >= 2 and _looks_like_author_name(' '.join(lead)):
                return {
                    'book_title': ym.group(2).strip(),
                    'book_author_first': ' '.join(lead[:-1]),
                    'book_author_last': lead[-1],
                    'is_edited_volume': False,
                    'has_multiple_authors': len(names) > 1,
                    'needs_doi_scrape': False,
                    'format': 'review_of_author_year_title',
                }

        av = re.match(
            r"^([A-ZÀ-Þ][\w.'\u2019-]+(?:\s+[A-ZÀ-Þ][\w.'\u2019-]+){0,3})"
            r"(?:['\u2019]s\s+|,\s+)(.{4,})$", plain)
        if av and _looks_like_author_name(av.group(1)):
            cand = av.group(2).strip()
            # drop an edition/editor parenthetical and any imprint tail
            cand = re.sub(r'\s*\((?:new\s+)?(?:annotated\s+)?edition[^)]*\)', '', cand, flags=re.I)
            cand = re.split(r'\.\s+(?:[A-Z][a-z]+:\s|Cham\b|London\b|Oxford\b|New York\b)', cand)[0]
            cand = cand.strip().rstrip('.,;')
            if len(cand) > 3 and not _pub_phrase(cand):
                names = av.group(1).split()
                return {
                    'book_title': cand,
                    'book_author_first': ' '.join(names[:-1]),
                    'book_author_last': names[-1],
                    'is_edited_volume': False,
                    'has_multiple_authors': False,
                    'needs_doi_scrape': False,
                    'format': 'review_of_author_title',
                }
        # Title-only: "Review of Title"
        clean = re.sub(r'<[^>]+>', '', remainder).strip().rstrip('.')
        if clean and len(clean) > 3:
            return {
                'book_title': clean,
                'book_author_first': '',
                'book_author_last': '',
                'is_edited_volume': False,
                'has_multiple_authors': False,
                'needs_doi_scrape': True,
                'format': 'review_of_title_only',
            }

    # Normalize bold tags to italic (some journals use <b> instead of <i> for book titles)
    title = re.sub(r'<b>(.*?)</b>', r'<i>\1</i>', title)
    title = re.sub(r'<strong>(.*?)</strong>', r'<i>\1</i>', title)

    # Strip "Book Reviews" / "Book Review" / "Book Review:" / "Review of" prefix
    stripped = re.sub(r'^(?:Commissioned\s+)?Book\s*Reviews?\s*:?\s*', '', title, flags=re.IGNORECASE)
    stripped = re.sub(r'^Review\s+of\s+', '', stripped)

    # --- Format A/B: <i>/<em> tags present ---
    italic_match = re.search(r'<(?:i|em)>(.*?)</(?:i|em)>', stripped)
    if italic_match:
        book_title = re.sub(r'<[^>]+>', '', italic_match.group(1)).strip()
        pre_italic = stripped[:italic_match.start()]
        pre_italic = re.sub(r'<[^>]+>', '', pre_italic)
        # Strip bibliographic noise: [1984], (1969), (Ed.), dates, prices, page counts
        pre_italic = re.sub(r',?\s*[\[\(]?\d{4}[\]\)]?\s*', '', pre_italic)
        pre_italic = re.sub(r'\(\s*\)', '', pre_italic)  # empty parens left after year removal
        pre_italic = re.sub(r',?\s*\([Ee]ds?\.?\)', '', pre_italic)  # (Ed.) / (Eds.)
        pre_italic = re.sub(r'[,.\s:;]+$', '', pre_italic).strip()

        # Text AFTER the closing </i> tag — e.g. "<i>Title</i>. Author Name"
        post_italic = stripped[italic_match.end():]
        # Truncate at start of second <i> tag (multi-review entries, e.g. HOPE)
        second_italic = re.search(r'<(?:i|em)>', post_italic)
        if second_italic:
            post_italic = post_italic[:second_italic.start()]
        post_italic = re.sub(r'<[^>]+>', '', post_italic)  # strip stray HTML
        post_italic = post_italic.replace('&amp;', '&')  # decode HTML entities
        # Remove leading punctuation/whitespace: ". Author Name" → "Author Name"
        post_italic = re.sub(r'^[,.\s:;]+', '', post_italic).strip()
        # Remove "translated by..." / "trans." suffix
        post_italic = re.split(r',?\s+translated\s+by\b', post_italic, flags=re.IGNORECASE)[0].strip()
        # Remove publisher/city/year tail: "Author Name. New York: Publisher, 2005..."
        post_italic = re.split(r'\.\s+(?:[A-Z][a-z]+:|\d{4}|pp\.)', post_italic)[0].strip()
        # Split at comma followed by publisher-like or city-like text
        post_italic = re.split(r',\s+(?:(?:Lawrence|Macmillan|Routledge|Oxford|Cambridge|Princeton|Harvard|Yale|MIT|Springer|Blackwell|Wiley|Penguin|Clarendon|Duckworth|Methuen|Allen|Longman|Chapman|Academic|Humanities|Nijhoff|Reidel|Kluwer)\b|Ltd\.)', post_italic)[0].strip()
        post_italic = re.split(r',\s+(?:New York|London|Cambridge|Oxford|Princeton|Chicago|Boston|Berkeley|Dordrecht|Leiden|The Hague|Ithaca|Toronto|Paris|Amsterdam|Berlin|Florence|Bloomington|Indianapolis|Philadelphia|Pittsburgh|Notre Dame|Englewood)', post_italic)[0].strip()
        # Split at comma followed by year
        post_italic = re.split(r',\s+\d{4}\b', post_italic)[0].strip()
        post_italic = re.sub(r'[,.\s]+$', '', post_italic).strip()

        if not pre_italic and book_title:
            # Kant-Studien et al.: "<b>Author:</b> Title. City: Publisher, Year.
            # Pages. ISBN" — the colon sits INSIDE the bold tag, so book_title
            # carries a trailing colon and the real title follows </i>.
            if book_title.rstrip().endswith(':'):
                author_str = book_title.rstrip().rstrip(':').strip()
                if _looks_like_author_name(author_str.replace(',', ' ')):
                    title_str = stripped[italic_match.end():]
                    title_str = re.sub(r'<[^>]+>', '', title_str)
                    title_str = re.sub(r'^[\s.:;,]+', '', title_str).strip()
                    # cut at "City: Publisher" — the place may be compound
                    # ("Berlin/Boston: De Gruyter", "New York: Routledge")
                    title_str = re.split(r'\.\s+[A-Z][a-zA-ZÀ-ſ]+(?:[/\-\s][A-Za-zÀ-ſ.]+){0,3}\s*:\s',
                                         title_str)[0].strip()
                    title_str = re.split(r'\bISBN\b', title_str)[0].strip()
                    title_str = re.split(r',?\s+\d+\s*(?:pages|pp|Seiten)\b', title_str, flags=re.IGNORECASE)[0].strip()
                    title_str = re.split(r',\s+\d{4}\b', title_str)[0].strip()
                    title_str = re.sub(r'[,.\s]+$', '', title_str).strip()
                    if title_str and len(title_str) > 5:
                        first, last, has_multiple = _extract_first_author(author_str)
                        if last:
                            return {
                                'book_title': title_str,
                                'book_author_first': first,
                                'book_author_last': last,
                                'is_edited_volume': False,
                                'has_multiple_authors': has_multiple,
                                'needs_doi_scrape': False,
                                'format': 'italic_author_colon_inside',
                            }
            # Check if italic text is an author name with ": Title" after it
            # (Kant-Studien format: <b>Author</b>: Title → <i>Author</i>: Title)
            raw_post = stripped[italic_match.end():]
            if raw_post.lstrip().startswith(':') and _looks_like_author_name(book_title):
                actual_title = re.sub(r'^[,.\s:;]+', '', raw_post).strip()
                # Strip publisher/city/year/page info from end
                actual_title = re.split(r'\.\s+(?:(?:Cambridge|Oxford|Princeton|Harvard|Yale|MIT|Springer|Routledge|Blackwell|Wiley|Penguin|Clarendon|Palgrave)\b|[A-Z][a-z]+\s+University\s+Press)', actual_title)[0].strip()
                actual_title = re.split(r'\.\s+(?:(?:New|West|St\.|San)\s+)?(?:York|London|Cambridge|Oxford|Princeton|Chicago|Boston|Berkeley|Dordrecht|Leiden|Ithaca|Toronto|Paris|Amsterdam|Berlin|Bloomington|Indianapolis|Philadelphia|Pittsburgh)\b', actual_title)[0].strip()
                actual_title = re.split(r',\s+\d{4}\b', actual_title)[0].strip()
                actual_title = re.split(r'\.\s+(?:\d{4}|pp\.)', actual_title)[0].strip()
                actual_title = re.sub(r',?\s+\d+\s*pp\.?.*$', '', actual_title).strip()
                actual_title = re.sub(r'[,.\s]+$', '', actual_title).strip()
                if actual_title and len(actual_title) > 10:
                    first, last, has_multiple = _extract_first_author(book_title)
                    if last:
                        return {
                            'book_title': actual_title,
                            'book_author_first': first,
                            'book_author_last': last,
                            'is_edited_volume': False,
                            'has_multiple_authors': has_multiple,
                            'needs_doi_scrape': False,
                            'format': 'italic_author_colon_title',
                        }

            # No text before <i>, but check for author after </i>
            # Handle "Edited by Author" in post_italic (may have subtitle prefix)
            edited_by_post = re.search(r'[Ee]dited\s+by\s+(.+)', post_italic)
            if edited_by_post:
                author_part = edited_by_post.group(1).strip()
                author_part = re.split(r'\.\s+(?=[A-Z][a-z]{2,}(?:[\s:,]|$)|\d{4})', author_part)[0].strip()
                author_part = re.split(r',\s+\d{4}\b', author_part)[0].strip()
                author_part = re.sub(r'[,.\s]+$', '', author_part).strip()
                first, last, has_multiple = _extract_first_author(author_part)
                if last and _looks_like_author_name((first + ' ' + last).strip() if first else last):
                    return {
                        'book_title': book_title,
                        'book_author_first': first,
                        'book_author_last': last,
                        'is_edited_volume': True,
                        'has_multiple_authors': has_multiple,
                        'needs_doi_scrape': False,
                        'format': 'italic_then_author',
                    }

            # Handle ", by Author. Edited by Editor" pattern (Mind format)
            by_match = re.match(r'^by\s+(.+)', post_italic, re.IGNORECASE)
            if by_match:
                author_part = by_match.group(1).strip()
                # Remove "Edited by ..." suffix
                author_part = re.split(r'\.\s*Edited\s+by\b', author_part, flags=re.IGNORECASE)[0].strip()
                # Remove publisher/city/year tail: "Author. Publisher, City, Year..."
                # Split at first ". " followed by a word that doesn't look like a name initial
                # (i.e., not just a single letter followed by a period)
                author_part = re.split(r'\.\s+(?=[A-Z][a-z]{2,}[\s:,]|\d{4}|\(|[A-Z]\.\s*&)', author_part)[0].strip()
                author_part = re.sub(r'[,.\s]+$', '', author_part).strip()
                is_edited = bool(re.search(r'\bEdited\b', post_italic, re.IGNORECASE))
                first, last, has_multiple = _extract_first_author(author_part)
                if last:
                    return {
                        'book_title': book_title,
                        'book_author_first': first,
                        'book_author_last': last,
                        'is_edited_volume': is_edited,
                        'has_multiple_authors': has_multiple,
                        'needs_doi_scrape': False,
                        'format': 'italic_then_author',
                    }

            if post_italic and _looks_like_author_name(post_italic):
                is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', post_italic, re.IGNORECASE))
                author_clean = re.sub(r',?\s*\beds?\.?\s*$|\beditors?\s*$', '',
                                      post_italic, flags=re.IGNORECASE).strip()
                first, last, has_multiple = _extract_first_author(author_clean)
                if last:
                    return {
                        'book_title': book_title,
                        'book_author_first': first,
                        'book_author_last': last,
                        'is_edited_volume': is_edited,
                        'has_multiple_authors': has_multiple,
                        'needs_doi_scrape': False,
                        'format': 'italic_then_author',
                    }

            # Format B: title is just <i>BookTitle</i> with no usable author
            return {
                'book_title': book_title,
                'book_author_first': '',
                'book_author_last': '',
                'is_edited_volume': False,
                'has_multiple_authors': False,
                'needs_doi_scrape': True,
                'format': 'italic_title_only',
            }

        # The text before <i> might be:
        #   (a) Just an author name: "Allhoff, Fritz" (Ethics format)
        #   (b) "Review of Author's" or "Review of Author," (Utilitas, Phil Science)
        #   (c) "Book symposium on Author," (Inquiry)
        #   (d) A review essay title with no author: "Critical reflections on" (EJP)

        # Try to extract author from "Review of / symposium on / Thoughts on" patterns
        author_from_prefix = re.search(
            r'(?:review\s+of|symposium\s+on|book\s+symposium\s+on|'
            r'thoughts\s+on|commentary\s+on|comments\s+on|reflections\s+on|'
            r'notes\s+on|remarks\s+on|on)\s+'
            r'([A-Z][a-zA-Z.\s-]+?)(?:[\'\u2019]\s*s?\s*)?$',
            pre_italic, re.IGNORECASE
        )

        if author_from_prefix:
            author_str = author_from_prefix.group(1).strip().rstrip(',').strip()
        else:
            # Assume the whole pre_italic section is the author (Ethics format)
            author_str = pre_italic

        is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', author_str, re.IGNORECASE))
        author_clean = re.sub(r',?\s*\beds?\.?\s*$|\beditors?\s*$', '', author_str,
                              flags=re.IGNORECASE).strip().rstrip(',').strip()

        first, last, has_multiple = _extract_first_author(author_clean)

        # Validate: if the "author" looks like a title fragment (lowercase words,
        # too long, contains certain keywords), mark as needing DOI scrape instead
        if last and _looks_like_author_name(author_clean):
            if book_title:
                return {
                    'book_title': book_title,
                    'book_author_first': first,
                    'book_author_last': last,
                    'is_edited_volume': is_edited,
                    'has_multiple_authors': has_multiple,
                    'needs_doi_scrape': False,
                    'format': 'italic_tags',
                }

        # Pre-italic didn't yield an author — try post-italic as fallback
        if book_title and post_italic and _looks_like_author_name(post_italic):
            is_edited_post = bool(re.search(r'\beds?\.?\b|\beditors?\b', post_italic, re.IGNORECASE))
            author_clean_post = re.sub(r',?\s*\beds?\.?\s*$|\beditors?\s*$', '',
                                       post_italic, flags=re.IGNORECASE).strip()
            first_post, last_post, has_multiple_post = _extract_first_author(author_clean_post)
            if last_post:
                return {
                    'book_title': book_title,
                    'book_author_first': first_post,
                    'book_author_last': last_post,
                    'is_edited_volume': is_edited_post,
                    'has_multiple_authors': has_multiple_post,
                    'needs_doi_scrape': False,
                    'format': 'italic_then_author',
                }

        # We have a book title but couldn't reliably get the author
        if book_title:
            return {
                'book_title': book_title,
                'book_author_first': '',
                'book_author_last': '',
                'is_edited_volume': False,
                'has_multiple_authors': False,
                'needs_doi_scrape': True,
                'format': 'italic_title_only',
            }

    # --- Format H: "Title, written by Author" (JMP format) ---
    written_by_match = re.match(r'^(.+?),\s+written\s+by\s+(.+?)$', stripped, re.IGNORECASE)
    if written_by_match:
        book_title = written_by_match.group(1).strip()
        author_str = written_by_match.group(2).strip()
        is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', author_str, re.IGNORECASE))
        author_clean = re.sub(r',?\s*\beds?\.?\s*$', '', author_str,
                              flags=re.IGNORECASE).strip().rstrip(',').strip()
        first, last, has_multiple = _extract_first_author(author_clean)
        if book_title and last:
            return {
                'book_title': book_title,
                'book_author_first': first,
                'book_author_last': last,
                'is_edited_volume': is_edited,
                'has_multiple_authors': has_multiple,
                'needs_doi_scrape': False,
                'format': 'title_written_by_author',
            }

    # --- Format I: "Title, edited by Author" (JMP, others) ---
    edited_by_match = re.match(r'^(.+?),\s+edited\s+by\s+(.+?)$', stripped, re.IGNORECASE)
    if edited_by_match:
        book_title = edited_by_match.group(1).strip()
        author_str = re.sub(r'\s*\(review\)\s*$', '', edited_by_match.group(2),
                            flags=re.IGNORECASE).strip()
        author_clean = re.sub(r'[,.\s]+$', '', author_str).strip()
        first, last, has_multiple = _extract_first_author(author_clean)
        if book_title and last:
            return {
                'book_title': book_title,
                'book_author_first': first,
                'book_author_last': last,
                'is_edited_volume': True,
                'has_multiple_authors': has_multiple,
                'needs_doi_scrape': False,
                'format': 'title_edited_by_author',
            }

    # --- Format I2: "Title Edited by Author Publisher, Year, Pages" (no comma before Edited) ---
    edited_mid = re.match(r'^(.+?)\s+[Ee]dited\s+by\s+(.+)', stripped)
    if edited_mid:
        book_title = edited_mid.group(1).strip().rstrip(',.')
        author_str = edited_mid.group(2).strip()
        # Strip publisher/price/year/page info from end of author string
        author_str = re.split(r'\s+(?=[A-Z][a-z]{3,}[,:]\s)', author_str)[0]  # City: or Publisher,
        author_str = re.sub(r'\s+\d{4}.*$', '', author_str)
        author_str = re.sub(r',\s*\d+\s*pp\.?.*$', '', author_str)
        author_str = re.sub(r'\s*[\$£][\d.]+.*$', '', author_str)
        author_str = re.sub(r'[,.\s]+$', '', author_str).strip()
        # "Edited by" lists are "First Last, First Last and First Last" format
        # Extract just the first editor
        has_multiple = ',' in author_str or ' and ' in author_str.lower()
        first_editor = re.split(r',\s+|\s+and\s+', author_str, maxsplit=1, flags=re.IGNORECASE)[0].strip()
        parts = first_editor.split()
        if len(parts) >= 2:
            first, last = ' '.join(parts[:-1]), parts[-1]
        elif len(parts) == 1:
            first, last = '', parts[0]
        else:
            first, last = '', ''
        if book_title and last and len(book_title) > 5 and _looks_like_author_name(first_editor):
            return {
                'book_title': book_title,
                'book_author_first': first,
                'book_author_last': last,
                'is_edited_volume': True,
                'has_multiple_authors': has_multiple,
                'needs_doi_scrape': False,
                'format': 'title_edited_by_mid',
            }

    # --- Format J: "Title. By Author. (Publisher...)" (Philosophy journal) ---
    # Matches patterns like:
    #   "Greek Skepticism. by Charlotte L. Stough. (Berkeley...)"
    #   "Space, Time and Stuff. By Frank Arntzenius. Oxford University Press, 2012..."
    #   "Title. By Robert R. Magliola, West Lafayette: Publisher. 1977. Pages."
    by_author_match = re.match(r'^(.+?)\.\s+[Bb]y\s+(.+)', stripped)
    if by_author_match:
        book_title = by_author_match.group(1).strip()
        author_str = by_author_match.group(2).strip()
        # "…Chinese Philosophy Methodologies ed. by Sorhoon Tan" splits on the
        # period inside "ed.", stranding a bare "ed" on the title
        book_title = re.sub(r'[,;]?\s+(?:ed|eds|edited|trans|translated|comp)\.?$',
                            '', book_title, flags=re.I).strip().rstrip(',;')
        # Strip publisher/city/year/page info from author string
        # Split at ", City:" or ", City," or ". Publisher" or ". Year" or ". Pages"
        # Strip city/publisher after author: ", West Lafayette..." or ", Lawrence & Wishart..."
        # Split at ": City" or ": Publisher" (Theoria: "Author: Oxford University Press, Year.")
        author_str = re.split(r':\s+(?:(?:New|West|St\.|San|Los|La|Le|Fort|Ann|Baton|Notre)\s+)?(?:York|London|Cambridge|Oxford|Princeton|Chicago|Boston|Berkeley|Dordrecht|Leiden|Hague|Ithaca|Toronto|Paris|Amsterdam|Berlin|Florence|Bloomington|Indianapolis|Philadelphia|Pittsburgh|Dame|Lafayette|Haven|Bonaventure|Cliffs|Angeles|Francisco|Diego|Arbor|Rouge)\b', author_str)[0]
        author_str = re.split(r':\s+(?:Lawrence|Macmillan|Routledge|Oxford|Cambridge|Princeton|Harvard|Yale|MIT|Springer|Blackwell|Wiley|Penguin|Clarendon|Duckworth|Methuen|Allen|Longman|Chapman|Academic|Humanities|Nijhoff|Reidel|Kluwer|Ltd)\b', author_str)[0]
        author_str = re.split(r',\s+(?:(?:New|West|St\.|San|Los|La|Le|Fort|Ann|Baton|Notre)\s+)?(?:York|London|Cambridge|Oxford|Princeton|Chicago|Boston|Berkeley|Dordrecht|Leiden|Hague|Ithaca|Toronto|Paris|Amsterdam|Berlin|Florence|Bloomington|Indianapolis|Philadelphia|Pittsburgh|Dame|Lafayette|Haven|Bonaventure|Cliffs|Angeles|Francisco|Diego|Arbor|Rouge)\b', author_str)[0]
        author_str = re.split(r',\s+(?:Lawrence|Macmillan|Routledge|Oxford|Cambridge|Princeton|Harvard|Yale|MIT|Springer|Blackwell|Wiley|Penguin|Clarendon|Duckworth|Methuen|Allen|Longman|Chapman|Academic|Humanities|Nijhoff|Reidel|Kluwer|Ltd)\b', author_str)[0]
        # Split at ". Publisher/Year" but not after a single initial (e.g. "R. Magliola")
        pub_split = re.search(r'(?<![A-Z])\.\s+(?:\(|[A-Z][a-z]{3,}[\s:,]|\d{4}|[xivlc]+[,.]|\d+\s+p)', author_str)
        if pub_split:
            author_str = author_str[:pub_split.start()]
        # Split at ", year"
        author_str = re.split(r',\s+\d{4}\b', author_str)[0]
        # Clean trailing punctuation, honorifics etc.
        author_str = re.sub(r'[,.\s]+$', '', author_str).strip()
        # Remove parenthetical qualifications like "(ed.)" or degree abbreviations
        author_str = re.sub(r'\s*\([^)]*\)\s*', ' ', author_str).strip()
        is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b|\bEdited\b', author_str, re.IGNORECASE))
        author_clean = re.sub(r',?\s*\beds?\.?\s*$', '', author_str,
                              flags=re.IGNORECASE).strip().rstrip(',').strip()
        first, last, has_multiple = _extract_first_author(author_clean)
        if book_title and last and len(book_title) > 5 and _looks_like_author_name(author_clean):
            return {
                'book_title': book_title,
                'book_author_first': first,
                'book_author_last': last,
                'is_edited_volume': is_edited,
                'has_multiple_authors': has_multiple,
                'needs_doi_scrape': False,
                'format': 'title_by_author_parens',
            }

    # --- Format M: "Title. Par/By Author." (Dialogue French format) ---
    par_match = re.match(r'^(.+?)\.\s+[Pp]ar\s+(.+?)\.', stripped)
    if par_match:
        book_title = par_match.group(1).strip()
        author_str = par_match.group(2).strip()
        author_str = re.sub(r'[,.\s]+$', '', author_str).strip()
        is_edited = False
        first, last, has_multiple = _extract_first_author(author_str)
        if book_title and last and len(book_title) > 5:
            return {
                'book_title': book_title,
                'book_author_first': first,
                'book_author_last': last,
                'is_edited_volume': is_edited,
                'has_multiple_authors': has_multiple,
                'needs_doi_scrape': False,
                'format': 'title_par_author',
            }

    # --- Format L: "Title, Author Name. Publisher, Year, pages." (Econ & Phil) ---
    # E.g.: "Climate Matters: Ethics in a Warming World, John Broome. Norton, 2012, 224 pages."
    # Also: "Is Multiculturalism Bad for Women?. Susan Moller Okin. Princeton..."
    # The author name follows the title, separated by comma or period, then publisher follows.
    title_comma_author = re.match(
        r'^(.+?)[,.][ ]+([A-Z][a-zA-Z.\s-]{3,40}?)\.[ ]+(?:[A-Z][a-z]+[\s:,]|\()',
        stripped
    )
    if title_comma_author:
        book_title = title_comma_author.group(1).strip()
        # Remove trailing question marks from title that might have been split
        author_str = title_comma_author.group(2).strip()
        author_str = re.sub(r'[,.\s]+$', '', author_str).strip()
        is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b|\bEdited\b', author_str, re.IGNORECASE))
        author_clean = re.sub(r',?\s*\beds?\.?\s*$', '', author_str,
                              flags=re.IGNORECASE).strip().rstrip(',').strip()
        first, last, has_multiple = _extract_first_author(author_clean)
        if (book_title and last and len(book_title) > 5
                and _looks_like_author_name(author_clean)
                and len(author_clean.split()) <= 5
                and not _looks_like_author_name(book_title)):
            return {
                'book_title': book_title,
                'book_author_first': first,
                'book_author_last': last,
                'is_edited_volume': is_edited,
                'has_multiple_authors': has_multiple,
                'needs_doi_scrape': False,
                'format': 'title_comma_author',
            }

    # --- Format C: "Title by Author (review)" (JHP style) ---
    jhp_match = re.match(r'^(.+?)\s+by\s+(.+?)\s*\(review\)\s*$', stripped, re.IGNORECASE)
    if jhp_match:
        book_title = jhp_match.group(1).strip()
        author_str = jhp_match.group(2).strip()
        is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', author_str, re.IGNORECASE))
        # "Title ed. by A and B (review)": the marker belongs to "by", not the title
        role = re.search(r'[,.]?\s+(eds?\.?|edited|trans\.?|translated)$', book_title, re.IGNORECASE)
        if role:
            book_title = book_title[:role.start()].strip()
            is_edited = is_edited or role.group(1).lower().startswith('ed')
        author_clean = re.sub(r',?\s*\beds?\.?\s*$', '', author_str,
                              flags=re.IGNORECASE).strip().rstrip(',').strip()
        first, last, has_multiple = _extract_first_author(author_clean)
        if book_title and last:
            return {
                'book_title': book_title,
                'book_author_first': first,
                'book_author_last': last,
                'is_edited_volume': is_edited,
                'has_multiple_authors': has_multiple,
                'needs_doi_scrape': False,
                'format': 'title_by_author',
            }

    # --- Format C2: "Title (review)" with no author (Philosophy East and West) ---
    review_suffix = re.match(r'^(.+?)\s*\(review\)\s*$', stripped, re.IGNORECASE)
    if review_suffix and not re.search(r'\bby\b', stripped, re.IGNORECASE):
        book_title = review_suffix.group(1).strip()
        if book_title and len(book_title) > 3:
            return {
                'book_title': book_title,
                'book_author_first': '',
                'book_author_last': '',
                'is_edited_volume': False,
                'has_multiple_authors': False,
                'needs_doi_scrape': True,
                'format': 'title_review_suffix',
            }

    # --- Format E: "Title, by Author" or "A Review of Title, by Author" (AJP style) ---
    ajp_match = re.match(
        r'^(?:A\s+Review\s+of\s+["\u201c]?)?(.+?)["\u201d]?,\s+by\s+(.+?)$',
        stripped, re.IGNORECASE
    )
    if ajp_match:
        book_title = ajp_match.group(1).strip().strip('"').strip()
        author_str = ajp_match.group(2).strip()
        is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', author_str, re.IGNORECASE))
        # Strip publisher/city/year/price/page-count metadata from author string
        # Split at ". City:" or ". Publisher" or ". Year" patterns
        author_str = re.split(r'\.\s+(?:(?:New|West|St\.|San)\s+)?(?:York|London|Cambridge|Oxford|Princeton|Chicago|Boston|Berkeley|Dordrecht|Leiden|Ithaca|Toronto|Paris|Amsterdam|Berlin|Bloomington|Indianapolis|Philadelphia|Pittsburgh|Notre Dame|Basingstoke|Northampton|Malden|Lanham|Albany|Cham)(?:[\s:,/]|$)', author_str)[0]
        author_str = re.split(r'\.\s+(?:(?:Lawrence|Macmillan|Routledge|Blackwell|Springer|Penguin|Harvard|Yale|MIT|Clarendon|Wiley|Palgrave|Elgar|Rowman|Doubleday|Houghton|McGraw|Polity|Continuum|Broadview|Hackett|Sage|Brill|Ashgate|Verso|Beacon|Basic|Transaction|Liberty|Ludwig|Mises|Cato|Oxford|Cambridge|Princeton|Cornell|Columbia|Stanford|Chicago|Duke|Georgetown|University|Academic)\s)', author_str)[0]
        author_str = re.split(r'\.\s+\d{4}\b', author_str)[0]
        author_str = re.sub(r'\s*\d+\s*pp\.?.*$', '', author_str, flags=re.IGNORECASE)
        author_str = re.sub(r'\s*ISBN[:\s].*$', '', author_str, flags=re.IGNORECASE)
        author_str = re.sub(r'\s*[\$£]\d+.*$', '', author_str)
        author_str = author_str.strip().rstrip('.,;: ')
        author_clean = re.sub(r',?\s*\beds?\.?\s*$', '', author_str,
                              flags=re.IGNORECASE).strip().rstrip(',').strip()
        first, last, has_multiple = _extract_first_author(author_clean)
        if book_title and last:
            return {
                'book_title': book_title,
                'book_author_first': first,
                'book_author_last': last,
                'is_edited_volume': is_edited,
                'has_multiple_authors': has_multiple,
                'needs_doi_scrape': False,
                'format': 'title_by_author',
            }

    # --- Format G: "Review: Author: Title" (Mind mid-era format) ---
    review_colon_match = re.match(r'^Review:\s*(.+?):\s+(.+)$', stripped)
    if review_colon_match:
        author_str = review_colon_match.group(1).strip()
        book_title = review_colon_match.group(2).strip()
        if (_looks_like_author_name(author_str) and _opens_with_given_name(author_str)
                and len(book_title) > 3):
            is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', author_str, re.IGNORECASE))
            author_clean = re.sub(r',?\s*\beds?\.?\s*$', '', author_str,
                                  flags=re.IGNORECASE).strip()
            first, last, has_multiple = _extract_first_author(author_clean)
            if last:
                return {
                    'book_title': book_title,
                    'book_author_first': first,
                    'book_author_last': last,
                    'is_edited_volume': is_edited,
                    'has_multiple_authors': has_multiple,
                    'needs_doi_scrape': False,
                    'format': 'review_colon_author_title',
                }
        # "Review: Title: Subtitle" names no author (Mind, BJA)
        _whole = re.sub(r'<[^>]+>', '', re.sub(r'^Review:\s*', '', stripped)).strip()
        if len(_whole) > 5 and not re.search(r'\d\s*pp\b|\bPp?\.|ISBN|\bby\b|\bPress\b', _whole):
            return _title_only(_whole, 'review_colon_title_only')

    # --- Format P: "Author's Title" or "Review of Author's Title" (EJPE style) ---
    # E.g. "Julian Reiss's Philosophy of economics: a contemporary introduction. Routledge, 2013"
    # E.g. "Review of Thomas Mulligan's Justice and the Meritocratic State. New York: Routledge, 2018"
    # E.g. "Thoughts on Joshua Ehrlich's The East India Company..."
    # E.g. "Knowledge and Power in the Age of Conciliation: On Joshua Ehrlich's ..."
    # Strip review-prefix phrases so the author name is extracted cleanly
    possessive_input = re.sub(
        r"^(?:Review of|Thoughts on|Commentary on|Comments on|Reflections on|"
        r"Notes on|Remarks on|Response to|Reply to|Rejoinder to|"
        r".+?:\s+On)\s+",
        '',
        stripped,
        flags=re.IGNORECASE,
    )
    possessive = re.match(r"^(.+?)['\u2019]s\s+(.+)$", possessive_input)
    if possessive and not re.search(r'["\u0027\u201c\u2018]', possessive.group(1)):
        author_str = possessive.group(1).strip()
        book_title = possessive.group(2).strip()
        # Clean bibliographic metadata
        _cities_p = (r'New York|London|Oxford|Cambridge|Princeton|Lanham|Chicago|Ithaca'
                     r'|Philadelphia|Durham|Minneapolis|Abingdon|San Francisco|Berkeley'
                     r'|Stanford|New Haven|Cham')
        _pubs_p = (r'Oxford University Press|Cambridge University Press|Princeton University Press'
                   r'|Harvard University Press|Cornell University Press|Columbia University Press'
                   r'|University of Chicago Press|University of California Press|Stanford University Press'
                   r'|Yale University Press|MIT Press|Routledge|Bloomsbury|Random House'
                   r'|Palgrave Macmillan|Springer Nature|Springer|Odile Jacob|Allen Lane')
        book_title = re.sub(r'\s*\([^)]*(?:' + _pubs_p + r')[^)]*\)', '', book_title).strip()
        # Handle "Title. City (State): Publisher" or "Title. City: Publisher"
        book_title = re.split(r'\.\s+[A-Z][a-z]+(?:\s*\([^)]+\))?\s*[:,]\s', book_title)[0].strip()
        book_title = re.split(r'\.\s+(?:' + _pubs_p + r')', book_title)[0].strip()
        book_title = re.split(r',\s+(?:' + _pubs_p + r')', book_title)[0].strip()
        book_title = re.split(r',\s+[A-Z][a-z]+(?:\s*\([^)]+\))?\s*[:,]\s', book_title)[0].strip()
        book_title = re.split(r'\.\s+(?:ISBN|pp\b|\d+\s*pp|\d{4}\b)', book_title)[0].strip()
        book_title = re.split(r',\s+\d+\s*pp\b', book_title)[0].strip()
        book_title = re.sub(r'[.,]\s*$', '', book_title).strip()
        # "Reading Frege's Grundgesetze" is a title, not a book by Reading Frege
        if (_looks_like_author_name(author_str) and not _opens_with_given_name(author_str)
                and possessive_input == stripped and not re.search(r'<|\bby\b|\d\s*pp\b|ISBN|\bPress\b', stripped)):
            return _title_only(re.sub(r'^of\s+', '', stripped), 'possessive_title_only')
        if (_looks_like_author_name(author_str) and _opens_with_given_name(author_str)
                and not _title_by_tail(stripped) and book_title and len(book_title) > 3):
            is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', author_str, re.IGNORECASE))
            first, last, has_multiple = _extract_first_author(author_str)
            if last:
                return {
                    'book_title': book_title,
                    'book_author_first': first,
                    'book_author_last': last,
                    'is_edited_volume': is_edited,
                    'has_multiple_authors': has_multiple,
                    'needs_doi_scrape': False,
                    'format': 'possessive_author_title',
                }

    # --- Format Q: 'Author, "Title"' or "Author, 'Title'" (Philosophy in Review) ---
    # E.g. 'Thomas Kelly, "Bias: A Philosophical Study"'
    # E.g. "Michael Hviid Jacobsen, (ed.), \"Postmortal Society: Towards a Sociology of Immortality.\""
    quoted = re.match(r'^(.+?),?\s*(?:\([Ee]ds?\.?\)\s*\.?\s*,?\s*)?["\u0027\u201c\u2018](.{10,}?)["\u0027\u201d\u2019]\.?\s*$', stripped)
    if quoted:
        author_str = quoted.group(1).strip().rstrip(',').strip()
        # Remove editor markers from author string
        author_str = re.sub(r',?\s*\([Ee]ds?\.?\)\s*\.?', '', author_str).strip().rstrip(',').strip()
        # Remove "&amp;" artifacts
        author_str = author_str.replace('&amp;', '&')
        book_title = quoted.group(2).strip().rstrip('.')
        is_edited = bool(re.search(r'\([Ee]ds?\.?\)', stripped))
        if _looks_like_author_name(author_str) and book_title:
            first, last, has_multiple = _extract_first_author(author_str)
            if last:
                return {
                    'book_title': book_title,
                    'book_author_first': first,
                    'book_author_last': last,
                    'is_edited_volume': is_edited,
                    'has_multiple_authors': has_multiple,
                    'needs_doi_scrape': False,
                    'format': 'quoted_title',
                }

    # --- Format N: "Author, Title" (Journal of Value Inquiry style) ---
    # E.g. "Monica Mueller, Contrary to Thoughtlessness: Rethinking Practical Wisdom"
    # Author part: 1-4 words, looks like a name; Title part: at least 15 chars
    # the title may open with a quotation mark ("Cavalletti, 'The Immemorial…'")
    author_comma_title = re.match(
        r'^([A-Z][a-zA-Z.\s-]{2,40}?),\s+([“‘\'"]?[A-Z].{14,})$', stripped)
    if author_comma_title:
        author_str = author_comma_title.group(1).strip()
        book_title = author_comma_title.group(2).strip()
        # Clean bibliographic metadata from title (publisher, city, page count, ISBN, price)
        _cities = r'New York|London|Oxford|Cambridge|Princeton|Lanham|Chicago|Ithaca|Philadelphia|Durham|Minneapolis'
        _pubs = (r'Oxford University Press|Cambridge University Press|Princeton University Press'
                 r'|Harvard University Press|Cornell University Press|Columbia University Press'
                 r'|Routledge|Bloomsbury|Lexington Books|MIT Press|Anthem Press')
        # the page count can trail the bracketed imprint: "(Oxford: Oxford
        # University Press, 2013), pp. xii + 315."
        book_title = re.sub(r'\s*\([^)]*(?:' + _pubs + r')[^)]*\)'
                            r'(?:\s*,?\s*(?:pp\.?\s*)?(?:[ivxlcdm]+\s*\+\s*)?\d+\s*(?:pages?|pp)?\.?)?',
                            '', book_title, flags=re.IGNORECASE).strip()
        book_title = re.split(r'\.\s+(?:' + _cities + r')[,:]\s', book_title)[0].strip()
        book_title = re.split(r'\.\s+(?:' + _pubs + r')', book_title)[0].strip()
        book_title = re.split(r',\s+(?:' + _cities + r')[,:]\s', book_title)[0].strip()
        book_title = re.split(r'\.\s+(?:ISBN|pp\b|\d+\s*pp|\d{4}\b)', book_title)[0].strip()
        # a quoted title is the whole title, colons and all:
        # "Andrea Cavalletti, 'The Immemorial: The Subject and Its Doubles.'"
        _q = re.match(r'^[\u201c\u2018\'"](.{6,200}?)[\u201d\u2019\'"]', book_title)
        if _q:
            book_title = _q.group(1).strip()
        # a trailing "City: Publisher, Year, ISBN" tail is not part of the title
        _im = re.search(r'[.,]\s+([A-ZÀ-Þ][\w.\s-]{0,24}):\s+[A-ZÀ-Þ]', book_title)
        if _im and _im.group(1).strip().lower() in _PUB_CITY:
            book_title = book_title[:_im.start()]
        book_title = re.split(r',?\s*\bISBN\b', book_title)[0]
        book_title = re.sub(r'[.,]\s*$', '', book_title).strip()
        if _looks_like_author_name(author_str):
            is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', author_str, re.IGNORECASE))
            author_clean = re.sub(r',?\s*\beds?\.?\s*$', '', author_str,
                                  flags=re.IGNORECASE).strip().rstrip(',').strip()
            first, last, has_multiple = _extract_first_author(author_clean)
            if book_title and last:
                return {
                    'book_title': book_title,
                    'book_author_first': first,
                    'book_author_last': last,
                    'is_edited_volume': is_edited,
                    'has_multiple_authors': has_multiple,
                    'needs_doi_scrape': False,
                    'format': 'author_comma_title',
                }

    # --- Format O: "Author: Title" or "Author. Title" (Environmental Ethics format) ---
    # Also handles "Author, eds. Title" and "Author, ed.: Title"
    # Priority: ed(s). pattern first, then ". " split, then ": " split, then ", Title"
    #
    # Journal gate: some journals never use "Author: Title" — their reviews all
    # carry an explicit "Review of ..." prefix, so a bare "X: Y" title reaching
    # this point is a book title (or a mis-admitted article), and colon-splitting
    # it garbles the record (EiP audit 2026-07-19: "Silent Parties: A Problem
    # for Liberalism?" -> author "Silent Parties"). Skip O-formats for them;
    # falling through to title-only/None is safer than a wrong split.
    # (O-4 "Title, by Author" stays available — EiP does use that.)
    _no_author_colon = {'essays in philosophy'}
    _container = ''
    if crossref_data:
        _ct = crossref_data.get('container-title') or []
        _container = (_ct[0] if isinstance(_ct, list) and _ct else str(_ct)).lower()
    _skip_author_split = _container in _no_author_colon

    # A quoted title carries its own colons: "Andrea Cavalletti, 'The Immemorial:
    # The Subject and Its Doubles.'" Splitting on that colon strands half the
    # title, so leave these to the comma-split branch (found 2026-09-20).
    if re.search(r',\s*[\u201c\u2018\'"][^\u201d\u2019\'"]{8,}[\u201d\u2019\'"]', stripped):
        _skip_author_split = True

    # O-1: "Author, ed(s). Title" or "Author, ed(s).: Title"
    ee_eds_match = None if _skip_author_split else re.match(
        r'^(.+?),\s*eds?\.\s*:?\s*(.+)', stripped)
    if ee_eds_match:
        author_part = ee_eds_match.group(1).strip()
        title_part = ee_eds_match.group(2).strip()
        if _looks_like_author_name(author_part) and len(author_part.split()) <= 8 and len(title_part) > 5:
            first, last, has_multiple = _extract_first_author(author_part)
            if last:
                return {
                    'book_title': title_part,
                    'book_author_first': first,
                    'book_author_last': last,
                    'is_edited_volume': True,
                    'has_multiple_authors': has_multiple,
                    'needs_doi_scrape': False,
                    'format': 'ee_author_title',
                }

    # O-2: "Author. Title" (period separator — author ends with surname 3+ chars)
    dot_splits = [] if _skip_author_split else [
        (m.start(), m.end()) for m in re.finditer(r'\.\s+', stripped)]
    for ds_start, ds_end in dot_splits:
        cand_author = stripped[:ds_start].strip()
        cand_title = stripped[ds_end:].strip()
        if not cand_title or not cand_title[0].isupper():
            continue
        last_word = cand_author.split()[-1] if cand_author.split() else ''
        if len(last_word) < 3:
            continue  # Likely an initial, not the split point
        if _looks_like_author_name(cand_author) and 2 <= len(cand_author.split()) <= 6 and len(cand_title) > 5:
            is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', cand_author, re.IGNORECASE))
            first, last, has_multiple = _extract_first_author(cand_author)
            if last:
                return {
                    'book_title': cand_title,
                    'book_author_first': first,
                    'book_author_last': last,
                    'is_edited_volume': is_edited,
                    'has_multiple_authors': has_multiple,
                    'needs_doi_scrape': False,
                    'format': 'ee_author_title',
                }
        break  # Only try first valid split

    # O-3: "Author: Title" (colon separator — author is a name, not a book title)
    ee_colon_match = None if _skip_author_split else re.match(
        r'^(.+?):\s+(.+)', stripped)
    if ee_colon_match:
        cand_author = ee_colon_match.group(1).strip()
        cand_title = ee_colon_match.group(2).strip()
        # Only treat as author:title if the pre-colon part is a short name.
        # Extra guard: reject if the candidate author contains function words
        # (prepositions, articles, conjunctions) — real author names don't have
        # "to", "for", "the", etc. unless they're name particles like "de"/"von".
        _function_words = {'the', 'a', 'an', 'of', 'on', 'in', 'for', 'and', 'to',
                           'from', 'with', 'at', 'by', 'or', 'nor', 'but', 'is',
                           'are', 'was', 'not', 'no', 'its', 'their', 'our', 'all',
                           'about', 'against', 'between', 'beyond', 'toward',
                           'towards', 'through', 'after', 'before', 'under',
                           'over', 'into', 'upon', 'without', 'within', 'since',
                           'during', 'how', 'why', 'what', 'when', 'where'}
        cand_lower = {w.lower() for w in cand_author.split()}
        has_function_word = bool(cand_lower & _function_words)
        _shape = (_looks_like_author_name(cand_author) and 2 <= len(cand_author.split()) <= 6
                  and len(cand_title) > 5 and not has_function_word)
        # "Leo Baeck: Teacher of Theresienstadt by Albert H. Friedlander"
        _tail = _title_by_tail(stripped)
        if _shape and not _tail and not _opens_with_given_name(cand_author):
            # leave out a byline or imprint that follows the title
            _head = re.split(r'\s+(?:by|BY|(?:edited|ed\.|eds\.)\s+by)\s+|\s*\((?=[^)]*(?:Press|\d{4}))'
                             r'|\.\s+(?=[A-ZÀ-Þ][\w .]+[:,])|,\s+(?=[^,]*(?:Press|Publish|Verlag|Routledge))',
                             re.sub(r'<[^>]+>', '', stripped))[0]
            if ':' in _head and len(_head) < 220:
                return _title_only(_head.rstrip(' .,'), 'colon_title_only')
        elif _shape and not _tail:
            is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', cand_author, re.IGNORECASE))
            author_clean = re.sub(r',?\s*\beds?\.?\s*$', '', cand_author,
                                  flags=re.IGNORECASE).strip()
            first, last, has_multiple = _extract_first_author(author_clean)
            if last:
                return {
                    'book_title': cand_title,
                    'book_author_first': first,
                    'book_author_last': last,
                    'is_edited_volume': is_edited,
                    'has_multiple_authors': has_multiple,
                    'needs_doi_scrape': False,
                    'format': 'ee_author_title',
                }

    # O-4: "Title by Author" (without "(review)" suffix — EE uses this too)
    ee_by_match = re.match(r'^(.+?)\s+by\s+([A-Z].+?)(?:,\s*eds?\.)?$', stripped)
    if ee_by_match:
        cand_title = ee_by_match.group(1).strip()
        cand_author = ee_by_match.group(2).strip()
        _tail = _title_by_tail(stripped)
        if _tail:                       # the last "by", not the first
            cand_title, cand_author = _tail
        # "by Romanus Cessario, O.P.": the order follows the surname
        _order = re.search(r',\s*((?:[A-Z]\.\s?){2,4})$', cand_author)
        if _order and _looks_like_author_name(cand_author[:_order.start()]) and len(cand_title) > 5:
            _f, _, _l = cand_author[:_order.start()].strip().rpartition(' ')
            return {'book_title': cand_title, 'book_author_first': _f,
                    'book_author_last': _l + ', ' + _order.group(1).replace(' ', ''),
                    'is_edited_volume': False, 'has_multiple_authors': False,
                    'needs_doi_scrape': False, 'format': 'ee_author_title'}
        if _looks_like_author_name(cand_author) and len(cand_title) > 5:
            is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', cand_author, re.IGNORECASE))
            author_clean = re.sub(r',?\s*\beds?\.?\s*$', '', cand_author,
                                  flags=re.IGNORECASE).strip()
            first, last, has_multiple = _extract_first_author(author_clean)
            if last:
                return {
                    'book_title': cand_title,
                    'book_author_first': first,
                    'book_author_last': last,
                    'is_edited_volume': is_edited,
                    'has_multiple_authors': has_multiple,
                    'needs_doi_scrape': False,
                    'format': 'ee_author_title',
                }

    # --- Format F: "Title - Author" or "Title- Author (eds)" (Phil Quarterly old format) ---
    dash_match = re.match(r'^(.+?)\s*[-\u2013\u2014]\s*(.+?)$', stripped)
    if dash_match:
        book_title = dash_match.group(1).strip()
        author_str = dash_match.group(2).strip()
        # Validate: title should be >3 chars, author should look like a name
        is_edited = bool(re.search(r'\beds?\.?\b|\beditors?\b', author_str, re.IGNORECASE))
        author_clean = re.sub(r',?\s*\(eds?\.\)\s*$|\beds?\.?\s*$|\beditors?\s*$', '',
                              author_str, flags=re.IGNORECASE).strip().rstrip(',').strip()
        first, last, has_multiple = _extract_first_author(author_clean)
        if book_title and last and len(book_title) > 3 and _looks_like_author_name(author_clean):
            return {
                'book_title': book_title,
                'book_author_first': first,
                'book_author_last': last,
                'is_edited_volume': is_edited,
                'has_multiple_authors': has_multiple,
                'needs_doi_scrape': False,
                'format': 'title_dash_author',
            }

    # --- Format D: title is "Book Review" or similar generic text ---
    if stripped.strip().lower() in ('book review', 'book reviews', 'book review.',
                                    'book received', 'book notes', 'book note',
                                    'book reviews:', 'reviews', 'review'):
        return {
            'book_title': '',
            'book_author_first': '',
            'book_author_last': '',
            'is_edited_volume': False,
            'has_multiple_authors': False,
            'needs_doi_scrape': True,
            'format': 'generic_title',
        }

    # --- Bare reference-work title: "The Routledge Handbook of X" ---
    # Some journals deposit only the book's title for a review, with no byline
    # and no imprint. is_book_review() accepts these but every parsing branch
    # declined, so the review was dropped entirely (found 2026-09-06).
    # Deliberately narrow: a blanket title-only fallback would also admit
    # "Book Reviews" section records and article titles that slip the gate.
    # The author (usually an editor) is left to OpenAlex/Open Library.
    _bare = re.sub(r'<[^>]+>', '', stripped).strip().rstrip('.')
    if _bare and len(_bare) < 140 and not re.search(r'\d\s*pp\b|ISBN|[£$€]', _bare):
        if _REFERENCE_WORK.match(_bare):
            return {
                'book_title': _bare,
                'book_author_first': '',
                'book_author_last': '',
                'is_edited_volume': True,
                'has_multiple_authors': False,
                'needs_doi_scrape': True,
                'format': 'reference_work_title',
            }

    # --- Fallback: try plain text "LastName, First. Title. Publisher..." ---
    plain = re.sub(r'<[^>]+>', '', stripped).strip()
    plain = re.sub(r',\s*,+', ',', plain)
    fallback = re.match(r'^([A-Z][^.]+?)\.\s+([^.]+?)\.', plain)
    if fallback:
        author_section = fallback.group(1).strip()
        book_title = fallback.group(2).strip()
        is_edited = bool(re.search(r'\beds?\.?\b', author_section, re.IGNORECASE))
        author_clean = re.sub(r',?\s*\beds?\.?\s*$', '', author_section,
                              flags=re.IGNORECASE).strip().rstrip(',').strip()
        first, last, has_multiple = _extract_first_author(author_clean)
        if book_title and last and len(book_title) > 3:
            return {
                'book_title': book_title,
                'book_author_first': first,
                'book_author_last': last,
                'is_edited_volume': is_edited,
                'has_multiple_authors': has_multiple,
                'needs_doi_scrape': False,
                'format': 'fallback',
            }

    return None


_NAME_LOWERCASE = {
    'de', 'van', 'von', 'der', 'den', 'di', 'da', 'del', 'della', 'du', 'la', 'le',
    'dos', 'das', 'do', 'ten', 'ter', 'el', 'al', 'bin', 'ibn', 'y', 'e', 'i', 'zu',
    'zur', 'zum', 'af', 'av', 'st', 'ben', 'bat', 'vom', 'het', 'des', 'los', 'las',
    'lo', 'op', 'te', 'dem', 'ap', 'abu', 'san', 'dalla', 'degli', 'dei', 'delle',
    'wa', 'z', 'v', 'am', 'of', 'the',
    'and', 'et', 'with', 'ed', 'eds', 'trans', 'tr', 'jr', 'sr',
}


#: First names of at least two reviewers in the index (one per line).
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'given_names.txt'),
          encoding='utf-8') as _f:
    _GIVEN_NAMES = frozenset(_f.read().split())


def _opens_with_given_name(text: str) -> bool:
    """Does this start with an initial or a first name people actually have?

    "Sentimental Rules: On the Natural Foundations of Moral Judgment" has the
    shape of "Author: Title"; only the words tell them apart. Hundreds of titles
    lost their opening words to that reading (found 2026-12-23).
    """
    words = re.sub(r'^(?:(?:Sir|St|Saint|Dr|Prof|Rev|Fr|Lord|Pope)\b\.?\s*)+', '', text or '').split()
    if not words:
        return False
    # "BUBNER, Rüdiger": the given name follows the comma
    inverted = re.match(r"^[^,]{2,40},\s+([^\s,]+)(?:\s+[A-ZÀ-Þ][\w.’'-]*){0,2}$", text.strip())
    if inverted and (re.match(r'^[A-ZÀ-Þ]\.', inverted.group(1)) or inverted.group(1).lower() in _GIVEN_NAMES):
        return True
    w = words[0].strip('.,;:()')
    if re.match(r"^[A-ZÀ-Þ]\.", words[0]) or len(w) == 1 or (w.isupper() and len(w) <= 3 and len(words) > 1 and w.lower() not in ('the', 'an', 'on', 'why', 'how')):
        return True
    return w.lower() in _GIVEN_NAMES or w.split('-')[0].lower() in _GIVEN_NAMES


def _title_only(book_title: str, fmt: str) -> Dict:
    return {'book_title': book_title.strip(), 'book_author_first': '', 'book_author_last': '',
            'is_edited_volume': False, 'has_multiple_authors': False,
            'needs_doi_scrape': True, 'format': fmt}


def _title_by_tail(text: str):
    """("Title: Subtitle", "Author") when the text closes with "by Author"."""
    m = re.match(r"^(.{6,}?)\s+by\s+([A-ZÀ-Þ][^:]{3,60})$", text)
    if m and re.search(r'\bby\s+[A-ZÀ-Þ]', m.group(1)):
        return None                     # two books: "X by A, and: Y by B"
    if m and _looks_like_author_name(re.sub(r',\s*(?:[A-Z]\.\s?){2,4}$', '', m.group(2))) and _opens_with_given_name(m.group(2)):
        return m.group(1).strip(), m.group(2).strip()
    return None


def _looks_like_author_name(text: str) -> bool:
    """
    Heuristic: does this text look like a person's name rather than a title fragment?
    Used to validate that text extracted before <i> tags is actually an author.
    """
    if not text:
        return False

    words = text.split()
    if len(words) < 2 or len(words) > 6:
        # Require at least 2 words (first + last name). Single-word "names"
        # like "Convention", "Pragmaticism", "Logicians" are almost always
        # title fragments, not author names.
        return False

    # No person's name starts with "The"/"An" — but plenty of book titles do
    # ("The Cambridge Companion to Augustine's Sermons" once parsed as author
    # "The Cambridge Companion to" / title "Sermons"). Bare "A" is deliberately
    # NOT rejected here: it is a common leading initial (A. W. Moore, A. A.
    # Long, A. Rupert Hall).
    if words[0].lower().rstrip('.,') in {'the', 'an'}:
        return False

    # After the first word, a lowercase word in a name is a particle ("von",
    # "de", "of" in "John of Salisbury") or a joiner ("and", "with"). Anything
    # else is prose: "Bitcoin as Private Fiat: ..." was read as Author: Title.
    # And no surname ends in -ism ("Existentialist Constitutivism: ...").
    for w in words[1:]:
        bare = w.lower().strip('.,;:()')
        if (w[:1].islower() and bare not in _NAME_LOWERCASE
                and not re.match(r"(?:[dl]['’]|al-|el-|'t$)", w.lower())):
            return False
    if any(len(w) > 5 and w.lower().strip('.,;:()').endswith(('ism', 'isms')) for w in words):
        return False

    # Author names are short and mostly capitalized words
    # Title fragments tend to have lowercase words or common nouns/adjectives
    non_name_words = {'the', 'a', 'an', 'of', 'on', 'in', 'for', 'and', 'to', 'from',
                      'review', 'book', 'symposium', 'critical', 'reflections',
                      'commentary', 'response', 'reply', 'essay', 'matter', 'body',
                      'special', 'is', 'what', 'how', 'why', 'case', 'against',
                      'beyond', 'toward', 'towards', 'between', 'its', 'or',
                      'not', 'with', 'this', 'that', 'their', 'some', 'all'}

    # Common nouns/adjectives that appear in titles but not as surnames
    title_words = {'nature', 'ethics', 'justice', 'ecology', 'environmental',
                   'religion', 'global', 'climate', 'autonomous', 'literature',
                   'engaging', 'doing', 'cheap', 'plant', 'animal', 'wild',
                   'poverty', 'growth', 'being', 'piano', 'extinction', 'new',
                   'connection', 'sustainability', 'change', 'world', 'earth',
                   'value', 'morality', 'resources', 'rights', 'land',
                   'marxism', 'stoic', 'african', 'desiring', 'inherent',
                   'intrinsic', 'social', 'disclosive', 'food',
                   'convention', 'science', 'cognitive', 'moral', 'political',
                   'philosophical', 'nations', 'century', 'logicians', 'early',
                   'reasoners', 'modern', 'ancient', 'classical', 'theory',
                   'philosophy', 'metaphysics', 'epistemology', 'logic',
                   'consciousness', 'knowledge', 'language', 'pragmatism',
                   'canada', 'europe', 'america', 'asia', 'first', 'second'}

    # If most words are non-name words, this is probably a title fragment
    lower_words = [w.lower().rstrip('.,;:?!') for w in words]
    non_name_count = sum(1 for w in lower_words if w in non_name_words)
    if non_name_count >= len(words) / 2:
        return False

    # If any word is a common title word (and not a known surname), flag as suspicious
    # Allow it only if there are also clear name indicators (initials like "J." or "M.")
    title_word_count = sum(1 for w in lower_words if w in title_words)
    has_initial = any(re.match(r'^[A-Z]\.$', w) for w in words)
    if title_word_count > 0 and not has_initial:
        return False

    # Check that at least the last word starts with uppercase (last name)
    last_word = words[-1]
    if not last_word[0].isupper() and not last_word[0] == "'":
        return False

    return True


def _extract_first_author(author_str: str) -> Tuple[str, str, bool]:
    """
    Extract the first author's (first, last) from an author string.
    Handles "Last, First", "First Last", "A and B", initials, Jr/Sr.
    Returns (first, last, has_multiple).
    """
    if not author_str:
        return ('', '', False)

    # Clean up
    author_str = author_str.replace(';', ',')
    # The mark must stand alone: without the boundary "Reed", "Ahmed" and
    # "Alfred North" lost their last letters (found 2026-12-23).
    author_str = re.sub(r'^(?:eds?\.|trans\.)\s*', '', author_str.strip(), flags=re.IGNORECASE)
    author_str = re.sub(r'(?:,\s*|\s+)(?:eds?\.?|trans\.?|translator|editor)(\s|$)', r'\1',
                        author_str, flags=re.IGNORECASE)
    author_str = re.sub(r'[,.\s]+$', '', author_str).strip()

    comma_count = author_str.count(',')
    has_jr_sr = bool(re.search(r',\s*(Jr|Sr)\.?', author_str, flags=re.IGNORECASE))
    effective_commas = comma_count - (1 if has_jr_sr else 0)
    has_multiple = ' and ' in author_str.lower() or effective_commas > 1

    if has_multiple:
        # Take the part before "and" or first comma-separated chunk
        first_chunk = re.split(r'\s+and\s+', author_str, maxsplit=1, flags=re.IGNORECASE)[0]
        first_chunk = first_chunk.strip().rstrip(',').strip()
        # If "Last, First" format
        if ',' in first_chunk:
            parts = first_chunk.split(',', 1)
            return (parts[1].strip(), parts[0].strip(), True)
        # "First Last" format
        parts = first_chunk.split()
        if len(parts) >= 2:
            return (' '.join(parts[:-1]), parts[-1], True)
        elif len(parts) == 1:
            return ('', parts[0], True)
        return ('', '', True)

    # Single author
    if ',' in author_str:
        parts = author_str.split(',')
        last = parts[0].strip()
        first = parts[1].strip() if len(parts) >= 2 else ''
        # Handle Jr/Sr
        if len(parts) >= 3:
            jr_sr = parts[2].strip()
            if re.match(r'(Jr|Sr)\.?$', jr_sr, flags=re.IGNORECASE):
                last = f"{last}, {jr_sr}"
        return (first, last, False)

    # No comma: "First Last"
    parts = author_str.split()
    if len(parts) >= 2:
        return (' '.join(parts[:-1]), parts[-1], False)
    elif len(parts) == 1:
        return ('', parts[0], False)
    return ('', '', False)


# --- Book review detection ---

# ---------------------------------------------------------------------------
# Review-citation detection ('citation_required' mode)
#
# Some journals stopped depositing italic tags, so italic_only silently fell to
# zero while the weekly run still reported success (Faith and Philosophy, 2023).
# 'all' mode is not the answer: measured across those journals it flags ordinary
# article titles at roughly a 1:1 rate. What actually separates a review is that
# its title is a *citation* — it names the book's author, or sets the book's
# title in caps with the author leading.
#
# The leading-name form ("Alister McGrath, Christian Apologetics: An
# Introduction") is the risky one, because a noun phrase before a comma looks
# the same. It is guarded three ways and, more importantly, this mode is opt-in
# per journal: turn it on only after reading that journal's recent titles.
# ---------------------------------------------------------------------------

#: generic words that never sit inside a personal name. Deliberately short:
#: a list tuned to kill specific false positives would not survive new data.
_CITE_STOP = {
    "on", "of", "the", "a", "an", "in", "for", "against", "or", "to", "from", "with",
    "why", "how", "what", "is", "are", "be", "can", "does", "do", "not", "no", "without",
    "beyond", "before", "after", "under", "over", "between", "through", "toward", "towards",
    "some", "this", "that", "new", "two", "three", "reply", "response", "introduction",
    "review", "essay", "case", "problem", "theory", "ethics", "philosophy", "nature",
}
_CITE_TOK = r"(?:[A-Z]\.|[A-Z][\w'\u2019\u00C0-\u024F-]+)"
_CITE_NAME = r"%s(?:\s+%s){1,3}" % (_CITE_TOK, _CITE_TOK)
# No re.I on the whole pattern: it would make [A-Z] match lowercase and the
# capture would swallow the "and" joining two editors.
_CITE_BY = re.compile(
    r",\s*(?i:edited\s+by|written\s+by|translated\s+by|trans\.\s*by|by)\s+(%s)" % _CITE_NAME)
_CITE_EXPLICIT = re.compile(
    r"^\s*(book\s+)?review\b|\(review\)|^reviewed\s+work|critical\s+notice", re.I)
_CITE_LEAD = re.compile(
    r"^(%s(?:\s+and\s+%s)*)\s*,\s*(?:eds?\.\s*,?\s*)?(.+)$" % (_CITE_NAME, _CITE_NAME))


def _cite_looks_like_name(s: str) -> bool:
    """A personal name, rather than a noun phrase that happens to be capitalised."""
    for part in re.split(r"\s+and\s+", s.strip()):
        toks = part.split()
        if not (2 <= len(toks) <= 4):
            return False
        if any(t.lower().strip(".,") in _CITE_STOP for t in toks):
            return False
        if not all(re.match(r"^(?:[A-Z]\.|[A-Z])", t) for t in toks):
            return False
        if not any(re.match(r"^[A-Z]\.$", t) or len(t) > 3 for t in toks):
            return False
    return True


def _cite_title_cased(rest: str) -> bool:
    """Book titles are set in title case or caps; article prose is not."""
    words = [w for w in re.findall(r"[A-Za-z][\w'\u2019-]*", rest) if len(w) > 3]
    if not words:
        return False
    return sum(1 for w in words if w[0].isupper()) / len(words) >= 0.8


def looks_like_review_citation(title: str) -> bool:
    """Is this title a book citation rather than an article title?"""
    t = re.sub(r"\s+", " ", (title or "")).strip()
    if not t:
        return False
    if _CITE_EXPLICIT.search(t):
        return True
    m = _CITE_BY.search(t)
    if m and _cite_looks_like_name(m.group(1)):
        return True
    m = _CITE_LEAD.match(t)
    if m and _cite_looks_like_name(m.group(1)):
        rest = m.group(2).strip()
        if len(rest) < 20:
            return False
        # "A, B, and C: subtitle" enumerates; that is an article title. This also
        # costs the occasional real book whose title has an Oxford comma, which
        # is the right side of the trade at a 13:1 ratio.
        if re.search(r",\s*and\s+\S", rest):
            return False
        if not _cite_title_cased(rest):
            return False
        # a monograph cited this way carries a subtitle, or the journal sets the
        # title in caps; "Taking Risks, With and Without Probabilities" has neither
        if ":" not in rest and not rest.isupper():
            return False
        return rest[0].isupper() or rest[0] in "\u2018\u201c'\""
    return False


_CITED_PLACES = {
    'london', 'oxford', 'cambridge', 'new york', 'princeton', 'boston', 'leiden', 'brill', 'berlin', 'paris', 'toronto',
    'chicago', 'stanford', 'new haven', 'ithaca', 'edinburgh', 'manchester', 'stuttgart', 'hamburg', 'frankfurt',
    'frankfurt am main', 'dordrecht', 'basingstoke', 'abingdon', 'philadelphia', 'baltimore', 'durham', 'notre dame',
    'bloomington', 'milan', 'milano', 'rome', 'roma', 'turin', 'torino', 'bologna', 'pisa', 'firenze', 'florence', 'madrid',
    'barcelona', 'geneva', 'zurich', 'basel', 'vienna', 'wien', 'munich', 'münchen', 'tübingen', 'göttingen', 'turnhout',
    'leuven', 'louvain', 'brussels', 'amsterdam', 'washington', 'washington dc', 'lanham', 'albany', 'los angeles', 'berkeley',
    'minneapolis', 'montreal', 'montréal', 'dublin', 'cardiff', 'glasgow', 'liverpool', 'bristol', 'newcastle', 'exeter',
    'woodbridge', 'aldershot', 'farnham', 'cheltenham', 'cham', 'singapore', 'sydney', 'melbourne', 'charlottesville',
    'pittsburgh', 'evanston', 'indianapolis', 'eugene', 'grand rapids', 'waco', 'seattle', 'austin', 'athens', 'jerusalem',
    'tel aviv', 'uk', 'usa', 'ma', 'ny', 'nj', 'ca', 'ct', 'md', 'pa', 'in', 'oh', 'dc', 'leipzig', 'heidelberg', 'freiburg',
    'bern', 'lisbon', 'warsaw', 'prague', 'budapest', 'stockholm', 'uppsala', 'copenhagen', 'oslo', 'helsinki', 'verso'}


def _byline_people(rest: str) -> list:
    """The personal names at the front of "Ann Blair, Princeton & Oxford, Princeton University Press, 2026"."""
    people = []
    # "Achille Mbembe. Translated by ...", "Max Skjönsberg. Cambridge, ...": the
    # names stop at a full stop that does not follow an initial.
    rest = re.split(r"(?<=[^\W\d_]{3})\.\s+(?=[A-ZÀ-Þ])", rest)[0] if not re.match(r'(?:[^\W\d_]{1,2}\.\s?)+$', rest) else rest
    # "Alison McQueen Cambridge University Press": no comma before the imprint
    rest = re.sub(r'(?<=[a-zß-ÿ])\s*(?=(?:Cambridge|Oxford|Harvard|Princeton|Yale|Edinburgh|Stanford|Columbia|Chicago|MIT|Polity|Duke) '
                  r'(?:University |Univ\.? )?Press\b|(?:Palgrave|Routledge|Bloomsbury|Springer)\b)', ', ', rest)
    for group in rest.split(','):
        group = group.strip().strip('.')
        pieces = [p.strip() for p in re.split(r'\s+(?:and|&)\s+|^(?:and|&)\s+', group.split(':')[0]) if p and p.strip()]
        for piece in pieces:
            bare = re.sub(r'\s*\(.*?\)', '', piece.lower()).strip('. ')
            if re.fullmatch(r'(?:Jr|Sr|II|III|IV)', piece.strip('.')) and people:
                people[-1] += ', ' + piece
                continue
            if (bare in _CITED_PLACES or len(piece.split()) < 2 or len(piece.split()) > 6 or re.search(r'\d', piece)
                    or re.search(r'\b(?:press|verlag|books|publish\w*|editions?|éditions|university|routledge|palgrave|'
                                 r'bloomsbury|springer|series|classics|edizioni|champion|perspectives|peter lang|boca raton|oxford-new york|'
                                 r'translat\w+|edited|trans|vols?)\b', bare)
                    or not re.match(r"[A-ZÀ-ÞŁŚŽŠČŐ'’]", piece.split()[-1].split("'")[-1][:1] or ' ')
                    and not re.search(r"[A-ZÀ-ÞŁŚŽŠČŐ]", piece.split()[-1])):
                return people
            people.append(piece)
        if ':' in group:
            return people
    return people


def subtitle_citation(title: str, subtitle: str) -> Optional[Dict]:
    """The book reviewed, when the publisher's record splits its citation in two.

    Taylor & Francis: title "In the scholar's workshop", subtitle "by Ann Blair,
    Princeton & Oxford, Princeton University Press, 2026, 360pp, ISBN ...".
    Springer (Journal of the History of Biology): title "Adrienne Mayor, The
    First Fossil Hunters", subtitle "Princeton: Princeton University Press, 2011,
    ISBN: ..., 400 pp." None unless the subtitle really is a citation.
    """
    def tidy(text):
        text = html.unescape(html.unescape(re.sub(r'<[^>]+>', '', text or '')))
        return re.sub(r'\s+', ' ', text).replace(' ,', ',').strip()
    # "Headline <b>Title</b>, by X ...": the book is the part in bold
    bold = re.search(r'\S.*?<b>\s*(.{4,}?)\s*</b>', title or '', re.S)
    title, subtitle = tidy(bold.group(1) if bold else title), tidy(subtitle)
    pages = re.search(r'\b\d+\s?pp?\b|\bpp?\.', subtitle)
    year = re.search(r'\b(?:1[6-9]|20)\d\d\b', subtitle)
    if not title or not (re.search(r'\bISBN\b|\b97[89]\d{10}\b', subtitle, re.I) or (pages and year)):
        return None
    edited = False
    essay = re.match(r'(?i)(?:review essay|essay review|critical notice)\b', title)
    if essay:
        m = re.match(r'(?P<book>.{8,}?),? (?P<how>edited by|by) (?P<rest>[A-ZÀ-Þ].*)', subtitle)
        if not m:
            return None
        title = m.group('book').strip(' ,.')
    else:
        m = re.match(r'(?i)(?P<how>(?:selected |introduced |written |compiled )?(?:and )?(?:edited|translated|written|compiled)'
                     r'(?: and \w+)? by|eds?\.? by|by)\s+(?P<rest>.*)', subtitle)
    if m:
        people = _byline_people(m.group('rest'))
        edited = 'ed' in m.group('how').lower().split(' ')[0]
    else:
        # "Author, Title" in the title; "City: Publisher, year" in the subtitle
        m = re.match(r'(?P<who>[^,:]{4,80}?)(?P<ed>,? \(?eds?\.?\)?)?, (?P<book>[A-ZÀ-Þ0-9‘“"\'].{3,})', title)
        if not m or not re.match(r"[A-ZÀ-Þ][\w .&/'’-]+: ?[A-ZÀ-Þ]", subtitle):
            return None
        people = _byline_people(m.group('who'))
        if not people or not all(_looks_like_author_name(p) for p in people):
            return None
        title, edited = m.group('book').strip(' .'), bool(m.group('ed'))
    if not people:
        first = last = ''
    else:
        lead = people[-1].split(', ')[0].split()
        particles = 1
        while len(lead) - particles > 1 and lead[-particles - 1].lower() in ('van', 'von', 'de', 'der', 'del', 'della', 'di', 'du', 'la', 'le', 'el', 'ten', 'ter', 'da'):
            particles += 1
        last = ' '.join(lead[-particles:]) + people[-1][len(' '.join(lead)):]
        first = ' '.join(lead[:-particles])
        if len(people) > 1:
            first = ', '.join(people[:-1]) + ' and ' + first
    return {'book_title': title, 'book_author_first': first, 'book_author_last': last, 'is_edited_volume': edited,
            'has_multiple_authors': len(people) > 1, 'needs_doi_scrape': False}


def is_book_review(crossref_item: dict, detection_mode: str = 'all') -> bool:
    """Check if a Crossref work item is a book review.

    Args:
        crossref_item: Crossref API work item.
        detection_mode: Controls which heuristics are used.
            'all'        — use every pattern (default, good for EE/JVI-style journals)
            'italic_only' — only detect via italic tags or explicit "book review" text
                           (safe for journals whose article titles use colons/subtitles)
            'dialogue'   — like italic_only but also detects ALL-CAPS author names
                           in the title (Dialogue's distinctive review format)
            'citation_required' — accept only titles shaped like a book citation
                           ("Title, by Author", "Author, TITLE: Subtitle",
                           "written by"/"edited by"). For journals that stopped
                           depositing italic tags. Opt-in per journal.
            'bib_required' — only accept items with explicit bibliographic markers
                           (Pp., ISBN, "by Author Name", "(review)", explicit "book
                           review" / "review of"). Italic tags alone are NOT enough.
                           Use for journals like Hastings Center Report whose articles
                           frequently use italicized subtitles.
    """
    # Oxford's records carry line breaks and indentation inside titles, which
    # upset every length comparison below.
    if crossref_item.get('title') and crossref_item['title'][0]:
        crossref_item = {**crossref_item, 'title': [re.sub(r'\s+', ' ', crossref_item['title'][0]).strip()]}
    title = (crossref_item.get('title', ['']) or [''])[0].lower()
    subtitle = ((crossref_item.get('subtitle') or [''])[0] or '').lower()
    title_plus_sub = title + ' ' + subtitle
    if subtitle_citation((crossref_item.get('title') or [''])[0], (crossref_item.get('subtitle') or [''])[0]) \
            and not re.search(r'corrigend|erratum|correction', title):
        return True

    # Exclude non-review items (check both title and subtitle)
    exclude = ['editorial:', 'announcing', 'comment on', 'response to', 'reply to',
               'correction', 'erratum', 'retraction', 'call for papers',
               'book notes', 'books received', 'brief notices', 'notes on our contributors',
               'general index', 'author responds']
    # "<i>Fractured Goodness: Aristotle's Response to Plato's Form of the
    # Good</i>, by Christopher Shields": the phrase belongs to the book's own
    # title, and the record is a citation, not a reply.
    m_cite = re.match(r'\s*<i>(.*?)</i>\s*,?\s*(?:by|edited by|eds?\.? by|translated by)\b',
                      title, re.S)
    cited = m_cite.group(1) if m_cite else ''
    for pattern in exclude:
        if pattern in title_plus_sub:
            if cited and pattern in cited and pattern not in title_plus_sub.replace(cited, '', 1):
                continue
            return False

    # "<i>Cavendish</i>, by Alison Peterman", however short the title
    if re.match(r'\s*<i>[^<]{3,}</i>\s*,?\s*(?:by|edited by|translated by)\s+[A-ZÀ-Þ]',
                (crossref_item.get('title', ['']) or [''])[0]):
        return True
    # "Kathryn Sophia Belle , Beauvoir and Belle: ...": the space before the
    # comma is where the publisher's markup was
    m_gap = re.match(r'([^,:]{5,60}) , (?=[A-ZÀ-Þ])', (crossref_item.get('title', ['']) or [''])[0])
    if m_gap and not crossref_item.get('abstract') and crossref_item.get('author') \
            and all(_looks_like_author_name(p) for p in re.split(r' and | & ', m_gap.group(1))):
        return True

    # Length heuristic: items > 15 pages are very rarely book reviews.
    # Skip the check when the title has explicit review framing (already
    # near-certain review) or when the page field is missing/non-numeric.
    page_field = crossref_item.get('page', '') or ''
    page_m = re.match(r'\s*(\d+)\s*[-–]\s*(\d+)', page_field)
    if page_m:
        first_pg = int(page_m.group(1))
        last_pg = int(page_m.group(2))
        page_count = last_pg - first_pg + 1
        # Strong-review signals that override the length check
        explicit = bool(
            'book review' in title or 'book reviews' in title or
            '(review)' in title or 'review of' in title or
            'critical notice' in title or 'reviewed work' in title or
            re.search(r'\bISBN\b|\b[Pp]p\.\s', (crossref_item.get('title', ['']) or [''])[0])
        )
        if page_count > 15 and not explicit:
            return False

    # bib_required mode: only accept items with EXPLICIT bibliographic markers.
    # Italic tags alone are NOT enough (Hastings/etc. use italic subtitles for
    # article-style content).
    raw_title_check = (crossref_item.get('title', ['']) or [''])[0]
    if detection_mode == 'bib_required':
        has_bib = (
            '(review)' in title or
            'book review' in title or 'book reviews' in title or
            'review of' in title or 'reviewed work' in title or
            'critical notice of' in title or
            bool(re.search(r'\bISBN\b|\b[Pp]p\.\s|\bpp\.\s\d', raw_title_check)) or
            # "Title by Author Name" with capitalized name after "by"
            bool(re.search(r'\bby\s+[A-Z][a-z]+\s+[A-Z][a-zA-Z\-]+', raw_title_check))
        )
        if not has_bib:
            return False

    # citation_required mode: accept only titles that read as a book citation.
    # Opt-in per journal — see the note above looks_like_review_citation.
    if detection_mode == 'citation_required':
        return looks_like_review_citation(raw_title_check)

    # no_abstract mode: OUP's Philosophical Quarterly deposits reviews as the
    # bare book title (no italics) with the reviewer as author. What sets them
    # apart is that articles carry an abstract and a reference list, reviews
    # neither. Checked against every PQ item 2015-2026.
    if detection_mode == 'no_abstract':
        if re.search(r'book review|critical notice|critical review of', title):
            return True
        if crossref_item.get('abstract'):
            return False
        if re.match(r"(?:discussion|reply|response|editor['’]s note|editorial|introduction|corrigendum|correction|oup accepted manuscript)\b", title):
            return False
        # A review is signed; front matter ("Notes on Contributors") is not.
        if not crossref_item.get('author'):
            return False
        # The British Journal of Aesthetics, deposited the same way, also runs
        # cover-artist notes, obituaries, book-symposium pieces and exhibition
        # reviews ("‘Andy Warhol’, Tate Modern, London, 12 March – 15 November
        # 2020") without abstracts.
        if re.match(r"(?:notes? on (?:the )?(?:contributors?|cover artist)|synopsis|pr[eé]cis\b|replies to)", title):
            return False
        if re.search(r"\bin memoriam\b|\bexhibition at\b|\bat the national gallery\b"
                     r"|\b\d{1,2} [a-z]{3,9}\s*[–—-]\s*\d{1,2} [a-z]{3,9} \d{4}\b", title):
            return False
        n_pages = (last_pg - first_pg + 1) if page_m else None
        if n_pages is not None and 1 <= n_pages <= 5:
            return True
        if crossref_item.get('reference-count', 0) > 5:
            return False
        return n_pages is None or 1 <= n_pages <= 9

    # Positive indicators
    # Italic/bold tags suggest a book title, but only if they dominate the title
    # or appear in a review-like framing context. An italic phrase embedded in a
    # longer article title might just be a mention, not a review.
    raw_title_for_tags = (crossref_item.get('title', ['']) or [''])[0]
    plain_text = re.sub(r'<[^>]+>', '', raw_title_for_tags).strip()
    for tag_re in [r'<(?:i|em)>(.*?)</(?:i|em)>', r'<(?:b|strong)>(.*?)</(?:b|strong)>']:
        tag_match = re.search(tag_re, title)
        if tag_match:
            tag_text = re.sub(r'<[^>]+>', '', tag_match.group(1)).strip()
            if len(tag_text) >= 15:
                tag_ratio = len(tag_text) / max(len(plain_text), 1)
                starts_with_tag = raw_title_for_tags.lstrip().startswith(('<i>', '<em>', '<b>', '<strong>'))
                # Detect if tagged text is dominant or title starts with tag
                if tag_ratio > 0.5 or (starts_with_tag and tag_ratio > 0.3):
                    return True
                # Detect review-like framing: possessive before italic ("Author's <i>Title</i>")
                # or review verbs ("reading", "re-reading", "reviewing")
                # Only trigger if pre-tag text is short (< 60 chars of plain text),
                # to avoid matching articles that just mention "Author's <i>Book</i>" in passing
                pre_tag = raw_title_for_tags[:tag_match.start()].rstrip()
                pre_tag_plain = re.sub(r'<[^>]+>', '', pre_tag).strip()
                if re.search(r"['\u2019]s\s*$", pre_tag) and len(pre_tag_plain) < 60:
                    return True
                if re.search(r'\b(?:re-?reading|reviewing|review of)\s*$', pre_tag, re.IGNORECASE):
                    return True
                # Italic text at end of title (nothing substantial after closing tag)
                post_tag = raw_title_for_tags[tag_match.end():].strip()
                post_plain = re.sub(r'<[^>]+>', '', post_tag).strip()
                if len(post_plain) < 5 and tag_ratio > 0.25:
                    return True
    if '(review)' in title:
        return True

    # Full citation signature: "…, by Author … <year>. … NNN pp." — a title
    # carrying an author byline plus year AND page count is a review citation
    # in any journal (BEQ switched to this style in 2025; its italic_only mode
    # was silently skipping them). Active in every detection mode: article
    # titles essentially never contain this triple.
    if re.search(r',\s+by\s+[A-ZÀ-Þ]', raw_title_for_tags) \
            and re.search(r'\b(?:19|20)\d{2}\b', raw_title_for_tags) \
            and re.search(r'\b\d+\s*pp\b', raw_title_for_tags):
        return True

    indicators = ['book review', 'book reviews', 'review of', 'reviewed work',
                   'critical notice of']
    for ind in indicators:
        if ind in title:
            return True

    # "Review: Author: Title" (Mind format)
    if re.match(r'^review:\s', title):
        return True

    raw_title = (crossref_item.get('title', ['']) or [''])[0]

    # Pattern: 'Author, "Title"' or "Author, 'Title'" (Philosophy in Review)
    if re.match(r'''^[A-Z].+?,\s*(?:\(eds?\.?\)\s*,?\s*)?["'\u201c'].{10,}["'\u201d']''', raw_title):
        return True

    # Pattern: "<b>Author</b>: Title" (Kant-Studien review format)
    if re.match(r'^<b>[^<]{5,}</b>\s*:', raw_title):
        return True

    # Pattern: "Title. By/by/Par AuthorName." (Heythrop Journal / Thomist / Dialogue French format)
    if re.search(r'\.\s+(?:[Bb]y|[Pp]ar)\s+[A-Z][a-z]', raw_title):
        return True

    # Bibliographic markers: publisher names, ISBN, or page counts in the title
    # are strong signals of a book review citation — articles never contain these.
    # Safe even in italic_only mode.
    if re.search(r'\bISBN\b', raw_title):
        return True
    if re.search(r'\b[Pp]p\.\s', raw_title):
        return True
    publisher_re = r'(?:University Press|Oxford UP|Cambridge UP|Oxford University|Cambridge University|Princeton University|Harvard University|Yale University|Routledge|De Gruyter|Springer Verlag|Meiner|Clarendon Press|Bloomsbury|Palgrave|Johns Hopkins|MIT Press|Cornell University|Columbia University|Duke University|Edinburgh University|Stanford University|Blackwell|Brill|Nomos|Suhrkamp|Gallimard|Vrin|Alber|Felix Meiner|Klostermann|Duncker|Mohr Siebeck|Quodlibet|Olms)'
    if re.search(publisher_re, raw_title):
        return True

    # Dialogue-style detection: ALL-CAPS author names in the title
    # e.g. "Developing the Virtues JULIA ANNAS, DARCIA NARVAEZ ... Oxford: OUP, 2017"
    if detection_mode in ('all', 'dialogue'):
        if re.search(r'[A-Z]{3,}\s+[A-Z]{3,}', raw_title):
            return True

    # --- Name-based heuristics (skip for italic_only and dialogue modes) ---
    if detection_mode in ('italic_only', 'dialogue'):
        return False

    # Pattern: "Title by PersonName" at end (Thomist pre-2023 format)
    # Requires " by " followed by text that looks like a person's name, at end of title
    by_end = re.search(r'\s+by\s+(.+?)\s*$', raw_title)
    if by_end and by_end.start() > 10 and _looks_like_author_name(by_end.group(1).strip()):
        return True

    # Pattern: "Author's Title..." (EJPE possessive format)
    if re.match(r"^(?:Review of )?[A-Z][a-z]+(?:\s[A-Z]\.?)* [A-Z][a-zA-Z-]+['\u2019]s\s", raw_title):
        return True

    # Pattern: "Title. By Author: Publisher, Year. Pages."
    if re.search(r'\d+\s*pp\b', raw_title, re.IGNORECASE):
        return True

    # Pattern: starts with "LastName, First. <i>Title</i>" (common Crossref book review format)
    author_comma_match = re.match(r'^([A-Z][a-zA-Z-]+),\s+([A-Z][a-z])', raw_title)
    if author_comma_match:
        surname = author_comma_match.group(1)
        if 2 <= len(surname) <= 20 and surname.lower() not in (
            'nature', 'ethics', 'justice', 'ecology', 'the', 'being', 'value',
            'animal', 'people', 'land', 'wild', 'extinction', 'poverty', 'growth',
            'criteria', 'analysis', 'freedom', 'democracy', 'knowledge',
            'autonomy', 'causation', 'identity', 'language', 'meaning',
            'reality', 'perception', 'inference', 'consciousness'):
            return True

    # Pattern: "Title, by Author"
    if re.search(r',\s+by\s+[A-Z]', raw_title):
        return True

    # Pattern: "Author: Title" (Environmental Ethics format)
    colon_match = re.match(r'^([A-Z][a-zA-Z.\s,]+?):\s+([A-Z])', raw_title)
    if colon_match:
        name_part = colon_match.group(1).strip()
        words = name_part.split()
        if 2 <= len(words) <= 6 and _looks_like_author_name(name_part):
            return True

    # Pattern: "Author. Title" (Environmental Ethics format)
    dot_match = re.match(r'^([A-Z][a-zA-Z.\s,]+?)\.\s+([A-Z][a-z])', raw_title)
    if dot_match:
        name_part = dot_match.group(1).strip()
        words = name_part.split()
        last_word = words[-1] if words else ''
        if 2 <= len(words) <= 6 and len(last_word) >= 3 and _looks_like_author_name(name_part):
            return True

    # Pattern: "Author, eds. Title" (Environmental Ethics edited volume)
    if re.match(r'^[A-Z].+?,\s*eds?\.\s+[A-Z]', raw_title):
        return True

    # Pattern: "Title. City: Publisher, Year. Pages." (RAE/BEQ format)
    # Detect by presence of page count + publisher/city info
    if re.search(r'\d+\s*pp\b', raw_title, re.IGNORECASE):
        return True

    return False


_BARE_INITIALS = re.compile(r'^[A-Z](?:\.?\s?[A-Z]){0,2}\.?$')


def _dotted(inits):
    return ' '.join(c + '.' for c in inits if c.isalpha())


def fix_surname_initials(first, last):
    """Undo reversed "Surname Initials" bylines (Political Studies Review).

    Sage deposits PSR book authors as "Furedi F" or "Mchangama J and Kosseff J",
    which the parsers store as first="Furedi", last="F". Returns the corrected
    (first, last) in the site convention, initials dotted ("F.", "Furedi"),
    or the input unchanged when it does not have that shape.
    """
    first, last = (first or '').strip(), (last or '').strip()
    if not _BARE_INITIALS.match(last) or re.fullmatch(r'[IVX]+', last):
        return first, last  # "Edwards III", "Benedict XVI"
    parts = [p for p in re.split(r',\s*|\s+and\s+', first) if p]
    if not parts:
        return first, last
    *others, final = parts
    # the last author's surname sits in `first`: one capitalised word, not initials
    if not re.fullmatch(r"[A-ZÀ-Þ][\w'’-]+", final) or _BARE_INITIALS.match(final):
        return first, last
    fixed = []
    for p in others:
        m = re.fullmatch(r"([A-ZÀ-Þ][\w'’ -]+?)\s+([A-Z](?:\.?\s?[A-Z]){0,2}\.?)", p.strip())
        if not m:
            return first, last
        fixed.append(f"{_dotted(m.group(2))} {m.group(1)}")
    fixed.append(_dotted(last))
    new_first = fixed[0] if len(fixed) == 1 else f"{', '.join(fixed[:-1])} and {fixed[-1]}"
    return new_first, final
