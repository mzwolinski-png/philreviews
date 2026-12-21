"""Stamp each review with the language it is written in (reviews.language).

No source states it: the bulk imports leave the field blank and Crossref puts
one language on a whole journal. So the journal decides. journal_languages.json
gives a journal's language, or a list for one that publishes in several; a
journal not listed there is English. The book's title is evidence only for the
several-language journals, because an English journal reviews German books in
English. Where the title settles nothing the review is 'und' (undetermined).

Only empty rows are filled, so a hand correction stays. After editing the
table, re-run for the journals changed:
    python3 scripts/assign_languages.py --redo "Kant-Studien"
"""
import collections
import json
import math
import os
import re
import sqlite3
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db

TABLE = os.path.join(ROOT, "scripts", "journal_languages.json")

_STOP = {k: set(v.split()) for k, v in {
    "en": "the of and in to an on for from with a its by",
    "de": "der die das und des zur zum eine einer im von über für den dem ein als mit bei",
    "fr": "le la les des du et une dans sur aux chez entre au un pour par est",
    "es": "el los las y del una en para por la un sobre",
    "it": "il della delle di dei nel nella e gli degli per dell la un del",
    "nl": "het een van en voor over de",
    "pt": "o os da do das dos e em uma na no",
}.items()}

# A journal the table doesn't know, whose name isn't English: don't assume.
_FOREIGN_NAME = re.compile(
    r"\b(revue|revista|rivista|zeitschrift|zeitung|jahrbuch|tijdschrift|cahiers|"
    r"cuadernos|cadernos|filosof\w+|filozof\w+|felsefe|études|estudios|estudos|studi|"
    r"für|und|della|di|des)\b", re.I)


def load_table():
    with open(TABLE, encoding="utf-8") as f:
        return json.load(f)


def _words(title):
    return re.findall(r"[^\W\d_]+", (title or "").lower())


def by_function_words(title):
    """Language of a title from its small words, or None on a tie or no evidence."""
    words = _words(title)
    score = {k: sum(w in v for w in words) for k, v in _STOP.items()}
    best = max(score.values())
    top = [k for k, n in score.items() if n == best]
    return top[0] if best and len(top) == 1 else None


def learn_vocabulary(titles):
    """Word counts per language, from the titles whose small words settle it."""
    vocab = collections.defaultdict(collections.Counter)
    for t in titles:
        lang = by_function_words(t)
        if lang:
            vocab[lang].update(w for w in _words(t) if len(w) > 3)
    return vocab


def by_vocabulary(title, vocab, allowed, margin=3.0):
    """Best of ``allowed`` by the title's longer words, if clearly ahead."""
    words = [w for w in _words(title) if len(w) > 3]
    if not words or len(allowed) < 2:
        return None
    score = {}
    for lang in allowed:
        counts = vocab.get(lang, {})
        size = sum(counts.values()) + 20000
        score[lang] = sum(math.log((counts.get(w, 0) + 0.5) / size) for w in words)
    ranked = sorted(score, key=score.get, reverse=True)
    if score[ranked[0]] - score[ranked[1]] < margin:
        return None
    if not any(vocab.get(ranked[0], {}).get(w) for w in words):
        return None
    return ranked[0]


def language_of(source, title, table, vocab=None):
    source = (source or "").strip()
    if not source:
        return "und"
    lang = table.get(source)
    if lang is None:
        return "und" if _FOREIGN_NAME.search(source) else "en"
    if isinstance(lang, str):
        return lang
    guess = by_function_words(title)
    if guess is None and vocab:
        guess = by_vocabulary(title, vocab, [x for x in lang if x in _STOP])
    return guess if guess in lang else "und"


def assign(redo=()):
    """Fill empty languages; returns how many rows were set."""
    table = load_table()
    conn = sqlite3.connect(db.DB_PATH, timeout=60)
    try:
        if "language" not in {r[1] for r in conn.execute("PRAGMA table_info(reviews)")}:
            conn.execute("ALTER TABLE reviews ADD COLUMN language TEXT")
        for source in redo:
            conn.execute("UPDATE reviews SET language = NULL WHERE publication_source = ?", (source,))
        rows = conn.execute("SELECT id, publication_source, book_title FROM reviews "
                            "WHERE COALESCE(language, '') = ''").fetchall()
        vocab = None
        if any(isinstance(table.get((s or "").strip()), list) for _, s, _ in rows):
            vocab = learn_vocabulary(t for (t,) in conn.execute("SELECT book_title FROM reviews"))
        conn.executemany("UPDATE reviews SET language = ? WHERE id = ?",
                         [(language_of(s, t, table, vocab), i) for i, s, t in rows])
        conn.execute("CREATE INDEX IF NOT EXISTS idx_language ON reviews(language)")
        conn.commit()
        return len(rows)
    finally:
        conn.close()


if __name__ == "__main__":
    names = sys.argv[2:] if sys.argv[1:2] == ["--redo"] else ()
    print(f"languages set on {assign(names)} reviews")
