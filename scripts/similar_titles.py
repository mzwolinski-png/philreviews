"""New reviews whose book is probably one we already list, under a slightly different title.

"...Somebody Else's Game" and "...Someone Else's Game" make two book pages. Each
suspected pair goes to the review app as a suggested fix; nothing is merged here.
"""
import collections
import difflib
import os
import re
import sys
from contextlib import closing

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
if __package__:
    from . import build_books
else:
    import build_books

_NUMBER = re.compile(r"\b(?:\d+|v\d+|i{1,3}|iv|vi{0,3}|ix|x|first|second|third|volume|vol|band|teil|tome)\b")


def alike(a, b):
    """How close two titles are, or 0 for volumes of one work and titles too short to judge."""
    if min(len(a), len(b)) < 14 or abs(len(a) - len(b)) > 12 or a == b:
        return 0
    if sorted(_NUMBER.findall(a)) != sorted(_NUMBER.findall(b)):
        return 0
    score = difflib.SequenceMatcher(None, a, b, autojunk=False).ratio()
    return score if score >= 0.93 else 0


def find(days=8, limit=15):
    """[(review id, its title, the other title, how many reviews that has)], closest first."""
    shelf = collections.defaultdict(list)
    with closing(db._connect()) as conn:
        for key, title, first, count in conn.execute("SELECT book_key, title, author_first, review_count FROM books"):
            words, _, surname = key.rpartition("|")
            shelf[surname].append((words, title, (first or "?")[:1].lower(), count))
        # A translation has no page of its own, but its title can be misspelt too.
        for key, title, first, count in conn.execute("""
                SELECT e.edition_key, e.title, b.author_first, e.review_count
                FROM editions e JOIN books b USING(book_key) WHERE e.edition_key <> e.book_key"""):
            words, _, surname = key.rpartition("|")
            shelf[surname].append((words, title, (first or "?")[:1].lower(), count))
        work = dict(conn.execute("SELECT edition_key, book_key FROM editions"))
        fresh = conn.execute("""SELECT id, book_title, book_author_first_name, book_author_last_name FROM reviews
            WHERE created_at >= datetime('now', ?) AND id NOT IN (SELECT review_id FROM review_holds)""",
                             (f"-{days} days",)).fetchall()
    out = {}
    for rid, title, first, last in fresh:
        # Its own key: the index is stamped only when the catalog is published.
        key = build_books.book_key(title, last)
        words, _, surname = (key or "").rpartition("|")
        if not surname:
            continue
        here = max((n for w, _, _, n in shelf[surname] if w == words), default=0)
        best = max(((alike(words, w), n, t) for w, t, f, n in shelf[surname]
                    if (key not in work or work.get(f"{w}|{surname}") != work[key]) and n >= here and f == (first or "?")[:1].lower()), default=(0, 0, ""))
        if best[0]:
            out.setdefault(key, (best[0], rid, title, best[2], best[1]))
    return [x[1:] for x in sorted(out.values(), reverse=True)[:limit]]


def hold(days=8):
    found = find(days)
    for rid, title, other, n in found:
        label = db.split_symposium_label(title)[1]
        db.add_hold(rid, f"Possibly the same book as “{other}” ({n} review{'' if n == 1 else 's'}). "
                         "Apply the fix to list them together, or keep.", "fix",
                    {"book_title": other + (f" [{label}]" if label else "")})
    return len(found)


if __name__ == "__main__":
    for row in find(int(sys.argv[1]) if len(sys.argv) > 1 else 8):
        print(*row, sep=" | ")
