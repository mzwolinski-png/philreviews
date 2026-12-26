"""The reviewer index behind /reviewer pages. Rebuilt with the book index before every publication.

people          one row per page
person_names    every printed form, its permanent address, and the page it leads to
person_reviews  which rows a page gathers, and in what role
people_decisions  Matt's rulings, which no rebuild undoes:
    same      name | other name     two printed names, one reviewer
    apart     review id | label     this review is by a different person of that name
    hide      name                  no page, no sitemap entry; the reviews stay in the index
    shown     name | preferred      heading to use
"""
import collections
import os
import re
import sqlite3
import sys
from contextlib import closing

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
if __package__:
    from . import people, reviewer_ids
else:
    import people
    import reviewer_ids

MIN_REVIEWS = 2
GAP = 50   # years of silence after which one name is taken to be two people

_SCHEMA = """
CREATE TABLE IF NOT EXISTS people_decisions (
    id INTEGER PRIMARY KEY, kind TEXT NOT NULL CHECK (kind IN ('same','apart','hide','shown')),
    name TEXT NOT NULL, value TEXT NOT NULL DEFAULT '', note TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS person_slugs (form TEXT PRIMARY KEY, slug TEXT NOT NULL UNIQUE);
DROP TABLE IF EXISTS people;
CREATE TABLE people (
    slug TEXT PRIMARY KEY, name TEXT NOT NULL, reviews INTEGER NOT NULL, contributions INTEGER NOT NULL,
    own INTEGER NOT NULL, first_year TEXT, last_year TEXT, shared INTEGER NOT NULL DEFAULT 0);
DROP TABLE IF EXISTS person_names;
CREATE TABLE person_names (
    slug TEXT PRIMARY KEY, page TEXT NOT NULL, shown TEXT NOT NULL, used INTEGER NOT NULL,
    given TEXT NOT NULL, surname TEXT NOT NULL);
CREATE INDEX idx_person_names_page ON person_names(page);
CREATE INDEX idx_person_names_surname ON person_names(surname);
DROP TABLE IF EXISTS person_reviews;
CREATE TABLE person_reviews (
    page TEXT NOT NULL, review_id INTEGER NOT NULL, position INTEGER NOT NULL, shown TEXT NOT NULL,
    own INTEGER NOT NULL, PRIMARY KEY (page, review_id));
CREATE INDEX idx_person_reviews_review ON person_reviews(review_id);
"""


def own_piece(row, name):
    """A précis or a reply to critics, signed by an author of the book.

    A reply can have a second signature: David Gordon co-wrote the reply about
    Wanjiru Njoya's book, which is hers alone. So the surname must be among the
    book's authors, spaces aside ("Bon Jour"), unless no author is recorded.
    """
    if not db.split_symposium_label(row["book_title"])[1].startswith(("Pr", "Author")):
        return False
    authors = people.fold(f'{row["book_author_first_name"] or ""} {row["book_author_last_name"] or ""}').replace(" ", "")
    return not authors or people.fold(name.last).replace(" ", "") in authors


def _form(name, label=""):
    return "|".join((" ".join(name.parts), people.fold(name.last), ",".join(name.extra), label))


def _slug(shown, taken):
    base = re.sub(r"\s+", "-", people.fold(shown))[:80].strip("-")
    slug, n = base, 2
    while slug in taken:
        slug, n = f"{base}-{n}", n + 1
    taken.add(slug)
    return slug


def _parse(printed):
    """A name as Matt would type it in a decision."""
    head, _, tail = printed.partition(",")
    words = head.split()
    return people.Name(" ".join(words[:-1]), words[-1] + ("," + tail if tail else "")) if len(words) > 1 else None


def rebuild(conn=None):
    if conn is None:
        with closing(db._connect(timeout=60)) as conn, conn:
            return rebuild(conn)
    conn.row_factory = sqlite3.Row
    for statement in _SCHEMA.split(";"):
        if statement.strip():
            conn.execute(statement)
    decisions = collections.defaultdict(list)
    for kind, name, value in conn.execute("SELECT kind, name, value FROM people_decisions ORDER BY id"):
        decisions[kind].append((name, value))
    apart = {int(rid): label for rid, label in decisions["apart"]}

    entries = []   # (Name, label, row, position)
    for row in conn.execute("""SELECT id, reviewer_first_name, reviewer_last_name, book_title, entry_type,
                                      book_author_first_name, book_author_last_name,
                                      symposium_group, publication_date, publication_source,
                                      lower(doi) AS doi FROM reviews
                               WHERE coalesce(reviewer_last_name, '') != ''"""):
        for i, name in enumerate(people.reviewers(row["reviewer_first_name"], row["reviewer_last_name"])):
            entries.append((name, apart.get(row["id"], ""), row, i))

    # What connects or separates two spellings, besides the spelling
    conn.execute(reviewer_ids.SCHEMA)
    listed = collections.defaultdict(list)
    for doi, printed, orcid, author in conn.execute("SELECT * FROM review_author_ids WHERE name != ''"):
        listed[doi].append((printed.split(), orcid, author))
    evidence, orcids = {}, {}
    for name, _, row, _ in entries:
        first, surname = name.parts[0][0], people.fold(name.last).split()[-1]
        who = [a for a in listed.get(row["doi"], ()) if a[0][-1] == surname and a[0][0][0] == first]
        orcid, author = who[0][1:] if len(who) == 1 else ("", "")
        evidence[name] = (row["publication_source"], orcid, author)
        if orcid:
            orcids[name] = orcid

    keys, split = people.group([e[0] for e in entries], evidence)

    def year(row):
        y = (row["publication_date"] or "")[:4]
        return int(y) if y.isdigit() and y > "1" else None

    # Reviews in 1912 and then in 1972 are two people of one name.
    by_key = collections.defaultdict(list)
    for e in entries:
        by_key[(*keys[e[0]], e[1])].append(e)
    entries, page_of = [], {}
    for key, members in by_key.items():
        years = sorted({year(e[2]) for e in members} - {None})
        cuts = [a for a, b in zip(years, years[1:]) if b - a >= GAP] if not key[-1] else []
        for name, label, row, i in members:
            y = year(row)
            end = next((c for c in cuts if y and y <= c), None)
            if end:
                label = f"to {end}"
            entries.append((name, label, row, i))
            page_of[_form(name, label)] = (*key[:-1], label)
        if cuts:
            split.add(key[:4])
    for a, b in decisions["same"]:
        a, b = (_form(n) if n else None for n in (_parse(a), _parse(b)))
        if a in page_of and b in page_of:
            old, new = page_of[b], page_of[a]
            page_of = {f: new if k == old else k for f, k in page_of.items()}

    pages = collections.defaultdict(list)
    for e in entries:
        pages[page_of[_form(e[0], e[1])]].append(e)
    hidden = {page_of.get(_form(n)) for n in (_parse(x) for x, _ in decisions["hide"]) if n}
    preferred = {page_of.get(_form(n)): v for n, v in ((_parse(x), v) for x, v in decisions["shown"]) if n}

    slugs = dict(conn.execute("SELECT form, slug FROM person_slugs"))
    taken, fresh = set(slugs.values()), []
    people_rows, name_rows, review_rows = [], [], []
    for key, members in sorted(pages.items(), key=lambda p: (-len(p[1]), str(p[0]))):
        others = [e for e in members if not own_piece(e[2], e[0])]
        if key in hidden or len({e[2]["id"] for e in others}) < MIN_REVIEWS:
            continue
        forms = collections.defaultdict(collections.Counter)
        for name, label, _, _ in members:
            forms[_form(name, label)][name.shown + (f" ({label})" if label else "")] += 1
        ranked = sorted(forms, key=lambda f: (-sum(forms[f].values()), f))
        for f in ranked:
            if f not in slugs:
                slugs[f] = _slug(forms[f].most_common(1)[0][0], taken)
                fresh.append((f, slugs[f]))
        page = slugs[ranked[0]]
        for f in ranked:
            name_rows.append((slugs[f], page, forms[f].most_common(1)[0][0], sum(forms[f].values()), *f.split("|")[:2]))
        years = sorted(y for y in ((e[2]["publication_date"] or "")[:4] for e in others) if y > "1")
        commentary = sum(e[2]["entry_type"] == "symposium" for e in others)
        people_rows.append((page, preferred.get(key) or forms[ranked[0]].most_common(1)[0][0], len(others) - commentary,
                            commentary, len(members) - len(others), years[0] if years else "", years[-1] if years else "",
                            int(key[:4] in split or bool(key[-1]) or len({orcids[e[0]] for e in members if e[0] in orcids}) > 1)))
        seen = set()
        for name, _, row, i in members:
            if row["id"] not in seen:
                seen.add(row["id"])
                review_rows.append((page, row["id"], i, name.shown, int(own_piece(row, name))))
    conn.executemany("INSERT INTO person_slugs VALUES (?,?)", fresh)
    conn.executemany("INSERT INTO people VALUES (?,?,?,?,?,?,?,?)", people_rows)
    conn.executemany("INSERT INTO person_names VALUES (?,?,?,?,?,?)", name_rows)
    conn.executemany("INSERT INTO person_reviews VALUES (?,?,?,?,?)", review_rows)
    return {"reviewer_pages": len(people_rows), "names": len(name_rows), "reviews_on_pages": len(review_rows)}


if __name__ == "__main__":
    print(rebuild())
