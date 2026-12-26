"""Draw the two audits by fixed seed. The works file says nothing about what was decided.
Usage: audit.py RESULTS SNAPSHOT OUTDIR"""
import collections
import csv
import json
import os
import random
import sqlite3
import sys

PAGES = {"ordinary": 15, "risky": 10, "prominent": 5}
WORKS = {"ordinary": 75, "risky": 45, "prominent": 30}


def draw(rows):
    """(authors for whole pages, works). An author is never in both."""
    rng, authors = random.Random(20261226), collections.defaultdict(list)
    for r in rows:
        if r["author"] not in authors[r["group"]]:
            authors[r["group"]].append(r["author"])
    pages = {g: sorted(rng.sample(sorted(authors[g]), n)) for g, n in PAGES.items()}
    taken = {a for v in pages.values() for a in v}
    works = []
    for g, n in WORKS.items():
        pool = sorted((r for r in rows if r["group"] == g and r["author"] not in taken), key=lambda r: (r["author"], r["work"]))
        used = collections.Counter()
        for r in rng.sample(pool, len(pool)):
            if used[r["author"]] < 2 and sum(x["group"] == g for x in works) < n:
                used[r["author"]] += 1
                works.append(r)
    rng.shuffle(works)
    return pages, works


if __name__ == "__main__":
    rows, conn, out = json.load(open(sys.argv[1])), sqlite3.connect(f"file:{sys.argv[2]}?mode=ro", uri=True), sys.argv[3]
    pages, works = draw(rows)
    with open(os.path.join(out, "blind_audit_works.csv"), "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["number", "person", "other names on reviews in our index of this person's books", "book as we have it", "other editions or titles", "author field as we have it",
                    "reviews (journal, date, link)", "YOUR VERDICT: this person's book? (yes / no, another person / not a book / can't tell)",
                    "YOUR VERDICT: role (author / editor / translator / contributor / can't tell)", "missing co-authors", "sources used", "notes"])
        for n, r in enumerate(works, 1):
            rev = conn.execute("SELECT publication_source, substr(publication_date,1,4), review_link FROM reviews WHERE book_key=? ORDER BY publication_date LIMIT 4", (r["work"],)).fetchall()
            w.writerow([n, r["author"], "; ".join(r["spellings"][1:]), r["titles"][0], "; ".join(r["titles"][1:6]), r["author_field"],
                        "\n".join(f"{j}, {d}: {l or 'no link'}" for j, d, l in rev), "", "", "", "", ""])
    json.dump(dict(pages=pages, works=[(n, r["author"], r["work"]) for n, r in enumerate(works, 1)]), open(os.path.join(out, "audit_key.json"), "w"), ensure_ascii=False, indent=1)
    print(len(works), "works;", sum(map(len, pages.values())), "pages")
