"""List conflicting given names for editorial review without editing the catalog.

Run from the repository root with python3 -m scripts.audit_attributions.
The book byline is a comparison point, not an authority. Check both records.
"""
import csv
import sys
from contextlib import closing

import db


def conflicts(conn):
    for row in conn.execute("""
            SELECT r.id, b.slug, r.book_title, r.book_author_last_name,
                   r.book_author_first_name, b.author_first, r.doi
            FROM books b JOIN reviews r USING(book_key)
            WHERE b.review_count > 1 AND b.author_last != ''
              AND r.book_author_first_name != b.author_first
            ORDER BY b.slug, r.id"""):
        source = db.book_words(row[4]).split()
        byline = db.book_words(row[5]).split()
        if not source or not byline or source[0] == byline[0]:
            continue
        if min(len(source[0]), len(byline[0])) == 1 and source[0][0] == byline[0][0]:
            continue  # a compatible initial gives no evidence of a conflict
        yield row


if __name__ == "__main__":
    writer = csv.writer(sys.stdout)
    writer.writerow(["review_id", "book_slug", "title", "surname", "review_given",
                     "book_given", "doi"])
    with closing(db.open_catalog()) as conn:
        writer.writerows(conflicts(conn))
