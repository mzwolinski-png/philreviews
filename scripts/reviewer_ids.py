"""Who OpenAlex and ORCID say wrote each review, as evidence about printed names.

Used by build_people.py only to join or separate spellings; never shown, and
never enough to say that two people of one name are the same.
"""
import os
import re
import sys
import time
from contextlib import closing

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import requests
import db
if __package__:
    from . import people
else:
    import people

SCHEMA = """CREATE TABLE IF NOT EXISTS review_author_ids (
    doi TEXT NOT NULL, name TEXT NOT NULL, orcid TEXT NOT NULL, author TEXT NOT NULL,
    PRIMARY KEY (doi, name, author)) WITHOUT ROWID"""


def rows_for(doi, authorships):
    """An empty name records that the DOI was looked up and had nobody."""
    out = {(doi, people.fold(a[2]), (a[1] or "").rsplit("/", 1)[-1], (a[0] or "").rsplit("/", 1)[-1])
           for a in authorships or () if a[2]}
    return out or {(doi, "", "", "")}


def store(rows):
    with closing(db._connect(timeout=60)) as conn, conn:
        conn.execute(SCHEMA)
        conn.executemany("INSERT OR IGNORE INTO review_author_ids VALUES (?,?,?,?)", rows)


def fill(limit=4000):
    """Look up reviews not asked about yet, newest first. Returns how many were checked."""
    store([])
    with closing(db._connect(timeout=60)) as conn:
        dois = [r[0] for r in conn.execute("""SELECT DISTINCT lower(doi) FROM reviews WHERE doi LIKE '10.%'
            AND coalesce(reviewer_last_name,'') != '' AND lower(doi) NOT IN (SELECT doi FROM review_author_ids)
            ORDER BY id DESC LIMIT ?""", (limit,))]
    dois, checked = [d for d in dois if not set("|,") & set(d)], 0
    for i in range(0, len(dois), 50):
        batch = dois[i:i + 50]
        params = {"filter": "doi:" + "|".join(batch), "per-page": 100, "select": "doi,authorships"}
        if os.environ.get("OPENALEX_API_KEY"):
            params["api_key"] = os.environ["OPENALEX_API_KEY"]
        try:
            resp = requests.get("https://api.openalex.org/works", params=params, timeout=60,
                                headers={"User-Agent": "PhilReviews/2.0 (+https://philreviews.org)"})
            resp.raise_for_status()
            found = {re.sub("^https://doi.org/", "", (w.get("doi") or "").lower()): [
                (a["author"].get("id"), a["author"].get("orcid"), a.get("raw_author_name")) for a in w["authorships"]]
                for w in resp.json()["results"]}
        except (requests.RequestException, ValueError, KeyError) as exc:
            print("reviewer ids: lookup failed", type(exc).__name__)   # never the URL: it carries the key
            break
        store([row for d in batch for row in rows_for(d, found.get(d))])
        checked += len(batch)
        time.sleep(0.2)
    return checked


if __name__ == "__main__":
    print("reviewer ids checked:", fill())
