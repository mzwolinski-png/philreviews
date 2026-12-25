"""Reviews a journal has registered before putting them online.

A DOI for a future issue can lead to a page that does not exist yet. Such a row
waits in `not_yet_online`, out of the site, and comes back as a new review once
its page is up. Only future-dated rows are tested, and only a plain "not found"
counts: sites that refuse scripts are left alone.
"""
import json
import os
import sys
import time
from contextlib import closing

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db

HEADERS = {"User-Agent": "PhilReviews/2.0 (+https://philreviews.org)"}


def missing(link):
    """True: no such page. False: the page is there. None: cannot tell."""
    try:
        with requests.get(link, headers=HEADERS, timeout=30, stream=True) as r:
            return True if r.status_code in (404, 410) else False if r.ok else None
    except requests.RequestException:
        return None


def sweep(pause=1):
    """Bring back what is online now, then set aside what is not. Returns (back, set aside)."""
    with closing(db._connect()) as conn:
        conn.row_factory = db.sqlite3.Row
        with conn:
            conn.execute("CREATE TABLE IF NOT EXISTS not_yet_online (link TEXT PRIMARY KEY, row TEXT NOT NULL, "
                         "since TEXT DEFAULT CURRENT_TIMESTAMP)")
        waiting = {r["link"]: json.loads(r["row"]) for r in conn.execute("SELECT link, row FROM not_yet_online")}
        listed = [dict(r) for r in conn.execute(
            "SELECT * FROM reviews WHERE publication_date > date('now', 'localtime') AND review_link LIKE 'http%'")]
        links = set(waiting) | {r["review_link"] for r in listed}
        state = {}
        for link in sorted(links):
            state[link] = missing(link)
            time.sleep(pause)
        back = aside = 0
        with conn:
            for r in listed:
                if state[r["review_link"]]:
                    conn.execute("INSERT OR IGNORE INTO not_yet_online (link, row) VALUES (?, ?)",
                                 (r["review_link"], json.dumps(r, ensure_ascii=False)))
                    conn.execute("DELETE FROM reviews WHERE id = ?", (r["id"],))
                    aside += r["review_link"] not in waiting
            for link, row in waiting.items():
                if state[link] is not False:
                    continue
                conn.execute("DELETE FROM not_yet_online WHERE link = ?", (link,))
                # The scraper may have found it again, and a reviewer may have turned it down.
                if conn.execute("SELECT 1 FROM reviews WHERE review_link = ? OR (doi <> '' AND doi = ?)", (link, row["doi"])).fetchone() \
                        or conn.execute("SELECT 1 FROM excluded_links WHERE review_link = ?", (link,)).fetchone():
                    continue
                row.pop("created_at", None)  # new to readers today
                conn.execute(f"INSERT INTO reviews ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})", list(row.values()))
                back += 1
    return back, aside


if __name__ == "__main__":
    print("%d back, %d set aside" % sweep())
