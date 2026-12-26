"""Ask three libraries for each work of the drawn authors, and VIAF for the identities. Raw answers are kept."""
import gzip
import hashlib
import json
import os
import sys
import threading
import time

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import db  # noqa: E402
import find_translations as F  # noqa: E402
from author_pilot.sample import EDITIONS  # noqa: E402


def params(library, title, last):
    url, version, schema, query, pause = F.CATALOGUES[library]
    return url, pause, dict(version=version, operation="searchRetrieve", recordSchema=schema, maximumRecords=20,
                            query=query % (" ".join(F._query_words(title)), db.book_words(last).split()[-1]))


def path(folder, library, title, last):
    return os.path.join(folder, library.split()[0], hashlib.sha1(f"{title}|{last}".encode()).hexdigest() + ".xml.gz")


def ask(url, pause, tries=4, **kw):
    for n in range(tries):
        time.sleep(pause if not n else 30 * n)
        try:
            r = requests.get(url, timeout=60, **kw)
            if r.status_code in (200, 404):
                return r
        except requests.RequestException:
            pass
    return None


def wanted(chosen):
    return list(dict.fromkeys((e["title"], a["last"]) for a in chosen for w in a["works"] for e in w["editions"][:EDITIONS] if F._query_words(e["title"])))


def library(name, todo, folder):
    os.makedirs(os.path.join(folder, name.split()[0]), exist_ok=True)
    failed = again = 0

    def fetch(title, last):
        url, pause, q = params(name, title, last)
        r = ask(url, pause, params=q, headers=F.HEADERS)
        return r.content if r is not None and r.status_code == 200 else None

    def save(p, content):
        with gzip.open(p + ".new", "wb") as f:
            f.write(content)
        os.replace(p + ".new", p)
    for n, (title, last) in enumerate(todo, 1):
        p = path(folder, name, title, last)
        if not os.path.exists(p):
            content = fetch(title, last)
            if content is None:
                failed += 1
            else:
                save(p, content)
        if n % 200 == 0:
            print(time.strftime("%H:%M"), name, n, "of", len(todo), flush=True)
    # A library sometimes answers "nothing found" for a book it holds: ask once more wherever there was no answer or an empty one.
    for title, last in todo:
        p = path(folder, name, title, last)
        if os.path.exists(p) and (b"datafield" in gzip.open(p).read() or os.path.exists(p + ".asked")):
            continue
        content = fetch(title, last)
        if content is not None:
            again += b"datafield" in content
            save(p, content)
            open(p + ".asked", "w").close()
    print(time.strftime("%H:%M"), name, "done, failed at first", failed, "found on asking again", again, flush=True)


def viaf(ids, folder):
    os.makedirs(os.path.join(folder, "VIAF"), exist_ok=True)
    for i in ids:
        p = os.path.join(folder, "VIAF", i.replace("|", "_") + ".json.gz")
        if os.path.exists(p):
            continue
        r = ask("https://viaf.org/viaf/sourceID/" + i.replace("|", "%7C"), 1.5, headers=dict(F.HEADERS, Accept="application/json"))
        if r is not None:
            with gzip.open(p, "wb") as f:
                f.write(r.content if r.status_code == 200 else b"{}")


if __name__ == "__main__":
    chosen, folder = json.load(open(sys.argv[1])), sys.argv[2]
    todo = wanted(chosen)
    print(time.strftime("%H:%M"), len(todo), "books to ask about", flush=True)
    jobs = [threading.Thread(target=library, args=(n, todo, folder)) for n in F.CATALOGUES]
    [j.start() for j in jobs]
    [j.join() for j in jobs]
    from author_pilot import match  # noqa: E402
    ids = sorted({h["id"] for a in match.link(chosen, folder) for e in a["entries"] for x in e["lib"].values() for h in x["hits"]
                  if h["id"] and not h["id"].startswith("LC|")})
    print(time.strftime("%H:%M"), len(ids), "identities for VIAF", flush=True)
    viaf(ids, folder)
    print(time.strftime("%H:%M"), "ALL DONE", flush=True)
