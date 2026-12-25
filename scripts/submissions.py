"""Corrections and missing reviews sent in through the site.

Readers' suggestions wait in the subscriptions database on Fly. collect() copies
them to submissions.db on this machine, which never leaves it; the review app
shows each one, and apply() or decline() settles it. Nothing is applied unasked.
"""
import base64
import html
import json
import os
import re
import sqlite3
import subprocess
import sys
from contextlib import closing
from urllib.parse import quote, urlsplit

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import db

PATH = os.path.join(ROOT, "submissions.db")
APP = "philreviews"
KEEP_EMAIL_DAYS = 90
KINDS = {"add": "Missing review", "details": "Wrong details", "link": "Wrong link", "not_review": "Not a review",
         "same_book": "Same book as another entry, or a translation of it", "open_copy": "Free copy", "people": "People mixed up", "other": "Other"}
#: What Apply can change, by kind; the rest can only be flagged or closed.
REVIEW_FIELDS = ("reviewer_first_name", "reviewer_last_name", "publication_date")
BOOK_FIELDS = ("book_title", "book_author_first_name", "book_author_last_name")
ADD_FIELDS = BOOK_FIELDS + ("reviewer_first_name", "reviewer_last_name", "publication_source", "publication_date",
                            "review_link", "doi", "access_type")
_DATE = re.compile(r"[12]\d{3}(-\d{2}(-\d{2})?)?$")


def _connect():
    conn = sqlite3.connect(PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("""CREATE TABLE IF NOT EXISTS submissions (
        id INTEGER PRIMARY KEY, kind TEXT NOT NULL, review_id INTEGER, page TEXT, content TEXT NOT NULL, email TEXT,
        created_at TEXT, decision TEXT, decided_at TEXT, note TEXT)""")
    return conn


# --- from Fly to here ---------------------------------------------------------
# No double quotes: the script travels inside a double-quoted argument.
_FETCH = """import base64,json,sqlite3
c=sqlite3.connect('/data/subscribers.db',timeout=20)
t=c.execute('select 1 from sqlite_master where name=?',('submissions',)).fetchone()
r=c.execute('select id,kind,review_id,book_slug,content,email,created_at from submissions where collected_at is null order by id limit 200').fetchall() if t else []
print('PR-SUBMISSIONS '+base64.b64encode(json.dumps(r).encode()).decode())
"""
_MARK = """import sqlite3
c=sqlite3.connect('/data/subscribers.db',timeout=20)
c.execute('update submissions set collected_at=current_timestamp where id in (%s)')
c.commit()
print('PR-SUBMISSIONS ok')
"""


def _remote(script):
    command = 'python3 -c "' + ";".join(script.strip().splitlines()) + '"'
    result = subprocess.run(["fly", "ssh", "console", "-a", APP, "-C", command], capture_output=True, timeout=90, check=True)
    lines = [x[15:].strip() for x in result.stdout.splitlines() if x.startswith(b"PR-SUBMISSIONS ")]
    if len(lines) != 1:
        raise RuntimeError("Fly did not answer as expected")
    return lines[0]


def collect(remote=_remote, look_up=None):
    """Copy new submissions here, then mark them collected on Fly. Returns how many are new."""
    rows = json.loads(base64.b64decode(remote(_FETCH)))
    new = 0
    with closing(_connect()) as conn:
        for sid, kind, review_id, page, content, email, created in rows:
            if conn.execute("SELECT 1 FROM submissions WHERE id = ?", (sid,)).fetchone():
                continue
            content = json.loads(content)
            if kind == "add":
                content["found"] = (look_up or crossref)(content.get("link", ""))
            with conn:
                conn.execute("INSERT INTO submissions (id, kind, review_id, page, content, email, created_at) VALUES (?,?,?,?,?,?,?)",
                             (sid, kind, review_id, page, json.dumps(content, ensure_ascii=False), email, created))
            new += 1
        with conn:
            conn.execute("UPDATE submissions SET email = '' WHERE decided_at < datetime('now', ?)", (f"-{KEEP_EMAIL_DAYS} days",))
    if rows:
        remote(_MARK % ",".join(str(int(r[0])) for r in rows))
    return new


def doi_of(link):
    m = re.search(r"\b(10\.\d{4,9}/[^\s\"<>?#]+)", link or "")
    return m.group(1).rstrip(".,;)").lower() if m else ""


def crossref(link):
    """What Crossref knows of a DOI, in our columns; {} when it has none."""
    doi = doi_of(link)
    if not doi:
        return {}
    import requests
    from crossref_parsing import parse_review_title
    try:
        r = requests.get("https://api.crossref.org/works/" + quote(doi, safe="/"), timeout=30,
                         headers={"User-Agent": "PhilReviews/2.0 (+https://philreviews.org)"})
        r.raise_for_status()
        m = r.json()["message"]
    except (requests.RequestException, ValueError, KeyError):
        return {"doi": doi}
    first = lambda key: html.unescape((m.get(key) or [""])[0] or "")
    who = (m.get("author") or [{}])[0]
    date = next((m[k]["date-parts"][0] for k in ("published-print", "published", "issued")
                 if (m.get(k) or {}).get("date-parts") and m[k]["date-parts"][0][0]), [])
    raw = first("title")
    try:
        book = parse_review_title(raw, first("subtitle"), m) or {}
    except Exception:   # a parser meant for whole journals meeting an odd title
        book = {}
    return {k: v for k, v in {
        "doi": doi, "published_title": re.sub(r"<[^>]+>", "", raw), "reviewer_first_name": who.get("given"), "reviewer_last_name": who.get("family"),
        "publication_source": first("container-title"), "publication_date": "-".join(f"{int(n):02d}" for n in date),
        "book_title": book.get("book_title") or re.sub(r"<[^>]+>", "", raw),
        "book_author_first_name": book.get("book_author_first"), "book_author_last_name": book.get("book_author_last")}.items() if v}


# --- what the review app shows --------------------------------------------------
def waiting():
    if not os.path.exists(PATH):
        return []
    with closing(_connect()) as conn:
        return [dict(r, content=json.loads(r["content"])) for r in conn.execute(
            "SELECT * FROM submissions WHERE decision IS NULL ORDER BY id")]


def _book(conn, text):
    """The book a reader means by an address here or a title; None unless exactly one fits."""
    m = re.search(r"/book/([a-z0-9-]+)", text or "")
    if m:
        moved = conn.execute("SELECT new_slug FROM book_slug_redirects WHERE old_slug = ?", (m.group(1),)).fetchone()
        rows = conn.execute("SELECT * FROM books WHERE slug = ?", (moved[0] if moved else m.group(1),)).fetchall()
    else:
        words = db.book_words(text)
        rows = conn.execute("SELECT * FROM books WHERE book_key >= ? AND book_key < ? LIMIT 2", (words + "|", words + "}")).fetchall() if words else []
    return dict(rows[0]) if len(rows) == 1 else None


def card(s):
    """One submission as the review app draws it: what is listed now, boxes to edit, whether Apply can act."""
    c, kind = s["content"], s["kind"]
    out = dict(id=s["id"], kind=KINDS.get(kind, kind), created=(s["created_at"] or "")[:10], email=s["email"] or "", now=[],
               boxes=[], comment=c.get("comment", ""), source=c.get("source", ""), page=s["page"] or "", can_apply=False, problem="")
    with closing(db._connect()) as conn:
        conn.row_factory = sqlite3.Row
        row = conn.execute("SELECT * FROM reviews WHERE id = ?", (s["review_id"],)).fetchone() if s["review_id"] else None
        book = _book(conn, s["page"])
        if row:
            out["now"] = [("Book", row["book_title"]), ("Reviewer", f"{row['reviewer_first_name'] or ''} {row['reviewer_last_name'] or ''}".strip()),
                          ("Journal", row["publication_source"]), ("Date", row["publication_date"]), ("Link", row["review_link"])]
        elif s["review_id"]:
            out["problem"] = "That entry is no longer in the index."
            return out
        elif book:
            out["now"] = [("Book", book["title"]), ("Author", f"{book['author_first'] or ''} {book['author_last'] or ''}".strip()),
                          ("Reviews", str(book["review_count"]))]
        if kind == "add":
            found = c.get("found") or {}
            link = c.get("link", "")
            guess = {**found, **{k: v for k, v in c.items() if k in ADD_FIELDS}, "review_link": link, "doi": found.get("doi", ""), "access_type": ""}
            out["boxes"] = [(k, guess.get(k, "")) for k in ADD_FIELDS]
            if found.get("published_title"):
                out["now"] = [("Published as", found["published_title"])]
            elif found:
                out["now"] = [("DOI", "Crossref has no record of it")]
            out["can_apply"] = True
            if conn.execute("SELECT 1 FROM reviews WHERE review_link = ? OR (doi <> '' AND doi = ?)", (link, found.get("doi") or "-")).fetchone():
                out.update(can_apply=False, problem="Already listed.")
        elif kind == "details":
            fields = REVIEW_FIELDS if row else BOOK_FIELDS if book else ()
            current = dict(row) if row else dict(book_title=book["title"], book_author_first_name=book["author_first"],
                                                 book_author_last_name=book["author_last"]) if book else {}
            out["boxes"] = [(k, c.get(k, current.get(k) or "")) for k in fields]
            out["can_apply"] = any(k in c for k in fields)
        elif kind in ("link", "open_copy") and row:
            out["boxes"], out["can_apply"] = [("review_link", c.get("link", ""))], True
        elif kind == "not_review" and row:
            out["can_apply"] = True
        elif kind == "same_book" and book:
            other = _book(conn, c.get("other_book"))
            if other and other["book_key"] != book["book_key"]:
                out["now"].append(("Other entry", f"{other['title']} ({other['review_count']})"))
                out["can_apply"] = True
                if c.get("relation") == "translation":
                    import find_translations
                    guess = lambda b: "en" if find_translations.looks_english(b["title"]) else ""
                    out["boxes"] = [("language_this", guess(book)), ("language_other", c.get("other_language") or guess(other))]
            else:
                out["now"].append(("Other entry", c.get("other_book", "")))
                out["problem"] = "Could not tell which entry is meant."
    return out


# --- settling one -----------------------------------------------------------------
class NotApplied(ValueError):
    """Why a suggestion could not be applied; it stays in the list."""


def _rename(conn, book, new):
    """Give every review of one edition a new title or author, keeping symposium labels."""
    import build_books
    import find_translations
    old = build_books.book_key(book["title"], book["author_last"])
    listed = find_translations._load()
    for edition in (e for w in listed["works"] for e in w["editions"]):
        if build_books.book_key(edition["title"], edition["author"]) == old:
            edition.update(title=new["book_title"], author=new["book_author_last_name"])
            try:
                find_translations._save(listed)
            except ValueError:
                raise NotApplied("both entries are already listed as translations; leave this one to Claude")
            break
    for r in conn.execute("SELECT id, book_title, book_author_last_name FROM reviews WHERE book_key = ?", (book["book_key"],)).fetchall():
        if build_books.book_key(r["book_title"], r["book_author_last_name"]) == old:
            label = db.split_symposium_label(r["book_title"])[1]
            conn.execute("UPDATE reviews SET book_title = ?, book_author_first_name = ?, book_author_last_name = ? WHERE id = ?",
                         (new["book_title"] + (f" [{label}]" if label else ""), new["book_author_first_name"], new["book_author_last_name"], r["id"]))


def _relink(conn, row, link, free=False):
    if not re.match(r"https?://", link):
        raise NotApplied("the link should start with https://")
    if conn.execute("SELECT 1 FROM reviews WHERE review_link = ? AND id <> ?", (link, row["id"])).fetchone():
        raise NotApplied("another entry already has that link")
    doi = row["doi"] or ""
    if not free:
        doi = doi_of(link) if "doi.org/" in link else ""
        if doi and conn.execute("SELECT 1 FROM reviews WHERE doi = ? AND id <> ?", (doi, row["id"])).fetchone():
            raise NotApplied("another entry already has that DOI")
        if row["doi"] and row["doi"] != doi:   # the scrapers would bring the wrong one back
            conn.execute("INSERT OR IGNORE INTO excluded_dois (doi, reason) VALUES (?, 'Replaced after a correction')", (row["doi"],))
    if row["review_link"] and row["review_link"] != link:
        conn.execute("INSERT OR IGNORE INTO excluded_links (review_link, reason) VALUES (?, 'Replaced after a correction')", (row["review_link"],))
    conn.execute("UPDATE reviews SET review_link = ?, doi = ?, access_type = ? WHERE id = ?",
                 (link, doi, "Open" if free else row["access_type"], row["id"]))


def apply(sid, boxes, conn):
    """Make the change, with the boxes as Matt left them. Raises NotApplied when it cannot be made."""
    s = next((x for x in waiting() if x["id"] == sid), None)
    if not s:
        raise NotApplied("already settled")
    kind, c = s["kind"], s["content"]
    v = {k: " ".join(str(boxes.get(k, "")).split()) for k in {*ADD_FIELDS, "language_this", "language_other"}}
    row = conn.execute("SELECT * FROM reviews WHERE id = ?", (s["review_id"],)).fetchone() if s["review_id"] else None
    book = _book(conn, s["page"])
    if v["publication_date"] and not _DATE.match(v["publication_date"]):
        raise NotApplied("write the date as 2024, 2024-05 or 2024-05-31")
    if kind == "add":
        if not (v["book_title"] and v["publication_source"] and v["publication_date"] and re.match(r"https?://", v["review_link"])):
            raise NotApplied("a new review needs a title, a journal, a date and a link")
        if conn.execute("SELECT 1 FROM reviews WHERE review_link = ? OR (doi <> '' AND doi = ?)", (v["review_link"], v["doi"].lower() or "-")).fetchone():
            raise NotApplied("that review is already listed")
        from tier1_filter import exempt
        exempt(conn, v["review_link"], "Sent in by a reader and approved")
        cols = [*ADD_FIELDS, "entry_type", "reviewed"]
        conn.execute(f"INSERT INTO reviews ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})",
                     [*(v[k].lower() if k == "doi" else v[k] for k in ADD_FIELDS), "review", 1])
    elif kind == "details" and row:
        conn.execute(f"UPDATE reviews SET {', '.join(k + ' = ?' for k in REVIEW_FIELDS)} WHERE id = ?", [*(v[k] for k in REVIEW_FIELDS), row["id"]])
    elif kind == "details" and book:
        if not v["book_title"]:
            raise NotApplied("the title is empty")
        _rename(conn, book, v)
    elif kind in ("link", "open_copy") and row:
        _relink(conn, row, v["review_link"], free=kind == "open_copy")
    elif kind == "same_book" and book:
        other = _book(conn, c.get("other_book"))
        if not other or other["book_key"] == book["book_key"]:
            raise NotApplied("could not tell which entry is meant")
        if c.get("relation") == "translation":
            import find_translations
            pair = [(book, v["language_this"]), (other, v["language_other"])]
            if not all(re.fullmatch("[a-z]{2}", code) for _, code in pair):
                raise NotApplied("give both languages as two letters, such as en and de")
            pair.sort(key=lambda p: (p[1] != "en", -p[0]["review_count"]))
            find_translations.join({"editions": [{"title": b["title"], "author": b["author_last"], "language": code} for b, code in pair],
                                    "original": "", "basis": "confirmed", "evidence": "Sent in by a reader and approved"})
        else:
            keep, drop = sorted((book, other), key=lambda b: -b["review_count"])
            _rename(conn, drop, dict(book_title=keep["title"], book_author_first_name=keep["author_first"], book_author_last_name=keep["author_last"]))
    else:
        raise NotApplied("this one has nothing to apply")


def settle(sid, decision, note=""):
    with closing(_connect()) as conn, conn:
        conn.execute("UPDATE submissions SET decision = ?, note = ?, decided_at = CURRENT_TIMESTAMP WHERE id = ? AND decision IS NULL", (decision, note, sid))


def as_text(s):
    """A flagged submission, for review_flags. Leaves the sender's address out."""
    return f"Reader suggestion #{s['id']} ({KINDS.get(s['kind'], s['kind'])}) about {s['page']}: " + json.dumps(s["content"], ensure_ascii=False)


if __name__ == "__main__":
    print(collect(), "new;", len(waiting()), "waiting")
