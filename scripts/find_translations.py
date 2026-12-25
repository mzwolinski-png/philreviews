"""Books we list twice because one entry is a translation of the other.

A model proposes pairs from each author's shelf; library catalogues are then
asked what each translation's original is. A catalogue that names the other
title confirms the pair. Nothing is joined here: hold() puts each new pair in the
review app, and "Apply" there adds it to translations.json.
"""
import collections
import json
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
if __package__:
    from . import build_books
else:
    import build_books

MODEL = "claude-sonnet-5-5"
HEADERS = {"User-Agent": "PhilReviews/2.0 (+https://philreviews.org)"}
PROMPT = """These are books reviewed in philosophy journals, grouped by author surname and first initial (so a group may mix different people). Books marked * are the ones being checked.

Find sets of entries that are the SAME WORK in different languages (an original and its translation, or two translations), where at least one entry in the set is marked *. Titles often change completely in translation; use what you know of the author's bibliography. Do not include: selections or collections whose contents differ, single volumes against multi-volume sets, different books on similar themes, or different people. Same-language entries that are plainly the same book (title variant) may be added to a set only if the set has a translation pair.

For each set give: ids; languages (the language each entry's title is in, two-letter codes, same order as ids); original (the title and language of the original, if you know it); kind: "translation" (complete, one-to-one), "partial" (contents differ, abridged, one volume of several, heavily revised) or "unsure"; confidence high/medium/low; note (a few words).
Reply with JSON only: [{"ids":[..],"languages":[..],"original":"..","kind":"..","confidence":"..","note":".."}]. Empty list if none.

"""
_ENGLISH = set("the of and in to for on an from with by its how why what is at as after between beyond toward towards against about".split())
_FOREIGN = set("""der die das und des dem den ein eine einer zur zum von im für über vom mit
le la les des du et une un l d de dans sur pour au aux en el los las del y una con por para al il lo gli i della delle dei di e per tra che nel
o os as do da dos das em uma um na no ao het een van voor over w z na i o do po ve bir""".split()) - {"i", "as", "no", "do", "over"}


def looks_english(title):
    words = re.findall(r"[^\W\d_]+", (title or "").lower())
    return any(w in _ENGLISH for w in words) and sum(w in _FOREIGN for w in words) < 2


def shelves(focus):
    """[[book, ...]] per author with a book in ``focus`` (edition keys) and titles in more than one language."""
    by_author, blank = collections.defaultdict(dict), collections.defaultdict(dict)
    with closing(db._connect()) as conn:
        rows = conn.execute("""SELECT id, book_title, book_author_first_name, book_author_last_name, substr(publication_date,1,4)
            FROM reviews WHERE book_title <> '' AND book_author_last_name <> '' ORDER BY id""").fetchall()
    for rid, title, first, last, year in rows:
        key = build_books.book_key(title, last)
        surname = (key or "").rpartition("|")[2]
        if not surname:
            continue
        initial = db.book_words(first)[:1]
        shelf = by_author[surname, initial] if initial else blank[surname]
        b = shelf.setdefault(key, dict(key=key, title=db.split_symposium_label(title)[0], first=first or "", last=last,
                                       n=0, years=[year or ""] * 2, review=rid, focus=key in focus))
        b["n"] += 1
        b["review"] = rid
        b["years"] = [min(b["years"][0], year or ""), max(b["years"][1], year or "")]
    # An entry without a first name could be any author of that surname.
    for (surname, _), shelf in by_author.items():
        for key, b in blank.get(surname, {}).items():
            shelf.setdefault(key, b)
    out = []
    for shelf in by_author.values():
        books = list(shelf.values())
        if len(books) > 1 and any(b["focus"] for b in books) and not all(looks_english(b["title"]) for b in books):
            out.append(books)
    return out


def _ask(client, batch):
    text, number = "", {}
    for books in batch:
        text += f"\n## {books[0]['last']}\n"
        for b in books:
            number[len(number) + 1] = b
            text += (f"{len(number)}{'*' if b['focus'] else ''} | {b['first']} {b['last']} | {b['title'][:200]} | "
                     f"reviewed {b['years'][0]}-{b['years'][1]}\n")
    for _ in range(2):
        reply = client.messages.create(model=MODEL, max_tokens=16000, messages=[{"role": "user", "content": PROMPT + text}])
        found = re.search(r"\[.*\]", "".join(p.text for p in reply.content if p.type == "text"), re.S)
        try:
            sets = json.loads(found.group(0))
            break
        except (AttributeError, ValueError):
            sets = None
    if sets is None:
        raise ValueError("unreadable reply")
    for s in sets:
        langs = s.get("languages") or []
        s["books"] = [dict(number[i], language=(langs[n] if n < len(langs) else ""))
                      for n, i in enumerate(s.pop("ids")) if i in number]
    return [s for s in sets if len({b["key"] for b in s["books"]}) > 1 and any(b["focus"] for b in s["books"])]


def propose(groups, workers=4):
    """(sets, failed batches)"""
    import anthropic
    client = anthropic.Anthropic(max_retries=6)
    batches, size = [[]], 0
    for books in sorted(groups, key=len):
        if batches[-1] and size + len(books) > 70:
            batches.append([])
            size = 0
        batches[-1].append(books)
        size += len(books)
    sets, failed = [], []

    def run(batch):
        try:
            return _ask(client, batch)
        except Exception as e:
            if isinstance(e, ValueError) and len(batch) > 1:  # too much to answer at once
                return run(batch[::2]) + run(batch[1::2])
            failed.append(f"{type(e).__name__}: {str(e)[:120]}")
            return []
    with ThreadPoolExecutor(workers) as pool:
        for found in pool.map(run, [b for b in batches if b]):
            sets += found
    return sets, failed


def decided():
    """(edition key -> work number, pairs ruled separate) from translations.json."""
    with open(build_books.TRANSLATIONS, encoding="utf-8") as f:
        listed = json.load(f)
    key = lambda e: build_books.book_key(e["title"], e["author"])
    work = {key(e): n for n, w in enumerate(listed["works"]) for e in w["editions"]}
    apart = {frozenset((key(a), key(b))) for s in listed["separate"] for a in s["editions"] for b in s["editions"]}
    return work, apart


def undecided(sets):
    """The sets that say something translations.json does not already answer."""
    work, apart = decided()
    out, seen = [], set()
    for s in sets:
        keys = sorted({b["key"] for b in s["books"]})
        pairs = [(a, b) for i, a in enumerate(keys) for b in keys[i + 1:]]
        if tuple(keys) not in seen and any(frozenset(p) not in apart and (p[0] not in work or work[p[0]] != work.get(p[1])) for p in pairs):
            seen.add(tuple(keys))
            out.append(s)
    return out


# --- what the libraries say -------------------------------------------------
CATALOGUES = {
    "German National Library": ("https://services.dnb.de/sru/dnb", "1.1", "MARC21-xml", 'tit all "%s" and per="%s"', 4),
    "French National Library": ("https://catalogue.bnf.fr/api/SRU", "1.2", "unimarcxchange", 'bib.title all "%s" and bib.author all "%s"', 1),
    "Library of Congress": ("http://lx2.loc.gov:210/lcdb", "1.1", "marcxml", 'bath.title="%s" and bath.author="%s"', 3),
}
_NOTE = re.compile(r"\b(orig|trad[.u]|transl|übers|einheitssacht)", re.I)
_REWORKED = re.compile("revis|expanded|enlarged|abridge|überarb|erweitert|gekürzt|remani|augment|adapt", re.I)
_tidy = lambda s: re.sub("[\x80-\x9f]", "", s or "").strip()


def _query_words(title):
    head = re.split(r"[:.?!(|]", title.strip("«»\"“” "))[0]
    return [w for w in db.book_words(head if len(head) > 5 else title).split() if len(w) > 1][:6]


def catalogue(name, title, last):
    """[(title held, original title named)] in one library; raises when it does not answer."""
    url, version, schema, query, pause = CATALOGUES[name]
    time.sleep(pause)
    r = requests.get(url, headers=HEADERS, timeout=40, params=dict(
        version=version, operation="searchRetrieve", recordSchema=schema, maximumRecords=20,
        query=query % (" ".join(_query_words(title)), db.book_words(last).split()[-1])))
    r.raise_for_status()
    out = []
    for record in ET.fromstring(r.content).iter():
        fields = [(f.get("tag"), {s.get("code"): _tidy(s.text) for s in f}) for f in record
                  if f.tag.split("}")[-1] == "datafield"] if record.tag.split("}")[-1] == "record" else []
        get = lambda tag, *codes: [" : ".join(filter(None, (s.get(c, "").strip(" :/") for c in codes))) for t, s in fields if t == tag]
        if schema == "unimarcxchange":
            held, orig = get("200", "a", "e"), get("454", "t") + get("500", "a")
            orig += [n for n in get("300", "a") + get("304", "a") if _NOTE.search(n)]
        else:
            held, orig = get("245", "a", "b"), get("240", "a") + get("765", "t")
            orig += [n for n in get("500", "a") + get("246", "i", "a") if _NOTE.search(n)]
        out += [(held[0], o) for o in orig if held and o]
    return out


def _main(title):
    """Significant words of the title proper."""
    return {w for w in db.book_words(re.split(r"[:.?!(]", title)[0] or title).split() if len(w) > 2} - _ENGLISH - _FOREIGN


def names(original, title):
    """Does a catalogue's title or note name this title? A match in its subtitle alone is another book."""
    want, whole = _main(title), set(db.book_words(original).split())
    if not want:
        return False
    enough = lambda got: len(want & got) >= max(1, round(len(want) * .75))
    if _NOTE.search(original):
        return enough(whole) and (len(want) > 1 or len(whole) <= 8)
    proper = _main(original)
    if len(want) == 1:
        return proper == want
    return enough(proper) or (enough(whole) and bool(proper) and proper <= set(db.book_words(title).split()))


def evidence(s, down=None):
    """Look every edition up; sets s['evidence'] and s['confirmed']."""
    down = {} if down is None else down
    s["evidence"], s["reworked"], originals = [], [], {}
    for n, b in enumerate(s["books"]):
        for name in CATALOGUES:
            if down.get(name, 0) >= 5:
                continue
            for attempt in range(2):
                try:
                    found = catalogue(name, b["title"], b["last"])
                    down[name] = 0
                    break
                except (requests.RequestException, ET.ParseError):
                    found = []
                    down[name] = down.get(name, 0) + 1
                    time.sleep(20 * (attempt == 0))
            for held, orig in found:
                if names(held, b["title"]):
                    originals.setdefault(n, []).append(orig)
                    line = f"{name}: “{held[:80]}” translates “{orig[:90]}”"
                    if line not in s["evidence"]:
                        s["evidence"].append(line)
                    if _NOTE.search(orig) and _REWORKED.search(orig) and orig[:200] not in s["reworked"]:
                        s["reworked"].append(orig[:200])
    # Joined by the libraries: one names the other's title, or both name one original.
    near = {n: {n} for n in range(len(s["books"]))}
    for n, origs in originals.items():
        for m, other in enumerate(s["books"]):
            if m != n and (any(names(o, other["title"]) for o in origs)
                           or any(_main(a) and _main(a) == _main(b) for a in origs for b in originals.get(m, []))):
                merged = near[n] | near[m]
                for k in merged:
                    near[k] = merged
    s["confirmed"] = len(near[0]) == len(s["books"])
    return s


def find(focus):
    """New sets for these books, with evidence. Returns (sets, failed batches)."""
    sets, failed = propose(shelves(focus))
    down = {}
    return [evidence(s, down) for s in undecided(sets)], failed


# --- the review app ---------------------------------------------------------
def _edition(b):
    return {"title": b["title"], "author": b["last"], "language": b["language"]}


def proposal(s):
    """What Apply would write to translations.json: English names the page, else the original."""
    original = db.book_words(s.get("original") or "")
    rank = lambda b: (b["language"] != "en", db.book_words(b["title"])[:25] not in original, -b["n"])
    unique = {b["key"]: b for b in sorted(s["books"], key=lambda b: b["n"])}
    return {"editions": [_edition(b) for b in sorted(unique.values(), key=rank)], "original": s.get("original") or "",
            "basis": "confirmed" if s["confirmed"] else "probable", "evidence": "; ".join(s["evidence"][:4])}


def _save(listed):
    path = build_books.TRANSLATIONS
    with open(path + ".new", "w", encoding="utf-8") as f:
        json.dump(listed, f, ensure_ascii=False, indent=1)
        f.write("\n")
    build_books.load_translations(path + ".new")  # refuses a file the rebuild could not use
    os.replace(path + ".new", path)


def _load():
    with open(build_books.TRANSLATIONS, encoding="utf-8") as f:
        return json.load(f)


def join(p):
    """Add an approved proposal, to the work that already holds one of its editions if there is one."""
    listed, key = _load(), lambda e: build_books.book_key(e["title"], e["author"])
    keys = {key(e) for e in p["editions"]}
    old = [w for w in listed["works"] if keys & {key(e) for e in w["editions"]}]
    work = old[0] if old else dict(p, editions=[], decided=time.strftime("%Y-%m-%d"))
    for e in [e for w in old[1:] for e in w["editions"]] + p["editions"]:
        if key(e) not in {key(x) for x in work["editions"]}:
            work["editions"].append(e)
            work["decided"] = time.strftime("%Y-%m-%d")  # the page changes today, and the sitemap says so
    listed["works"] = [w for w in listed["works"] if not any(w is o for o in old[1:])] + ([] if old else [work])
    _save(listed)


def keep_apart(p, reason="Kept apart in the review app"):
    listed = _load()
    listed["separate"].append({"editions": [{k: e[k] for k in ("title", "author")} for e in p["editions"]], "reason": reason})
    _save(listed)


def hold(days=8):
    """Put this week's new pairs in the review app. Returns (number held, failed batches)."""
    with closing(db._connect()) as conn:
        focus = {build_books.book_key(t, l) for t, l in conn.execute(
            "SELECT book_title, book_author_last_name FROM reviews WHERE created_at >= datetime('now', ?)", (f"-{days} days",))} - {None}
        waiting = conn.execute("SELECT review_id, fix FROM review_holds WHERE resolved = 0").fetchall()
    busy = {r for r, _ in waiting}
    asked = {frozenset(build_books.book_key(e["title"], e["author"]) for e in json.loads(f)["translation"]["editions"])
             for _, f in waiting if f and "translation" in json.loads(f)}
    sets, failed = find(focus)
    held = 0
    for s in sets:
        if frozenset(b["key"] for b in s["books"]) in asked:
            continue
        free = [b["review"] for b in s["books"] if b["review"] not in busy]
        # Without a catalogue record, a hesitant guess is not worth a question.
        if not free or not (s["confirmed"] or (s.get("kind") == "translation" and s.get("confidence") == "high")):
            continue
        p = proposal(s)
        db.add_hold(free[0], "Probably one book in different languages. Apply lists the editions on one page; "
                    "Leave as is keeps them apart for good.\n"
                    + ("\n".join(s["evidence"][:4]) if s["evidence"] else "No library record names the original.")
                    + (f"\nNote: {s['note']}" if s.get("note") else ""),
                    "fix" if s["confirmed"] and s.get("kind") == "translation" else "", {"translation": p})
        busy.add(free[0])
        held += 1
    return held, failed


if __name__ == "__main__":
    print(hold(int(sys.argv[1]) if len(sys.argv) > 1 else 8))
