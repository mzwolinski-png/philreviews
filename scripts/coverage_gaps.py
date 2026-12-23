"""Where the index probably lacks reviews that exist, most important first.

source_health.py notices a live journal going quiet. This looks for the rest:

    drop   a journal we follow now gives far fewer reviews than it used to
    hole   years with nothing, between years with plenty
    missed recent review-like items in Crossref that we neither hold nor refused

Each finding is stored once in coverage_gaps. ``settle()`` records why one is
fine, and it never comes back; the weekly email lists only what is open.
"""
import html
import os
import re
import sqlite3
import statistics
import sys
import time
from contextlib import closing
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db

SCHEMA = """CREATE TABLE IF NOT EXISTS coverage_gaps (
    source TEXT NOT NULL, kind TEXT NOT NULL, span TEXT NOT NULL, missing INTEGER NOT NULL, detail TEXT NOT NULL,
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL, settled TEXT, PRIMARY KEY (source, kind, span))"""


def by_year(conn):
    """{source: {year: entries}}"""
    out = {}
    for source, year, n in conn.execute("""SELECT publication_source, substr(publication_date,1,4), count(*) FROM reviews
            WHERE publication_date GLOB '[12][0-9][0-9][0-9]*' AND publication_source != '' GROUP BY 1, 2"""):
        out.setdefault(source, {})[int(year)] = n
    return out


def holes(years, least=8, around=3):
    """[(first, last, typical, held)]: spells far below the years on both sides."""
    if not years:
        return []
    lo, hi = min(years), max(years)
    get = lambda y: years.get(y, 0)
    out, y = [], lo + around
    while y <= hi - 1:
        before = statistics.median(get(x) for x in range(y - around, y))
        if before < least or get(y) > before * 0.15:
            y += 1
            continue
        end = y
        while end + 1 <= hi and get(end + 1) <= before * 0.15:
            end += 1
        after = [get(x) for x in range(end + 1, end + 1 + around) if x <= hi]
        if len(after) == around and statistics.median(after) >= least:
            typical = min(before, statistics.median(after))
            out.append((y, end, int(typical), sum(get(x) for x in range(y, end + 1))))
        y = end + 1
    return out


def drop(years, today, least=8):
    """(typical, last twelve complete months' year, held) when a year falls to a third of the five before it."""
    year = today.year if today.month > 10 else today.year - 1
    past = [years.get(y, 0) for y in range(year - 5, year)]
    typical = statistics.median(past)
    if typical >= least and years.get(year, 0) <= typical / 3:
        return year, int(typical), years.get(year, 0)


def shared(found, least=12):
    """[(first, last, sources)]: years blank in many journals at once. That is one
    failed import, not many journals pausing."""
    count = {}
    for source, first, last, *_ in found:
        for y in range(first, last + 1):
            count.setdefault(y, set()).add(source)
    out, years = [], sorted(y for y, s in count.items() if len(s) >= least)
    for y in years:
        if out and out[-1][1] == y - 1:
            out[-1] = (out[-1][0], y, out[-1][2] | count[y])
        else:
            out.append((y, y, set(count[y])))
    return out


_LIKELY = re.compile(r"<i>|<em>|\breviews?\b|\bisbn\b|\bpp\.|\bhardback\b|\bpaperback\b|\buniversity press\b|"
                     r"\b(?:edited|translated) by\b|\brezension|\bcompte rendu|\brece[nñ]s", re.I)
_NEVER = re.compile(r"^(?:issue information|correction|erratum|corrigendum|retraction|editorial|preface|introduction|obituar|"
                    r"in memoriam|index|front matter|back matter|contents|books received|contributors|acknowledg|"
                    r"announcement|call for|editor|notes on contrib|list of|referees|reviewers\b|cover|masthead)|"
                    r"\b(?:systematic|scoping|literature|narrative|umbrella|peer|judicial|ethics?) reviews?\b|review board", re.I)


def missed(days=150, least=3):
    """[(source, count, titles)]: short, review-like Crossref items of the last few
    months that we neither hold nor refused. Only journals we scan, and only
    items two weeks old: the weekly run has then had its chance."""
    import requests
    from journals import JOURNALS
    with closing(sqlite3.connect(db.DB_PATH)) as conn:
        known = {r[0] for r in conn.execute("SELECT lower(doi) FROM reviews WHERE doi != ''")}
        known |= {r[0] for r in conn.execute("SELECT lower(doi) FROM excluded_dois")}
        held = {db.book_words(r[0])[:40] for r in conn.execute(
            "SELECT book_title FROM reviews WHERE created_at > date('now', '-400 days')")}
        ceased = {r[0] for r in conn.execute("SELECT source FROM source_status WHERE status = 'ceased'")}
    since, out = (date.today() - timedelta(days=days)).isoformat(), []
    session = requests.Session()
    session.headers["User-Agent"] = "PhilReviews/2.0 (+https://philreviews.org)"
    for name, cfg in sorted(JOURNALS.items()):
        source = html.unescape(name)
        if source in ceased or name in ceased:
            continue
        try:
            resp = session.get("https://api.crossref.org/works", timeout=60, params={
                "filter": f"container-title:{cfg.get('crossref_name', name)},from-pub-date:{since},"
                          f"until-created-date:{(date.today() - timedelta(days=14)).isoformat()}",
                "rows": 300, "select": "DOI,title,page,author"})
            resp.raise_for_status()
            items = resp.json()["message"]["items"]
        except (requests.RequestException, ValueError, KeyError):
            continue
        hits = []
        for i in items:
            title = re.sub(r"\s+", " ", html.unescape((i.get("title") or [""])[0]))
            if i["DOI"].lower() in known or not title or _NEVER.search(re.sub(r"<[^>]+>", "", title).strip()):
                continue
            pages = [int(p) for p in re.findall(r"\d+", i.get("page") or "")[:2]]
            length = pages[1] - pages[0] + 1 if len(pages) == 2 and pages[1] >= pages[0] else None
            plain = re.sub(r"<[^>]+>", "", title)
            whole_italic = re.match(r"^\s*<(i|em)>[^<]+</\1>", title)
            if length and length > 9 or db.book_words(plain)[:40] in held:
                continue
            if whole_italic or (_LIKELY.search(title) and (length or 9) <= 9) or (length and length <= 4 and i.get("author")):
                hits.append(plain.strip()[:90])
        if len(hits) >= least:
            out.append((source, len(hits), hits))
        time.sleep(0.4)
    return sorted(out, key=lambda x: -x[1])


def find(today=None, crossref=True):
    """Every finding as (source, kind, span, missing, detail)."""
    today = today or date.today()
    with closing(sqlite3.connect(db.DB_PATH)) as conn:
        years = by_year(conn)
        followed = {r[0] for r in conn.execute("SELECT source FROM source_status WHERE status = 'active'")}
    found = [(s, *h) for s, y in years.items() for h in holes(y)]
    out, spells = [], shared(found)
    for first, last, sources in spells:
        n = sum(typical * (min(b, last) - max(a, first) + 1) for s, a, b, typical, _ in found
                if s in sources and a <= last and b >= first)
        out.append(("(many journals)", "hole", f"{first}-{last}", n,
                    f"{len(sources)} journals have next to nothing for these years: probably a failed import"))
    for source, first, last, typical, held in found:
        if any(first >= a and last <= b for a, b, _ in spells):
            continue
        out.append((source, "hole", f"{first}-{last}" if last > first else str(first), typical * (last - first + 1) - held,
                    f"about {typical} a year on both sides, {held} held for the whole spell"))
    for source, y in years.items():
        fell = drop(y, today) if source in followed else None
        if fell:
            year, typical, held = fell
            out.append((source, "drop", str(year), typical - held, f"{held} so far, usually about {typical} a year"))
    if crossref:
        for source, n, titles in missed():
            out.append((source, "missed", today.strftime("%Y-%m"), n, "; ".join(titles[:3])))
    return sorted(out, key=lambda x: -x[3])


def record(findings, today=None):
    """Store findings; return the open ones, largest first, new ones marked."""
    day = (today or date.today()).isoformat()
    with closing(sqlite3.connect(db.DB_PATH, timeout=60)) as conn, conn:
        conn.execute(SCHEMA)
        for source, kind, span, missing, detail in findings:
            # A journal settled for one month of missed items stays settled.
            if kind == "missed" and conn.execute("SELECT 1 FROM coverage_gaps WHERE source=? AND kind='missed' "
                                                 "AND settled IS NOT NULL", (source,)).fetchone():
                continue
            conn.execute("""INSERT INTO coverage_gaps (source, kind, span, missing, detail, first_seen, last_seen)
                            VALUES (?,?,?,?,?,?,?) ON CONFLICT(source, kind, span) DO UPDATE SET
                            missing = excluded.missing, detail = excluded.detail, last_seen = excluded.last_seen""",
                         (source, kind, span, missing, detail, day, day))
        return [{"source": s, "kind": k, "span": sp, "missing": m, "detail": d, "new": f == day}
                for s, k, sp, m, d, f in conn.execute("""SELECT source, kind, span, missing, detail, first_seen
                    FROM coverage_gaps WHERE settled IS NULL AND last_seen = ? ORDER BY missing DESC""", (day,))]


def settle(source, kind, span, why):
    """Explain a finding for good: "the journal ran no reviews then"."""
    with closing(sqlite3.connect(db.DB_PATH, timeout=60)) as conn, conn:
        return conn.execute("UPDATE coverage_gaps SET settled=? WHERE source=? AND kind=? AND span=?",
                            (why, source, kind, span)).rowcount


def lines(gaps, limit=10):
    """For the weekly email: what is new, then the largest still open."""
    names = {"hole": "nothing for", "drop": "fell in", "missed": "recent items not picked up,"}
    pick = [g for g in gaps if g["new"]][:limit]
    pick += [g for g in gaps if not g["new"]][:max(0, limit - len(pick))]
    out = [f"LIKELY GAPS IN COVERAGE ({len(gaps)} open, largest first):"] if gaps else []
    for g in pick:
        out.append(f"  {'NEW ' if g['new'] else ''}{g['source']}: {names[g['kind']]} {g['span'].replace('-', ' to ', 1) if g['kind'] == 'hole' else g['span']}"
                   f" (~{g['missing']:,}). {g['detail']}")
    if len(gaps) > len(pick):
        out.append(f"  ...and {len(gaps) - len(pick)} more: python3 scripts/coverage_gaps.py")
    return out


if __name__ == "__main__":
    print("\n".join(lines(record(find(crossref="--crossref" in sys.argv)), limit=60)))
