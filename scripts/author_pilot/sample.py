"""Draw the 300 authors. Fixed seed; run once on the snapshot, before any lookup."""
import collections
import json
import os
import random
import re
import sqlite3
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import db  # noqa: E402
import people as P  # noqa: E402
from find_translations import looks_english  # noqa: E402

SEED, CAP, EDITIONS = 20261225, 25, 4
SIZE = {"prominent": 50, "ordinary": 150, "risky": 100}
QUOTA = 15
TEST = """G W F Hegel|Aristotle|Martha C. Nussbaum|John Rawls|Thomas Nagel|Alasdair MacIntyre|Giorgio Agamben|Robert Audi|Jürgen Habermas|John Gray|
Simone Pollo|Gustavo Leyva|Carol Atack|Janet Harbord|David Svoboda|Saladin Ambar|Otto Finger|Trevor Ling|Gemma Muñoz-Alonso|Deborah A. Redman|
David Miller|Michael Smith|Robert Brown|Thomas Williams|David Owen|John Campbell|Mark Johnson|Paul Edwards|Anna-Teresa Tymieniecka|James Ward"""
EDITED = re.compile(r"\b(companion|handbook|essays (?:on|in|for)|anthology|reader|festschrift|critical guide|perspectives|encyclopa?edia)\b", re.I)
# Surnames romanised from Chinese, Japanese, Korean, Russian, Greek, Arabic, Hebrew or Indian scripts, by common endings and forms.
SCRIPT = re.compile(r"(?:sky|skii|skij|enko|chev|shev|ov|ev|poulos|akis|idis|iadis|wala|murthy|swamy|moto|mura|yama|kawa|zaki|tani)$"
                    r"|^(?:al|ibn|abu|wang|zhang|chen|chan|liu|huang|zhao|wu|xu|zhu|lin|lau|cheng|tang|ni|jiang|yang|tu|kim|park|lee|choi|cho|yi|"
                    r"singh|sharma|gupta|chakrabarti|chakraborty|bhattacharyya|ganeri|mohanty|matilal|nishida|suzuki|tanabe|ueda|khan|rahman|hassan|hussein)\b", re.I)


def names(conn):
    who = collections.defaultdict(lambda: dict(works=collections.defaultdict(lambda: dict(editions={}, reviews=0, co=False)),
                                              reviews=0, years=[], shown=collections.Counter()))
    memo = {}
    for f, l, title, key, ek, date, kind, group in conn.execute(
            """SELECT book_author_first_name, book_author_last_name, book_title, book_key, edition_key, substr(publication_date,1,4),
               entry_type, symposium_group FROM reviews WHERE coalesce(book_author_last_name,'')<>'' AND book_key IS NOT NULL ORDER BY id"""):
        if (f, l) not in memo:
            memo[f, l] = P.reviewers(f, l)
        people = memo[f, l]
        for x in people:
            a = who[P.fold(x.shown)]
            a["shown"][x.shown] += 1
            a["last"] = x.last
            w = a["works"][key]
            w["co"] |= len(people) > 1
            title_ = db.split_symposium_label(title)[0]
            e = w["editions"].setdefault(ek or key, dict(title=title_, field=l, first=f or "", reviews=0))
            if kind == "review" and not group:
                w["reviews"] += 1
                e["reviews"] += 1
                a["reviews"] += 1
                if (date or "").isdigit():
                    a["years"].append(int(date))
    return who


def spellings(who):
    """Names joined by a shared book with compatible first names: {name: other spellings}."""
    on, out = collections.defaultdict(set), collections.defaultdict(set)
    for n, a in who.items():
        for k in a["works"]:
            on[k].add(n)
    for s in on.values():
        for a in s:
            for b in s:
                if a < b and a.split()[-1] == b.split()[-1]:
                    x, y = a.split()[:-1], b.split()[:-1]
                    if x and y and all(p == q or 1 in (len(p), len(q)) and p[0] == q[0] for p, q in zip(x, y)):
                        out[a].add(b)
                        out[b].add(a)
    return out


def signs(n, who, family, common):
    a, out = who[n], []
    w = n.split()
    if len(w) > 1:
        middles = {x.split()[1] for x in family[w[0], w[-1]] if len(x.split()) > 2}
        if any(p[0] != q[0] for p in middles for q in middles):
            out.append("conflicting middle names")
        if common[0][w[0]] >= 150 and common[1][w[-1]] >= 25:
            out.append("common first name and surname")
    if a["years"] and max(a["years"]) - min(a["years"]) > 50:
        out.append("reviews over more than 50 years")
    if sum(bool(EDITED.search(next(iter(x["editions"].values()))["title"])) for x in a["works"].values()) >= 3:
        out.append("many edited books")
    return out


def draw(conn):
    who = names(conn)
    others = spellings(who)
    family, first, surname = collections.defaultdict(set), collections.Counter(), collections.Counter()
    for n in who:
        w = n.split()
        if len(w) > 1:
            family[w[0], w[-1]].add(n)
            first[w[0]] += 1
            surname[w[-1]] += 1
    tested = {P.fold(x) for x in TEST.replace("\n", "").split("|")} | {"aristoteles", "aristote", "aristotele"}
    pool = sorted(n for n, a in who.items() if a["reviews"] >= 3 and n not in tested and len(n.split()) > 1)
    ranked = sorted(pool, key=lambda n: (-who[n]["reviews"], n))
    # Each name belongs to exactly one group: prominent first, then risky, then ordinary.
    group = {n: "prominent" for n in ranked[:500]}
    risk = {n: signs(n, who, family, (first, surname)) for n in pool}
    for n in pool:
        group.setdefault(n, "risky" if risk[n] else "ordinary")

    def traits(n):
        a = who[n]
        t = [next(iter(w["editions"].values()))["title"] for w in a["works"].values()]
        return [k for k, yes in {"one book": len(t) == 1, "mostly not in English": sum(not looks_english(x) for x in t) * 2 > len(t),
                "non-Latin script name": bool(SCRIPT.search(a["last"])), "mostly co-authored": sum(w["co"] for w in a["works"].values()) * 2 > len(t),
                "recent": bool(a["years"]) and min(a["years"]) >= 2023, "several spellings": bool(others[n])}.items() if yes]
    rng, chosen = random.Random(SEED), []
    for g, size in SIZE.items():
        members = [n for n in pool if group[n] == g]
        order = rng.sample(members, len(members))
        picked = []
        if g == "ordinary":
            have = collections.Counter()
            for t in ("one book", "mostly not in English", "non-Latin script name", "mostly co-authored", "recent", "several spellings"):
                for n in order:
                    if have[t] >= QUOTA:
                        break
                    if n not in picked and t in traits(n):
                        picked.append(n)
                        have.update(traits(n))
        picked += [n for n in order if n not in picked][:size - len(picked)]
        for n in picked:
            a = who[n]
            forms = [n] + sorted(others[n])
            works = {}
            for f in forms:
                for k, w in who[f]["works"].items():
                    x = works.setdefault(k, dict(key=k, reviews=0, editions={}))
                    for ek, e in w["editions"].items():
                        x["editions"].setdefault(ek, e)
            for x in works.values():
                x["reviews"] = sum(e["reviews"] for e in x["editions"].values())
            keys = sorted(works)
            kept = sorted(rng.sample(keys, CAP)) if len(keys) > CAP else keys
            chosen.append(dict(name=a["shown"].most_common(1)[0][0], last=a["last"], group=g, traits=traits(n), signs=risk[n], reviews=a["reviews"],
                               spellings=[who[f]["shown"].most_common(1)[0][0] for f in forms], works_total=len(keys),
                               works=[dict(works[k], editions=[dict(e, key=ek) for ek, e in sorted(works[k]["editions"].items(), key=lambda i: (-i[1]["reviews"], i[0]))]) for k in kept]))
    sizes = collections.Counter(group.values())
    return chosen, sizes


if __name__ == "__main__":
    snapshot, out = sys.argv[1:3]
    chosen, sizes = draw(sqlite3.connect(f"file:{snapshot}?mode=ro", uri=True))
    json.dump(chosen, open(out, "w"), ensure_ascii=False, indent=1)
    print("pools", dict(sizes))
    for g in SIZE:
        c = [a for a in chosen if a["group"] == g]
        print(g, len(c), "works", sum(len(a["works"]) for a in c), "lookups", sum(min(EDITIONS, len(w["editions"])) for a in c for w in a["works"]),
              dict(collections.Counter(t for a in c for t in a["traits"])), dict(collections.Counter(t for a in c for t in a["signs"])))
