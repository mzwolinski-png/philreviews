"""Which library records are for our book and our person, and what they call that person."""
import collections
import gzip
import json
import os
import re
import sys
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import find_translations as F  # noqa: E402
import people as P  # noqa: E402
from author_pilot import lookup, rules  # noqa: E402
from author_pilot.sample import EDITIONS  # noqa: E402

SMALL = F._ENGLISH | F._FOREIGN
LIBRARIES = {"German": "German National Library", "French": "French National Library", "Library": "Library of Congress"}


def records(xml, uni):
    out = []
    for rec in ET.fromstring(xml).iter():
        if rec.tag.split("}")[-1] != "record":
            continue
        fields = [(f.get("tag"), [(s.get("code"), F._tidy(s.text)) for s in f]) for f in rec if f.tag.split("}")[-1] == "datafield"]
        if not fields:
            continue
        leader = next((x.text or "" for x in rec if x.tag.split("}")[-1] == "leader"), "").ljust(8)

        def g(tag, codes):
            return [" : ".join(v for c, v in s if c in codes) for t, s in fields if t == tag]
        who = [dict(tag=t, sub=s) for t, s in fields if t in (("700", "701", "702") if uni else ("100", "700"))]
        out.append(dict(title=((g("200", "ae") if uni else g("245", "ab")) or [""])[0], resp=((g("200", "fg") if uni else g("245", "c")) or [""])[0],
                        date=((g("210", "d") + g("214", "d") if uni else g("260", "c") + g("264", "c")) or [""])[0], who=who,
                        # position 6: a text, t manuscript text, m electronic. Position 7: a, b are parts of a volume (articles).
                        book=leader[6] in "atm #" and leader[7] not in "ab"))
    return out


def _main(t):
    t = re.sub(r"\[[^\]]*\]", "", t)
    return [w for w in P.fold(re.split(r"\s*[:.?!;(/]\s", t + " ")[0]).split() if w not in SMALL or len(P.fold(t).split()) < 3]


def _whole(t):
    return [w for w in P.fold(re.sub(r"\[[^\]]*\]|\([^)]*\)", "", t)).split() if w not in SMALL]


def same_title(ours, theirs, names):
    own = {w for n in names for w in P.fold(n).split()}
    own |= {P.fold(n).split()[-1] + "s" for n in names}
    a, b, A, B = _main(ours), _main(theirs), _whole(ours), _whole(theirs)
    if set(a) <= own:
        a = [w for w in A if w not in own]
    if set(b) <= own:
        b = [w for w in B if w not in own]
    if not a or not b:
        return False
    if len(a) == 1 and a == b and A != a and not (set(A) - set(a)) & set(B):
        return A == B
    if a == b or A == B:
        sa, sb = set(A) - set(a), set(B) - set(b)
        return not (sa and sb and not sa & sb)
    k = min(len(A), len(B))
    return k >= 3 and A[:k] == B[:k]


def same_person(who, names, last):
    s = {}
    for c, v in who["sub"]:
        s.setdefault(c, v)
    a = s.get("a", "")
    sur, first = (a.split(",", 1) + [""])[:2] if "," in a else (a, s.get("b", ""))
    sur, first, L = P.fold(sur).split(), P.fold(first).split(), P.fold(last).split()
    for n in names:
        want = P.fold(n).split()
        if len(want) > 1 and sorted(sur + first) == sorted(want):   # family name first, as in Chinese
            return True
        given = want[:-len(L)] if want[-len(L):] == L else want[:-1]
        plain = [w for w in L if w not in P._PARTICLES] or L
        if not (sur[-len(plain):] == plain or sur[:len(plain)] == plain):
            continue
        if not first or not given or first[0] == given[0] or 1 in (len(first[0]), len(given[0])) and first[0][0] == given[0][0]:
            return True
    return False


def identity(lib, who):
    s = collections.defaultdict(list)
    for c, v in who["sub"]:
        s[c].append(v)
    one = lambda c: (s[c] or [""])[0]
    if lib == "French":
        return "BNF|" + one("3") if s["3"] else None, f"{one('a')}, {one('b')} {one('f')}".strip()
    if lib == "German":
        g = [x.split(")")[1] for x in s["0"] if x.startswith("(DE-588)")]
        return "DNB|" + g[0] if g else None, f"{one('a')} {one('d')}".strip()
    h = rules.nfc(" ".join(x for c in "abqcd" for x in s[c][:1]).rstrip(" ,."))
    return ("LC|" + h if h else None), h


def role(lib, who, rec):
    s = collections.defaultdict(list)
    for c, v in who["sub"]:
        s[c].append(v)
    codes, resp = " ".join(s["4"] + s["e"]).lower(), P.fold(rec["resp"])
    if lib == "French":
        for c, r in (("070", "author"), ("340", "editor"), ("651", "editor"), ("730", "translator")):
            if c in codes:
                return r
        return "other" if codes else "unclear"
    for c, r in (("aut", "author"), ("edt", "editor"), ("hrsg", "editor"), ("herausgeber", "editor"), ("editor", "editor"), ("trl", "translator"),
                 ("übersetz", "translator"), ("translator", "translator"), ("verfasser", "author"), ("author", "author")):
        if c in codes:
            return r
    if lib == "Library":
        name = (s["a"] or [""])[0]
        sur, first = P.fold(name.split(",")[0]), P.fold(name.split(",")[-1]).split()[:1]
        m = re.search(r"\b(edited|ed|editors?|herausgegeben|hrsg|a cura|selected|edition de|edicion)\b(.*)", resp)
        if m and sur and sur in m.group(2):
            return "editor"
        if sur and re.search(r"transl[a-z]*( .*)? by .*" + re.escape(sur), resp):
            return "translator"
        if who["tag"] == "100":
            return "author"
        if resp.startswith("by") or resp.split()[:1] == first:
            return "author"
    return "unclear"


def link(chosen, folder):
    """chosen authors, each with entries [{key, lib}] ready for rules.decide()."""
    cache = {}
    for a in chosen:
        a["entries"] = []
        for w in a["works"]:
            for e in w["editions"][:EDITIONS]:
                entry = dict(key=w["key"], title=e["title"], reviews=e["reviews"], lib={})
                for short, name in LIBRARIES.items():
                    p = lookup.path(folder, name, e["title"], a["last"])
                    if p not in cache:
                        try:
                            cache[p] = records(gzip.open(p).read(), short == "French")
                        except (OSError, ET.ParseError):
                            cache[p] = None
                    hits, recs = [], cache[p]
                    for r in recs or []:
                        if not r["book"] or not same_title(e["title"], r["title"], a["spellings"]):
                            continue
                        for x in r["who"]:
                            if same_person(x, a["spellings"], a["last"]):
                                i, h = identity(short, x)
                                hits.append(dict(id=i, heading=h, role=role(short, x, r), title=r["title"][:160], date=r["date"], resp=r["resp"][:140],
                                                 everyone=[identity(short, y)[1] for y in r["who"]][:6]))
                    entry["lib"][short] = dict(answered=recs is not None, records=len(recs or []), hits=hits)
                a["entries"].append(entry)
    return chosen


def viaf_records(folder):
    V, d = {}, os.path.join(folder, "VIAF")
    for f in sorted(os.listdir(d)) if os.path.isdir(d) else []:
        j = json.loads(gzip.open(os.path.join(d, f)).read() or b"{}")
        if not j:
            V[f[:-8].replace("_", "|", 1)] = {}
            continue
        root = next(iter(j))
        pre, c = root.split(":")[0] + ":", j[root]
        many = lambda x: x if isinstance(x, list) else [x]
        heads = [(m.get(pre + "text"), many(m.get(pre + "sources", {}).get(pre + "s", []))) for m in many((c.get(pre + "mainHeadings") or {}).get(pre + "data", []))]
        V[f[:-8].replace("_", "|", 1)] = dict(viaf=str(c.get(pre + "viafID")), heads=heads)
    return V
