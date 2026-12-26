"""Author credits: which library identities are one person, which conflict, which works are credited.

Contradictions are found before anything is joined. An identity that could belong to either of two
incompatible people is left unjoined, whatever order the evidence arrives in."""
import collections
import re
import unicodedata

NOT_BOOK = re.compile(r"\bSSAA?\w*|a cappella|\bfor (?:mixed )?(?:choir|chorus|orchestra|piano|voice)\b|\bpartitions?\b|\bpartitur\b|"
                      r"vocal score|musical score|\bDVD\b|\bCD\b|CD-ROM|enregistrement|sound recording|videorecording|vidéo|Hörbuch|"
                      r"Tonträger|motion picture", re.I)


def nfc(s):
    return unicodedata.normalize("NFC", s or "")


def born(heading):
    m = re.search(r"\b(1[0-9]{3}|20[0-9]{2})\b(?: [A-Z][a-z]+ \d+)?\s*-", nfc(heading))
    return int(m.group(1)) if m else None


def _bare(s):
    return re.sub(r"(\d{4}-)\d{4}$", r"\1", nfc(s).rstrip(" .,"))   # death dates come and go


def viaf_index(V):
    headings, years = collections.defaultdict(set), {}
    for v in V.values():
        if not v.get("viaf"):
            continue
        for text, sources in v.get("heads", []):
            if "LC" in sources:
                headings[_bare(text)].add(v["viaf"])
            if born(text):
                years.setdefault(v["viaf"], collections.Counter())[born(text)] += len(sources)
    return headings, {k: max(c.items(), key=lambda i: (i[1], -i[0]))[0] for k, c in years.items()}


def role(by_library):
    """{library: {roles}} -> (role, needs a look). Missing information is not contradiction."""
    known = {r for s in by_library.values() for r in s} - {"unclear", None}
    if len(known) == 1 and "other" not in known:
        return known.pop(), False
    return "unclear", bool(known)


def _components(nodes, edges):
    root = {n: n for n in nodes}

    def find(x):
        while root[x] != x:
            x = root[x]
        return x
    for a, b in sorted(edges):
        ra, rb = sorted((find(a), find(b)))
        root[rb] = ra
    return {n: find(n) for n in nodes}


def _on_paths(edges, x, y):
    """Every edge on some simple path from x to y."""
    near = collections.defaultdict(set)
    for a, b in edges:
        near[a].add(b)
        near[b].add(a)
    found = set()

    def walk(n, path):
        if n == y:
            found.update(tuple(sorted(e)) for e in zip(path, path[1:]))
            return
        for m in sorted(near[n]):
            if m not in path:
                walk(m, path + [m])
    walk(x, [x])
    return found


def join(ids, proposed, against, strong):
    """ids -> person. Returns (person of each id, contradictions, ambiguous ids)."""
    contradictions = {e: against(*e) for e in proposed if against(*e)}
    edges, ambiguous = {e for e in proposed if e not in contradictions}, set()
    while True:
        person = _components(ids, edges)
        clash = [(x, y) for x in ids for y in ids if x < y and person[x] == person[y] and against(x, y)]
        if not clash:
            return person, contradictions, ambiguous
        doubtful = set()
        for x, y in clash:
            path = _on_paths(edges, x, y)
            doubtful |= {e for e in path if not strong(*e)} or path
        for a, b in doubtful:
            contradictions[a, b] = "could belong to two people"
        # The identity that could go either way is the one with nothing of its own tying it to one side.
        for n in {n for e in doubtful for n in e}:
            if not any(strong(n, m) for m in ids if m != n) and sum(n in e for e in doubtful) > 1:
                ambiguous.add(n)
        edges -= doubtful


def decide(entries, V):
    """entries: all entries of one author, each {key, lib: {library: {hits: [...]}}}.
    Returns ({work: decision}, {identity: person}, contradictions)."""
    headings, viaf_year = viaf_index(V)

    def viaf(i):
        if i in V:
            return V[i].get("viaf")
        found = headings.get(_bare(i[3:])) if i.startswith("LC|") else None
        return next(iter(found)) if found and len(found) == 1 else None
    on, year = collections.defaultdict(set), {}
    roles = collections.defaultdict(lambda: collections.defaultdict(set))
    for b in entries:
        for library, x in b["lib"].items():
            for h in x["hits"]:
                if not h["id"] or h.get("loose") or NOT_BOOK.search(h["title"] + " " + (h.get("resp") or "")):
                    continue
                on[b["key"]].add(h["id"])
                roles[b["key"], h["id"]][library].add(h["role"])
                y = born(h["heading"]) or viaf_year.get(viaf(h["id"]))
                if y:
                    year[h["id"]] = min(y, year.get(h["id"], y))
    ids = sorted({i for s in on.values() for i in s})

    def against(a, b):
        if a in year and b in year and year[a] != year[b]:
            return f"birth years {year[a]} / {year[b]}"
        if viaf(a) and viaf(b) and viaf(a) != viaf(b):
            return "different VIAF records"

    def strong(a, b):
        return not against(a, b) and bool(viaf(a) and viaf(a) == viaf(b) or a in year and year[a] == year.get(b))
    proposed = {(a, b) for a in ids for b in ids if a < b and (
        viaf(a) and viaf(a) == viaf(b) or any(a in s and b in s for s in on.values()))}
    person, contradictions, ambiguous = join(ids, proposed, against, strong)
    people = {person[i] for i in ids}
    works = {}
    for key, s in on.items():
        clear = s - ambiguous
        who = sorted({person[i] for i in clear or s})
        plain = all(i.startswith("LC|") and not viaf(i) and not re.search(r"\d{4}|\(", i) for i in s)
        status = ("held: the identity could be either of two people" if not clear else
                  "held: libraries disagree on the person" if len(who) > 1 else
                  "held: a bare name, and several people have it" if plain and len(people) > 1 else "credited")
        merged = collections.defaultdict(set)
        for i in clear or s:
            for library, r in roles[key, i].items():
                merged[library] |= r
        r, look = role(merged)
        works[key] = dict(status=status, person=who, libraries=sorted({l for i in s for l in roles[key, i]}), role=r, look_at_role=look)
    return works, person, contradictions
