"""Who signed a review, going by the printed name alone.

A page gathers one printed name, never a person we have identified. Crediting a
review to the wrong philosopher is much worse than leaving two spellings apart,
so every rule here separates when in doubt:

- "Martha C." and "Martha Craven" Nussbaum share a page: their middle names agree
  as far as they go. Plain "Martha" joins them only on evidence (see group()).
- One clash anywhere under a first and last name ("David L." and "David W."
  Miller) gives every form its own page, plain "David Miller" included.
- Initials are never read as a full first name. "G. E. M. Anscombe" is a name of
  its own; "J. Smith" is too little to go on and gets no page.
- Jr. and Sr., and members of religious orders, stay apart from the plain name.
"""
import re
import unicodedata

_PARTICLES = {"van", "von", "de", "del", "della", "di", "du", "da", "dos", "das", "der", "den", "ten", "ter",
              "la", "le", "zu", "zur", "af", "av", "el", "al", "bin", "ben", "st", "vander", "vande", "d"}
_GENERATION = {"jr": "Jr.", "sr": "Sr.", "ii": "II", "iii": "III", "iv": "IV"}
_ORDERS = {"sj", "op", "osb", "ofm", "ofmcap", "csc", "csb", "ocd", "osa", "ocarm", "osfs", "cssr", "cm", "cp", "msc",
           "ocso", "oesa", "sdb", "smm", "sm", "cssp", "omi", "svd", "fsc", "rsm", "rscj", "ihm", "ocist"}
_DEGREES = {"phd", "md", "dphil", "jd", "ma", "dd", "esq", "professor", "prof", "dr", "rev", "sir", "fr", "sister", "msgr"}
_ORG = re.compile(r"\b(?:weekly|kirkus|reviews?|editors?|staff|journal|magazine|editorial|committee|society|"
                  r"university|press|institute|collective|anonymous|unsigned|unknown|redaktion|r[ée]daction|"
                  r"redacci[oó]n|redazione|association|department|group|times|n/a|various|eds?)\b", re.I)
_AND = re.compile(r"\s*,?\s+(?:and|und|et|y|e|&)\s+|\s*[;&]\s*", re.I)


def fold(text):
    """Letters only, lower case, without accents; hyphens and apostrophes as spaces or nothing."""
    text = unicodedata.normalize("NFKD", text or "")
    text = "".join(c for c in text if not unicodedata.combining(c)).casefold()
    text = re.sub(r"['’‘`´ʼ]", "", text)
    return " ".join(re.sub(r"[^\w]+|_", " ", text).split())


def _bare(token):
    return re.sub(r"[^a-z]", "", fold(token))


class Name:
    """One printed name, taken apart."""
    __slots__ = ("given", "last", "extra", "shown")

    def __init__(self, first, last):
        first = re.sub(r"(?<=\b[^\W\d_])\.(?=[^\W\d_]\b)", ". ", (first or "").strip())
        first = re.sub(r"\.(?=[^\W\d_])", ". ", first).strip(" ,")
        last, extra = (last or "").strip(" ,"), []
        # "James G. Colbert," / "Jr."; "Colbert, Jr."; "White, O.P."; "Parker," / "Ph.D."
        words = last.replace(",", " , ").split()
        while words and (words[-1] == "," or _bare(words[-1]) in _GENERATION.keys() | _ORDERS | _DEGREES
                         and (len(words) > 1 or not _surname_like(words[-1]))):
            w = _bare(words.pop())
            if w and w not in _DEGREES:
                extra.append(w)
        given = first.replace(",", " , ").split()
        while given and (given[-1] == "," or (_bare(given[-1]) in _GENERATION.keys() | _ORDERS and len(given) > 1
                                              and len(_bare(given[-1])) > 1 and "," in given)):
            w = _bare(given.pop())
            if w:
                extra.append(w)
        while given and _bare(given[0]) in _DEGREES and len(given) > 1 and len(_bare(given[0])) > 1:
            given.pop(0)
        last = " ".join(w for w in words if w != ",")
        given = [w for w in given if w != ","]
        if not last and len(given) > 1:
            last = given.pop()
        while len(given) > 1 and given[-1].casefold().strip(".'’") in _PARTICLES and len(given[-1]) > 1:
            last = given.pop() + " " + last
        self.given, self.last = given, last
        self.extra = tuple(sorted(set(extra)))
        self.shown = " ".join([*given, last]).strip()
        if extra:
            self.shown += "".join(", " + (_GENERATION.get(e) or e.upper()) for e in reversed(extra))

    @property
    def parts(self):
        return fold(" ".join(self.given)).split()

    @property
    def usable(self):
        """Enough of a name to gather reviews by: a first name, or two initials."""
        p = self.parts
        return bool(fold(self.last)) and len(fold(self.last).replace(" ", "")) > 1 and bool(p) and (
            len(p[0]) > 1 or len(p) > 1) and not any(ch.isdigit() for ch in self.shown)

    @property
    def family(self):
        """What two forms must share before their middle names are even compared."""
        p = self.parts
        if len(p[0]) == 1:   # initials: only the identical set
            return " ".join(p), fold(self.last), self.extra, "initials"
        return p[0], fold(self.last), self.extra, ""

    @property
    def middle(self):
        p = self.parts
        return () if len(p[0]) == 1 else tuple(p[1:])


def _surname_like(word):
    return bool(re.search(r"[a-z]{3}", word))


def reviewers(first, last):
    """The people named in one row, or [] when the field cannot be read with confidence."""
    first, last = (first or "").strip(), (last or "").strip()
    whole = f"{first} {last}".strip()
    if not last or _ORG.search(whole):
        return []
    pieces = [p for p in _AND.split(first) if p.strip(" ,")] if _AND.search(first) else [first]
    if _AND.search(last):
        return []
    # "Lore Hühn, David" / "Carus". A comma before a suffix is not a second person.
    split = []
    for p in pieces:
        bits = [b.strip() for b in p.split(",") if b.strip()]
        keep = bits[:1]
        for b in bits[1:]:
            if _bare(b) in _GENERATION.keys() | _ORDERS | _DEGREES:
                keep[-1] += ", " + b
            else:
                keep.append(b)
        split += keep
    if len(split) < 2:
        name = Name(first, last)
        return [name] if name.usable else []
    out = []
    for p in split[:-1]:
        words = p.split()
        if len(words) < 2:
            return []
        out.append(Name(" ".join(words[:-1]), words[-1]) if "," not in p else
                   Name(" ".join(p.split(",")[0].split()[:-1]), p.split(",")[0].split()[-1] + "," + p.split(",", 1)[1]))
    out.append(Name(split[-1], last))
    return out if all(n.usable for n in out) else []


def agree(a, b):
    """Do two sets of middle names agree as far as they go? "C" and "Craven" do; "Paul" and "Peter" do not."""
    return all(x == y or (x[0] == y[0] and 1 in (len(x), len(y))) for x, y in zip(a, b))


def differ(a, b):
    """Both spellings have ORCIDs, and none in common."""
    return bool(a[1] and b[1]) and not set(a[1]) & set(b[1])


def connected(a, b):
    if set(a[1]) & set(b[1]) or set(a[2]) & set(b[2]):
        return True
    few, many = sorted((a[0], b[0]), key=len)
    return bool(few) and 2 * sum(j in set(many) for j in few) >= len(few)


def group(names, evidence=None):
    """{Name: page key}, and the families whose forms are kept apart.

    ``evidence`` maps each Name to (journal, ORCID, author id), "" for unknown.
    Two spellings join only when something besides the name connects them: the
    same ORCID or author id, or at least half of the rarer one's reviews in
    journals the other wrote for. One journal in common is not enough for a
    prolific reviewer (Alan White is not Alan R. White).
    """
    families = {}
    for n in names:
        families.setdefault(n.family, {}).setdefault(n.middle, []).append(n)
    out, split = {}, set()
    for family, forms in families.items():
        known = {m: tuple([evidence[n][i] for n in members if evidence and evidence[n][i]] for i in range(3))
                 for m, members in forms.items()}
        pairs = [(a, b) for i, a in enumerate(forms) for b in list(forms)[i + 1:]]
        page = {m: m for m in forms}
        if any(not agree(a, b) or differ(known[a], known[b]) for a, b in pairs):
            split.add(family)
        else:
            for a, b in pairs:
                if connected(known[a], known[b]):
                    old, new = page[b], page[a]
                    page = {m: new if p == old else p for m, p in page.items()}
        for middle, members in forms.items():
            for n in members:
                out[n] = (*family, page[middle])
    return out, split
