"""Apply the frozen rules and write one line per work. Usage: count.py CHOSEN RAW OUT"""
import collections
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
from author_pilot import match, rules  # noqa: E402


def results(chosen, folder):
    V, out = match.viaf_records(folder), []
    for a in match.link(chosen, folder):
        decided, person, against = rules.decide(a["entries"], V)
        credited = collections.Counter()
        for w in a["works"]:
            d = decided.get(w["key"])
            if d and d["status"] == "credited":
                credited[d["person"][0]] += w["reviews"]
        for w in a["works"]:
            d = decided.get(w["key"]) or dict(status="withheld: no library ties this book to the person", person=[], libraries=[], role="", look_at_role=False)
            entries = [e for e in a["entries"] if e["key"] == w["key"]]
            out.append(dict(author=a["name"], group=a["group"], traits=a["traits"], signs=a["signs"], spellings=a["spellings"], works_total=a["works_total"],
                            work=w["key"], titles=[e["title"] for e in w["editions"]], author_field=" ".join((w["editions"][0]["first"], w["editions"][0]["field"])).strip(),
                            reviews=w["reviews"], **d, evidence=[dict(library=match.LIBRARIES[l], **h, viaf=(V.get(h["id"]) or {}).get("viaf")) for e in entries
                                                                 for l, x in e["lib"].items() for h in x["hits"]],
                            page_reviews=credited[d["person"][0]] if d["status"] == "credited" else 0, conflicts=[f"{x} / {y}: {why}" for (x, y), why in sorted(against.items())]))
    return out


if __name__ == "__main__":
    rows = results(json.load(open(sys.argv[1])), sys.argv[2])
    json.dump(rows, open(sys.argv[3], "w"), ensure_ascii=False, indent=1)
    if "--quiet" not in sys.argv:
        for g in ("prominent", "ordinary", "risky"):
            print(g, dict(collections.Counter(r["status"] for r in rows if r["group"] == g)))
