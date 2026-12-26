import os
import random
import subprocess
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from author_pilot import rules  # noqa: E402


def entry(key, *hits):
    lib = {}
    for library, ident, heading, role in hits:
        lib.setdefault(library, {"hits": []})["hits"].append(dict(id=ident, heading=heading, role=role, title=key, resp=""))
    return dict(key=key, lib=lib)


OLD = ("French", "BNF|1", "Smith, Alex 1940-....", "author")
YOUNG = ("French", "BNF|2", "Smith, Alex 1970-....", "author")
PLAIN = ("Library", "LC|Smith, Alex", "Smith, Alex", "author")


class Identities(unittest.TestCase):
    def test_an_identity_that_fits_two_people_joins_neither(self):
        books = [entry("a", OLD, PLAIN), entry("b", YOUNG, PLAIN), entry("c", PLAIN)]
        for n in range(20):
            random.Random(n).shuffle(books)
            works, person, _ = rules.decide(books, {})
            self.assertEqual(len(set(person.values())), 3)
            self.assertEqual((works["a"]["status"], works["a"]["person"]), ("credited", ["BNF|1"]))
            self.assertEqual((works["b"]["status"], works["b"]["person"]), ("credited", ["BNF|2"]))
            self.assertTrue(works["c"]["status"].startswith("held"))

    def test_the_answer_does_not_depend_on_hash_order(self):
        code = ("import sys;sys.path[:0]=['tests','scripts'];import test_author_pilot as t;"
                "w,p,c=t.rules.decide([t.entry('a',t.OLD,t.PLAIN),t.entry('b',t.YOUNG,t.PLAIN),t.entry('c',t.PLAIN)],{});"
                "print(sorted(p.items()),sorted((k,v['status'],v['person']) for k,v in w.items()))")
        out = {subprocess.run([sys.executable, "-c", code], cwd=ROOT, env=dict(os.environ, PYTHONHASHSEED=str(n)),
                              capture_output=True, text=True, check=True).stdout for n in range(8)}
        self.assertEqual(len(out), 1)

    def test_well_supported_joins_survive_an_ambiguous_neighbour(self):
        also_old = ("German", "DNB|1", "Smith, Alex 1940-", "author")
        works, person, _ = rules.decide([entry("a", OLD, also_old, PLAIN), entry("b", YOUNG, PLAIN)], {})
        self.assertEqual(person["BNF|1"], person["DNB|1"])
        self.assertNotEqual(person["BNF|1"], person["LC|Smith, Alex"])

    def test_one_book_with_two_birth_years_is_held(self):
        works, person, against = rules.decide([entry("a", OLD, ("Library", "LC|Smith, Alex, 1954-", "Smith, Alex, 1954-", "author"))], {})
        self.assertEqual(works["a"]["status"], "held: libraries disagree on the person")

    def test_music_is_not_evidence(self):
        b = entry("a", OLD)
        b["lib"]["French"]["hits"][0]["title"] = "After virtue : for SSAATTBB a cappella"
        self.assertEqual(rules.decide([b], {})[0], {})


class Roles(unittest.TestCase):
    def test_missing_is_not_contradiction(self):
        for roles, want in ((["author", "editor"], ("unclear", True)), (["author", "translator"], ("unclear", True)),
                            (["author", "other"], ("unclear", True)), (["editor", "other"], ("unclear", True)),
                            (["editor", "unclear"], ("editor", False)), (["author", "unclear"], ("author", False)),
                            (["unclear"], ("unclear", False))):
            self.assertEqual(rules.role({n: {r} for n, r in enumerate(roles)}), want, roles)


if __name__ == "__main__":
    unittest.main()
