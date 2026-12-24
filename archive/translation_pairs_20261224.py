"""Translation pairs among books reviewed in the past year: decisions, and what
they would do to Discover. Reads only; writes reports/translations_20261224/."""
import csv, json, sqlite3
D = 'reports/translations_20261224/'
S = json.load(open(D + 'verified.json'))
# set number -> why nothing in it is joined to the recent book
NO = {5: 'Anthology; contents differ from the Italian collection',
      8: 'Two Kuhn books by one author; no source says one translates the other',
      15: 'Probably the English edition of the Chinese book; no source found',
      21: 'English book is 562 pages and may be a new work; no source found',
      22: "Translates a different Japanese book, says the German library",
      23: 'French book is described as four essays, so probably a selection',
      25: 'Two German versions (1991, 2007); unclear which was translated',
      28: 'Different books',
      34: 'English second edition has added chapters; no source for the Italian',
      36: 'A review calls the Italian a reduced version of the English',
      41: 'Translates "In the Realm of the Last Man", not "The End of History"',
      42: 'Author may have reworked the English version; no source found',
      59: 'Two separately prepared editions of the same lectures',
      63: 'One essay against a collection'}
# entries left out of a set that is otherwise joined: (set, start of title)
OUT = {(10, 'Le Philosophe du dimanche'): 'Earlier version of the biography',
       (31, 'Formes de vie'): 'Unclear which book was reviewed',
       (44, 'Des choses divines'): 'French volume also holds other texts',
       (54, 'A Treatise of Human Nature: A Critical'): 'Critical edition with a volume of commentary',
       (54, 'Traité de la nature humaine, Livre I'): 'Book I only',
       (55, 'Das Kapital. Kritik der Politischen Ökonomie. Erster Band. 6'): 'Audio edition, probably abridged'}
# joined on strong but indirect grounds: no record seen that names the original
PROBABLE = {0, 1, 2, 4, 9, 11, 18, 26, 27, 29, 30, 33, 35, 43, 46, 49, 56, 64, 65, 66}
c = sqlite3.connect('file:reviews.db?mode=ro', uri=True)
rows, work = [], {}
n = {'confirmed': 0, 'probable': 0, 'separate': 0}
for i, s in enumerate(S):
    v = 'separate' if i in NO else 'probable' if i in PROBABLE else 'confirmed'
    n[v] += 1
    ev = '; '.join(dict.fromkeys(f"{e['cat']}: {e['title'][:60]} <- {e['orig'][:60]}" for e in s['evidence']))[:500]
    for b in s['books']:
        why = NO.get(i) or next((w for (k, t), w in OUT.items() if k == i and b['title'].startswith(t)), '')
        rows.append([i, v, 'no' if why else 'yes', b['last'], b['title'], b['n'], 'yes' if b['recent'] else '', why, s.get('original') or '', ev])
        if not why: work[b['key']] = i
with open(D + 'pairs.csv', 'w', newline='') as f:
    w = csv.writer(f); w.writerow('set verdict join author title reviews past_year reason_if_not original catalogue_evidence'.split()); w.writerows(rows)
print(n, 'books joined', len(work), 'into', len(set(work.values())), 'reviews', sum(r[5] for r in rows if r[2] == 'yes'))
title = dict(c.execute('select book_key, title from books'))
recent = c.execute("select book_key, publication_source from reviews where publication_date between '2025-12-24' and '2026-12-24' and book_key is not null").fetchall()
def rank(join):
    d = {}
    for k, src in recent: d.setdefault(work.get(k, k) if join else k, set()).add(src)
    return {k: len(v) for k, v in d.items()}
a, b = rank(False), rank(True)
pos = lambda r, k: 1 + sum(x > r[k] for x in r.values())
print('set | outlets before -> after | place before -> after')
for i in sorted(set(work.values()), key=lambda i: -b.get(i, 0)):
    ks = [k for k in work if work[k] == i and k in a]
    if len(ks) > 1 or b[i] >= 3:
        print(' + '.join(f"{title[k][:38]} [{a[k]}, #{pos(a,k)}]" for k in ks), '=>', b[i], f"#{pos(b,i)}")
