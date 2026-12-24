"""One-off, 2026-12-23: entries whose title or author the publisher's own title contradicts, every journal.
Reads reports/title_audit_20261223/plan.json (read.py, verify.py, prep.py). Usage: [--show | --apply]"""
import json, re, sqlite3, sys, unicodedata, collections as C
sys.path[:0] = ['.', 'scripts']
import crossref_scraper as cs
D = 'reports/title_audit_20261223/'
k = lambda s: re.sub(r'[^a-z0-9]+', '', unicodedata.normalize('NFKD', s or '').encode('ascii', 'ignore').decode().lower())
O = json.load(open(D + 'plan.json')); c = sqlite3.connect('reviews.db', timeout=60); c.row_factory = sqlite3.Row
# settled by hand where the index or library records name someone else
HAND = {1345: [('Paisley', 'Livingston')], 18691: [('Christopher J.', 'Finlay')], 19523: [('Katherine', 'Elkins')], 22439: [('William H.', 'Shaw')],
        22491: [('Joachim', 'Schulte')], 22888: [('Wendy', 'Donner')], 23023: [('Brian', 'Barry')], 23742: [('Susan', 'Mann'), ('Yu-Yin', 'Cheng')],
        24301: [('Jacques', 'Derrida')], 24624: [('Lilian R.', 'Furst')], 32207: [('Alan G.', 'Gross'), ('Arthur E.', 'Walzer')], 40840: [('Bernard', 'Reginster')],
        43949: [('J. J.', 'Chambliss')], 89973: [('Jim', 'Kanaris')], 89976: [('John R.', 'Williams')], 89980: [('James Luther', 'Adams')], 106181: [('Michael', 'Wayne')]}
try: from title_audit_hand import SKIP, SET
except ImportError: SKIP, SET = set(), {}
def people(ps):
    out = []
    for g, l in ps:
        g, l = (g or '').strip(' ,'), (l or '').strip(' ,')
        g = re.sub(r'^(?:Sir|Dr\.?|Prof\.?|Professor|Mrs\.?|Mr\.?)\s*(?=[A-Z])', '', g)
        if not l: continue
        out.append((cs.name_case(g), cs.name_case(l)))
    if not out: return None
    return (', '.join(f'{g} {l}'.strip() for g, l in out[:-1]) + ' and ' if len(out) > 1 else '') + out[-1][0], out[-1][1]
def plan():
    for o in O:
        if not o['K'].startswith('fix ') or o['K'] == 'fix nochange' and o['id'] not in SET or o['id'] in SKIP: continue
        if o.get('is') in ('article', 'unsure') and o['id'] not in SET: continue
        r = c.execute('select * from reviews where id=?', (o['id'],)).fetchone()
        if not r: continue
        t = re.sub(r'\s+', ' ', re.sub(r'^(?:Book )?Reviews?\s*:\s*', '', o['new_title'] or '')).strip(' .,;:') if k(o['new_title']) != k(r['book_title']) else r['book_title']
        f, l = r['book_author_first_name'], r['book_author_last_name']
        if o['K'] in ('fix author', 'fix title+author'): f, l = people(o['people']) or (f, l)
        if o['id'] in HAND: f, l = people(HAND[o['id']])
        if o['id'] in SET: t, f, l = SET[o['id']]
        if t.isupper() and not r['book_title'].isupper(): t = cs.name_case(t) if False else t.title()
        if (t, f, l) != (r['book_title'], r['book_author_first_name'], r['book_author_last_name']): yield o, r, t, (f or '').strip(), l
if __name__ == '__main__':
    P = list(plan()); print(len(P), 'to correct', C.Counter(o['K'] for o, *_ in P))
    if '--show' in sys.argv:
        for o, r, t, f, l in P: print(o['K'][4:], r['id'], r['publication_source'][:12], r['publication_date'][:4], '|', r['book_title'][:50], '/', r['book_author_first_name'], r['book_author_last_name'], '=>', t[:95] if t != r['book_title'] else '=', '/', (f, l) if (f, l) != (r['book_author_first_name'], r['book_author_last_name']) else '=')
    if '--apply' in sys.argv:
        with c: c.executemany('update reviews set book_title=?,book_author_first_name=?,book_author_last_name=? where id=?', [(t, f, l, r['id']) for o, r, t, f, l in P])
        json.dump([dict(id=r['id'], old=[r['book_title'], r['book_author_first_name'], r['book_author_last_name']], new=[t, f, l]) for o, r, t, f, l in P], open(D + 'applied.json', 'w'), ensure_ascii=False)
