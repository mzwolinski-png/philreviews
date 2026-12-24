"""One-off, 2026-12-23: entries linked to a review of another book. Usage: [--apply]"""
import json, re, sqlite3, sys, unicodedata
D = 'reports/title_audit_20261223/'
k = lambda s: re.sub(r'[^a-z0-9]+', '', unicodedata.normalize('NFKD', s or '').encode('ascii', 'ignore').decode().lower())
c = sqlite3.connect('reviews.db', timeout=60); c.row_factory = sqlite3.Row
# the record is the right review and our entry named the wrong book or author
FIX = {5436: ('System of Ethics', 'Leonard', 'Nelson'), 5494: ('The Foundations of Science', 'Sheldon J.', 'Lachman'), 282: ('The Scientific Attitude', 'C. H.', 'Waddington'),
       1436: ('Physics: Principles and Applications', 'Henry Margenau, William W. Watson and Carol G.', 'Montgomery'), 1640: ('The Case for Conservatism', 'Francis Graham', 'Wilson'),
       3003: ('Moral Realism', 'Torbjörn', 'Tännsjö'), 8704: ('Mental Causation', 'Anthony', 'Dardis'), 14360: ('The Rationality of Theism', 'Godehard Brüntrup and Ronald K.', 'Tacelli'),
       22517: ("Philosopher-Kings: The Argument of Plato's Republic", 'C. D. C.', 'Reeve'), 22631: ("The Uses of Sense: Wittgenstein's Philosophy of Language", 'Charles', 'Travis'),
       5201: ('Science and Hypothesis', 'Larry', 'Laudan'), 5150: ('The Inhuman Condition', 'Rudi', 'Visker'), 5119: ('Psychiatry and Philosophy', 'Maurice', 'Natanson'),
       157272: ('Rethinking Human Nature: A Multidisciplinary Approach', 'Malcolm', 'Jeeves'), 290675: ('Being in Time: Selves and Narrators in Philosophy and Literature', 'Genevieve', 'Lloyd'),
       5813: ('Formal Logic', 'Albert A. Bennett and Charles A.', 'Baylis'), 133079: ('The Ashgate Research Companion to Military Ethics', 'James Turner Johnson and Eric D.', 'Patterson'),
       263019: ('Christianity, Democracy, and the Shadow of Constantine', 'George E. Demacopoulos and Aristotle', 'Papanikolaou')}
NO = set(FIX) | {130425, 14206, 193613, 266180, 146096, 40998, 6673}
L = json.load(open(D + 'links.json')); rel = []; dup = []; left = []; art = []
for o in L:
    r = c.execute('select * from reviews where id=?', (o['id'],)).fetchone()
    if not r or o['id'] in FIX: continue
    own = re.search(r'doi\.org/(10\..+)$', r['review_link']).group(1).lower()
    hits = [h for h in o['hit'] if h[0] != own and h[1]] if o['id'] not in NO else []
    if hits:
        h = hits[0]; x = c.execute("select * from reviews where lower(review_link) like ? and id!=?", ('%' + h[0] + '%', r['id'])).fetchall()
        if not x: rel.append((r, h))
        else: dup.append((r, h, x))
    elif o['is'] == 'article' and o['rev'] == 'same': art.append(r)
    else: left.append(r)
print('relink', len(rel), 'held already', len(dup), 'articles', len(art), 'no better link', len(left), 'entry fixed', len(FIX))
for r, h in rel: print(' R', r['id'], r['publication_date'][:4], r['book_title'][:45], '/', r['book_author_last_name'], '/', r['reviewer_last_name'], '->', h[0], '|', h[1][:80], h[2])
for r, h, x in dup: print(' D', r['id'], r['book_title'][:40], '/', r['reviewer_last_name'], '| held:', [(y['id'], y['book_title'][:40], y['book_author_last_name'], y['reviewer_last_name'], y['publication_date'][:4]) for y in x])
if '--apply' in sys.argv:
    with c:
        for i, (t, f, l) in FIX.items(): c.execute('update reviews set book_title=?,book_author_first_name=?,book_author_last_name=? where id=?', (t, f, l, i))
        for r, h in rel: c.execute('update reviews set review_link=?,doi=? where id=?', ('https://doi.org/' + h[0], h[0], r['id']))
        same = [r for r, h, x in dup if any(k(y['reviewer_last_name']) == k(r['reviewer_last_name']) and k(y['book_title'])[:14] == k(r['book_title'])[:14] for y in x)]
        for r in same: c.execute('delete from reviews where id=?', (r['id'],))
    json.dump(dict(relinked=[[r['id'], r['review_link'], h[0]] for r, h in rel], duplicates=[dict(r) for r in same], articles=[r['id'] for r in art], left=[r['id'] for r in left]), open(D + 'links_applied.json', 'w'), ensure_ascii=False)
    print('applied; duplicates removed', len(same))
