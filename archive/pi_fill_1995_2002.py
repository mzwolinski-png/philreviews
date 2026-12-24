"""Load the 1995-1999 and 2000-2002 slices the March import never had. 2026-12-23.

After pi_import.py --ingest and --match (which also marks the plain matches):
  1. one printed review listed twice in the export becomes one
  2. several signatures on the same page of the same review become co-reviewers
  3. a held row the matcher missed (a mistyped name, a shortened title, the
     review's headline in place of the book's title) absorbs its record
  4. a "reviewer" who is the author stays only where others discuss the book in
     the same issue; alone, it is the export's mistake and is held out
  5. the author taking part, or three writers on one book in one issue: a symposium
Usage: python3 archive/pi_fill_1995_2002.py FIRST_STAGING_ID reviews.db [--apply]
"""
import collections as C, difflib, json, re, sqlite3, sys
sys.path[:0] = ['.', 'scripts']
import db, people

lo = int(sys.argv[1]); c = sqlite3.connect(sys.argv[2], timeout=60); c.row_factory = sqlite3.Row
f = people.fold
W = lambda t: db.book_words(db.split_symposium_label(t or '')[0])
sim = lambda a, b: difflib.SequenceMatcher(None, a, b, autojunk=False).ratio()
num = lambda t: re.findall(r'\b(?:\d+|v\d+|[ivx]+)\b', t)
HEADLINES = {'Business Ethics Quarterly', 'Law and Philosophy', 'Human Studies', 'Philosophy East and West', 'The Review of Politics', 'Dialectica'}
stat = C.Counter(); log = C.defaultdict(list)

def titles(a, b):
    a, b = W(a), W(b)
    if a == b: return True
    if min(len(a), len(b)) < 10 or num(a) != num(b) and (num(a) and num(b)): return False
    return a.startswith(b[:34]) or b.startswith(a[:34]) or sim(a, b) > .86
def person(l1, f1, l2, f2):
    """The same reviewer, allowing for a misprint."""
    a, b = f(l1), f(l2)
    if not a or not b: return False
    ini = not f(f1) or not f(f2) or f(f1)[0] == f(f2)[0]
    return ini and (a == b or a.split()[-1] == b.split()[-1] or a.split()[0] == b.split()[0] and len(a) > 4 or sim(a, b) >= .75)
surname = lambda a, b: not f(a) or not f(b) or f(a).split()[-1] == f(b).split()[-1] or sim(f(a), f(b)) > .8

U = [dict(r) for r in c.execute("select * from pi_staging where id>=? and status='unmatched' order by id", (lo,))]
print(len(U), 'unmatched records')
for u in U:   # "Unknown" is not a name
    if f(u['reviewer_last']) in ('unknown', 'anonymous', 'anon'): u['reviewer_first'], u['reviewer_last'] = '', ''

# 1 and 2
byplace = C.defaultdict(list); keep = []
for u in U: byplace[u['journal_name'], u['volume'], u['issue'], u['page_start'], f(u['book_author_last'])].append(u)
joined = []
for place, us in byplace.items():
    out = []
    if place[0].startswith('Iride') and len({f(u['reviewer_last']) for u in us}) > 1:
        keep += us; continue   # Iride gives a whole symposium one page number
    for u in us:
        twin = next((k for k in out if place[3] and titles(k['book_title'], u['book_title'])), None)
        if twin is None: out.append(u); continue
        joined.append((u['id'], twin))
        if person(twin['reviewer_last'], twin['reviewer_first'], u['reviewer_last'], u['reviewer_first']) or not f(u['reviewer_last']):
            stat['the same review twice in the export'] += 1
        elif not f(twin['reviewer_last']): twin['reviewer_first'], twin['reviewer_last'] = u['reviewer_first'], u['reviewer_last']
        elif f(u['reviewer_last']) == f(u['book_author_last']): stat['author listed as co-reviewer'] += 1
        else:
            twin['reviewer_first'] = f"{twin['reviewer_first']} {twin['reviewer_last']} and {u['reviewer_first']}".strip(); twin['reviewer_last'] = u['reviewer_last']
            stat['co-reviewers joined'] += 1; log['co-reviewers'].append((twin['book_title'], twin['reviewer_first'], twin['reviewer_last'], twin['journal_name'], twin['pub_date']))
    keep += out
U = keep

# 3
held = C.defaultdict(list)
for r in c.execute("select * from reviews where publication_date between '1993' and '2005-99'"): held[r['publication_source']].append(r)
used = {r[0] for r in c.execute("select match_id from pi_staging where id>=? and status='matched' and match_id is not null", (lo,))}
pages = C.Counter((u['journal_name'], u['volume'], u['page_start'], f(u['reviewer_last'])) for u in U)
absorbed, retitle, fresh = [], [], []
for u in U:
    y, hit = int(u['pub_date'][:4]), None
    for h in held.get(u['journal_name'], ()):
        if h['id'] in used or abs(int(h['publication_date'][:4]) - y) > 1: continue
        same_day = int(h['publication_date'][:4]) == y
        if titles(u['book_title'], h['book_title']) and surname(u['book_author_last'], h['book_author_last_name']):
            if person(u['reviewer_last'], u['reviewer_first'], h['reviewer_last_name'], h['reviewer_first_name']): hit = (h, 'reviewer alike'); break
            if not f(h['reviewer_last_name']) or not f(u['reviewer_last']): hit = (h, 'one is unsigned'); break
        # names the wrong way round
        if W(u['book_title']) == W(h['book_title']) and same_day and f(u['reviewer_last']) == f(h['book_author_last_name']) \
                and f(u['book_author_last']) == f(h['reviewer_last_name']) and f(u['reviewer_last']): hit = (h, 'names swapped'); break
        if u['journal_name'] in HEADLINES and same_day and f(u['reviewer_last']) and f(u['reviewer_last']) == f(h['reviewer_last_name']) \
                and f(u['book_author_last']) and f(u['book_author_last']) == f(h['book_author_last_name']) \
                and pages[u['journal_name'], u['volume'], u['page_start'], f(u['reviewer_last'])] == 1:
            hit = (h, 'headline for a title'); break
    if hit:
        used.add(hit[0]['id']); absorbed.append((u, hit[0], hit[1])); stat['already held: ' + hit[1]] += 1
        if hit[1] == 'headline for a title': retitle.append((u['book_title'], hit[0]['id'], hit[0]['book_title']))
    else: fresh.append(u)
U = fresh

# 4 and 5. Every piece on one book in one issue, held rows included
issue = C.defaultdict(list)
for u in U: issue[u['journal_name'], u['volume'], u['issue'], u['pub_date'][:4]].append(('new', u, u['book_title'], u['book_author_first'], u['book_author_last'], u['reviewer_last'], u['reviewer_first'], u['page_start']))
for s in c.execute("""select p.volume,p.issue,p.page_start,p.pub_date,p.journal_name,r.* from pi_staging p join reviews r on r.id=p.match_id where p.id>=? and p.status='matched'""", (lo,)):
    issue[s['journal_name'], s['volume'], s['issue'], s['pub_date'][:4]].append(('held', s, s['book_title'], s['book_author_first_name'], s['book_author_last_name'], s['reviewer_last_name'], s['reviewer_first_name'], s['page_start']))
for u, h, _ in absorbed:
    issue[u['journal_name'], u['volume'], u['issue'], u['pub_date'][:4]].append(('held', h, u['book_title'], u['book_author_first'], u['book_author_last'], h['reviewer_last_name'], h['reviewer_first_name'], u['page_start']))
def isauthor(e): return bool(f(e[5])) and f(e[5]).split()[-1] == f(e[4]).split()[-1:][0:1][0] if f(e[4]) else False
sym, grouped, alone = [], {}, []
for (j, v, n, y), es in issue.items():
    clusters = []
    for e in es:
        cl = next((k for k in clusters if surname(e[4], k[0][4]) and f(e[4]) and titles(e[2], k[0][2])), None)
        cl.append(e) if cl else clusters.append([e])
    many = sum(1 for k in clusters if len(k) > 1)
    for cl in clusters:
        author = [e for e in cl if isauthor(e) and (f(e[6]) or '?')[0] == (f(e[3]) or '?')[0]]
        writers = {(f(e[5]), (f(e[6]) or '?')[0]) for e in cl if f(e[5])}
        spots = {e[7] for e in cl}
        if len(writers) >= (2 if author else 3) and (len(spots) > 1 or j.startswith('Iride')):
            first = min((int(e[7]) for e in cl if e not in author and str(e[7]).isdigit()), default=0)
            key = re.sub(r'[^a-z0-9]+', '-', f(re.split(r'[:.]', cl[0][2])[0]))[:40].strip('-')
            was = next((e[1]['symposium_group'] for e in cl if e[0] == 'held' and e[1]['symposium_group']), None)
            group = was or f"{j}|{y}|{v}|{n}|{key}".replace('||', '|')
            sym.append((group, cl[0][2], cl[0][4], [(e[5], e[7], e[0]) for e in sorted(cl, key=lambda e: int(e[7]) if str(e[7]).isdigit() else 0)], bool(author)))
            for e in cl:
                lab = ''
                if e in author: lab = 'Précis' if str(e[7]).isdigit() and int(e[7]) < first else "Author's Reply"
                grouped[(e[0], e[1]['id'])] = (group, lab)
        else:
            for e in author:
                if e[0] == 'new': alone.append(e[1])
skip = {u['id'] for u in alone}; stat['held out: author named as reviewer, nobody else on the book'] = len(skip)
U = [u for u in U if u['id'] not in skip]
rows = []
for u in U:
    g, lab = grouped.get(('new', u['id']), ('', ''))
    rows.append((u['id'], u['book_title'] + (f' [{lab}]' if lab else ''), u['book_author_first'], u['book_author_last'], u['reviewer_first'], u['reviewer_last'],
                 u['journal_name'], u['pub_date'], u['plink'], 'symposium' if g else 'review', g))
print(dict(stat)); print(len(rows), 'to add;', len(sym), 'symposia,', sum(bool(r[10]) for r in rows), 'new contributions,', sum(k[0] == 'held' for k in grouped), 'held rows in them;', len(retitle), 'headline titles corrected')
json.dump(dict(sym=sym, absorbed=[(u['book_title'], u['reviewer_first'], u['reviewer_last'], u['pub_date'], h['book_title'], h['reviewer_first_name'], h['reviewer_last_name'], h['publication_date'], w, u['journal_name']) for u, h, w in absorbed],
               alone=[(u['book_title'], u['book_author_last'], u['reviewer_last'], u['journal_name'], u['pub_date']) for u in alone], retitle=retitle, rows=rows, co=log['co-reviewers']), open('pi_fill.json', 'w'), ensure_ascii=False)
if '--apply' in sys.argv:
    with c:
        for sid, *r in rows:
            cur = c.execute("""insert or ignore into reviews (book_title,book_author_first_name,book_author_last_name,reviewer_first_name,reviewer_last_name,publication_source,
                publication_date,review_link,entry_type,symposium_group,reviewed) values (?,?,?,?,?,?,?,?,?,?,1)""", r)
            c.execute("update pi_staging set status=?, match_id=?, review_url_resolved=? where id=?", ('inserted' if cur.rowcount else 'excluded', cur.lastrowid if cur.rowcount else None, r[7], sid))
        for u, h, _ in absorbed: c.execute("update pi_staging set status='matched', match_id=? where id=?", (h['id'], u['id']))
        for sid, twin in joined: c.execute("update pi_staging set status='excluded' where id=? and status='unmatched'", (sid,))
        for u in alone: c.execute("update pi_staging set status='excluded' where id=?", (u['id'],))
        c.executemany("update reviews set book_title=? where id=?", [x[:2] for x in retitle])
        for (kind, rid), (g, lab) in grouped.items():
            if kind == 'held':
                t = c.execute("select book_title from reviews where id=?", (rid,)).fetchone()[0]
                if lab and not db.split_symposium_label(t)[1]: t += f' [{lab}]'
                c.execute("update reviews set entry_type='symposium', symposium_group=?, book_title=? where id=?", (g, t, rid))
