"""One-off, 2026-12-23: second copies of reviews whose clipped title had hidden the match. Needs applied.json."""
import collections as C, json, re, sqlite3, unicodedata
k = lambda s: re.sub(r'[^a-z0-9]+', '', unicodedata.normalize('NFKD', s or '').encode('ascii', 'ignore').decode().lower())
c = sqlite3.connect('reviews.db', timeout=60); c.row_factory = sqlite3.Row
D = 'reports/title_audit_20261223/'; ch = {x['id'] for x in json.load(open(D + 'applied.json'))}
APART = {3581, 4043, 23742}          # parts 1 and 2; two volumes; the review's other book
G = C.defaultdict(list); gone = []
for r in c.execute('select * from reviews'): G[(r['publication_source'], k(r['reviewer_last_name']), k(r['book_title'])[:18])].append(r)
with c:
    c.execute("update reviews set book_title='Women in Daoism',book_author_first_name='Catherine Despeux and Livia',book_author_last_name='Kohn' where id=23742")
    for v in G.values():
        if len(v) != 2 or not v[0]['reviewer_last_name'] or not any(r['id'] in ch for r in v) or any(r['id'] in APART for r in v): continue
        if abs(int(v[0]['publication_date'][:4]) - int(v[1]['publication_date'][:4])) > 1: continue
        keep, drop = sorted(v, key=lambda r: ('#' in r['review_link'], 'doi.org' not in r['review_link'], r['id'] not in ch))
        if keep['publication_date'][4:] == '-01-01' and drop['publication_date'][:4] == keep['publication_date'][:4]: c.execute('update reviews set publication_date=? where id=?', (drop['publication_date'], keep['id']))
        if not keep['subfield_primary'] and drop['subfield_primary']: c.execute('update reviews set subfield_primary=?,subfield_secondary=? where id=?', (drop['subfield_primary'], drop['subfield_secondary'], keep['id']))
        c.execute('delete from reviews where id=?', (drop['id'],)); gone.append(dict(drop, kept=keep['id']))
json.dump(gone, open(D + 'twins_removed.json', 'w'), ensure_ascii=False)
print('merged', len(gone), [(g['kept'], g['id']) for g in gone][:50], c.execute('select count(*) from reviews').fetchone()[0])
