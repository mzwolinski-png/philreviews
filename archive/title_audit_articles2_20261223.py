"""One-off, 2026-12-23: the 87 further probable articles, ruled on by hand. Usage: [--apply]"""
import json, re, sqlite3, sys
D = 'reports/title_audit_20261223/'
O = json.load(open(D + 'plan.json')); L = json.load(open(D + 'links_applied.json'))
ids = {o['id'] for o in O if o['is'] == 'article' and (o['K'].startswith('fix') or o['K'] == 'unsure')} | set(L['articles'])
# discussions of a recent book, or an entry for a real book and reviewer whose link or headline misleads
KEEP = {20011, 38783, 40815, 40831, 44369, 44375, 44549, 47718, 131374, 133663, 172234, 178032, 192867, 38832, 45479,
        123390, 121240, 142651, 143841, 146361, 166198, 174849, 261075, 268716}
FIX = {38783: ('Minority Report: Dissent and Diversity in Science', 'William T.', 'Lynch'), 40815: ('Nietzsche: Life as Literature', 'Alexander', 'Nehamas'),
       40831: ('The Affirmation of Life: Nietzsche on Overcoming Nihilism', 'Bernard', 'Reginster'), 44369: ('The Racial Contract', 'Charles W.', 'Mills'),
       44375: ('The Racial Contract', 'Charles W.', 'Mills'), 44549: ('Sources of the Self', 'Charles', 'Taylor'), 47718: ('Practical Ethics', 'Henry', 'Sidgwick')}
c = sqlite3.connect('reviews.db', timeout=60); c.row_factory = sqlite3.Row
raw = {o['id']: o['raw'] for o in O}; rows = [c.execute('select * from reviews where id=?', (i,)).fetchone() for i in sorted(ids)]; rows = [r for r in rows if r]
out = [r for r in rows if r['id'] not in KEEP]; print(len(ids), 'listed;', len(rows), 'present; keep', len(rows) - len(out), 'remove', len(out))
for r in rows: print('KEEP' if r['id'] in KEEP else '  x ', r['id'], r['publication_source'][:14], r['publication_date'][:4], '|', r['book_title'][:36], '/', r['book_author_last_name'], '||', raw[r['id']][:95])
if '--apply' in sys.argv:
    json.dump([dict(r) for r in out], open(D + 'removed_articles2.json', 'w'), ensure_ascii=False); w = 'research article, not a review (title audit 2026-12-23)'
    with c:
        for i, v in FIX.items(): c.execute('update reviews set book_title=?,book_author_first_name=?,book_author_last_name=? where id=?', (*v, i))
        for r in out:
            d = re.search(r'doi\.org/(10\..+)$', r['review_link']).group(1).lower()
            c.execute('insert or ignore into excluded_dois(doi,reason) values(?,?)', (d, w)); c.execute('insert or ignore into excluded_links(review_link,reason) values(?,?)', (r['review_link'], w)); c.execute('delete from reviews where id=?', (r['id'],))
    print('applied', c.execute('select count(*) from reviews').fetchone()[0])
