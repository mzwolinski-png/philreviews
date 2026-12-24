"""One-off, 2026-12-23: entries whose link opens a review of another book. The right link if volume, page
and title agree with one; otherwise the original record, so the site prints the citation. [--apply]"""
import html, json, os, re, sqlite3, sys, time, unicodedata, requests
D = 'reports/title_audit_20261223/'; C = D + 'left_lookup.json'
k = lambda s: re.sub(r'[^a-z0-9]+', '', unicodedata.normalize('NFKD', html.unescape(re.sub(r'<[^>]+>', '', html.unescape(s or '')))).encode('ascii', 'ignore').decode().lower())
c = sqlite3.connect('reviews.db', timeout=60); c.row_factory = sqlite3.Row
s = requests.Session(); s.headers['User-Agent'] = 'PhilReviews/2.0 (+https://philreviews.org)'
cache = json.load(open(C)) if os.path.exists(C) else {}
better, cite, none = [], [], []
for i in json.load(open(D + 'links_applied.json'))['left']:
    r = c.execute('select * from reviews where id=?', (i,)).fetchone()
    if not r: continue
    own = r['review_link']; T = k(r['book_title'])
    P = [p for p in c.execute('select * from pi_staging where review_url_resolved=? or match_id=?', (own, i)) if k(p['book_title'])[:14] == T[:14]]
    if not P: P = [p for p in c.execute('select * from pi_staging where journal_name=? and reviewer_last=?', (r['publication_source'], r['reviewer_last_name'])) if k(p['book_title'])[:14] == T[:14]]
    if not P: none.append(r); continue
    p = P[0]
    if str(i) not in cache:
        y = int(p['pub_date'][:4]); hit = None; cur = '*'; pages = 0
        while p['issn'] and cur and pages < 3:
            try: q = s.get('https://api.crossref.org/works', params={'filter': f"issn:{p['issn']},from-pub-date:{y-1},until-pub-date:{y+1}", 'rows': 1000, 'cursor': cur, 'select': 'DOI,title,subtitle,author,volume,page'}, timeout=90)
            except Exception: break
            if q.status_code != 200: break
            m = q.json()['message']; pages += 1
            for d in m['items']:
                t = k((d.get('title') or [''])[0] + ' ' + (d.get('subtitle') or [''])[0]); f = (d.get('page') or '').split('-')[0]
                if T[:16] in t and (f == p['page_start'] and f or any(k(a.get('family')) == k(r['reviewer_last_name']) for a in d.get('author') or [])) and (not d.get('volume') or d['volume'] == p['volume']): hit = [d['DOI'].lower(), (d.get('title') or [''])[0][:120]]
            if hit or len(m['items']) < 1000: break
            cur = m.get('next-cursor'); time.sleep(1)
        cache[str(i)] = hit; json.dump(cache, open(C, 'w'), ensure_ascii=False); time.sleep(1)
    h = cache[str(i)]
    if h and h[0] not in own.lower() and not c.execute('select 1 from reviews where lower(review_link)=?', ('https://doi.org/' + h[0],)).fetchone(): better.append((r, h))
    elif p['plink'] and (p['volume'] or p['page_start']): cite.append((r, p))
    else: none.append(r)
# same volume, first page and reviewer: one review of several books, whose record names only the first
W = D + 'left_records.json'; rec = json.load(open(W)) if os.path.exists(W) else {}
def record(doi):
    if doi not in rec:
        q = s.get('https://api.crossref.org/works/' + doi, timeout=60); m = q.json()['message'] if q.status_code == 200 else {}
        rec[doi] = [m.get('volume') or '', m.get('page') or '', [k(a.get('family')) for a in m.get('author') or []]]; json.dump(rec, open(W, 'w')); time.sleep(.6)
    return rec[doi]
def same(r, p, doi):
    v, g, a = record(doi); n = k(r['reviewer_last_name'])
    return bool(g) and g.split('-')[0] == p['page_start'] and any(x and (x in n or n in x) for x in a)
right = [(r, p) for r, p in cite if same(r, p, re.search(r'(10\..+)$', r['review_link'])[1])]; cite = [x for x in cite if x not in right]
for r, h in better: print('  check', r['id'], record(h[0]), [(p['volume'], p['page_start'], p['page_end']) for p in c.execute('select * from pi_staging where reviewer_last=? and book_title like ?', (r['reviewer_last_name'], r['book_title'][:12] + '%'))])
for r, p in right: print(' OK', r['id'], r['book_title'][:45], '/', r['reviewer_last_name'], p['volume'], p['page_start'])
better = [x for x in better if x[0]['id'] != 146096]     # vol. 1 of the set; the present link fits
print('link already right', len(right), 'right link', len(better), 'citation', len(cite), 'neither', len(none))
for r, h in better: print(' L', r['id'], r['book_title'][:45], '/', r['reviewer_last_name'], '->', h)
for r, p in cite: print(' C', r['id'], r['publication_source'][:16], r['publication_date'][:4], r['book_title'][:40], '/', r['reviewer_last_name'], '->', p['volume'], p['issue'], p['page_start'], p['page_end'], '| held' if c.execute('select 1 from reviews where review_link=?', (p['plink'],)).fetchone() else '')
for r in none: print(' N', r['id'], r['publication_source'][:16], r['publication_date'][:4], r['book_title'][:40], '/', r['book_author_last_name'], '/', r['reviewer_last_name'], r['review_link'])
if '--apply' in sys.argv:
    json.dump([dict(r) for r in [x[0] for x in better + cite]], open(D + 'left_before.json', 'w'), ensure_ascii=False)
    with c:
        for r, h in better: c.execute('update reviews set review_link=?,doi=? where id=?', ('https://doi.org/' + h[0], h[0], r['id']))
        for r, p in cite:
            c.execute("update reviews set review_link=?,doi='' where id=?", (p['plink'], r['id'])); c.execute('update pi_staging set review_url_resolved=?,doi_resolved=null,match_id=? where id=?', (p['plink'], r['id'], p['id']))
        # Tiles reviewed Lloyd and Allen together (Philosophy 61, 414-418)
        c.execute("update reviews set review_link=(select review_link from reviews where id=206425)||'#book2',doi='' where id=207406")
    print('applied')
