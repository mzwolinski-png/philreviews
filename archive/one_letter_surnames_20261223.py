"""One-off, 2026-12-23: authors cut to one letter ("Donald P"), read again from the
publisher's own title; further books of the same review added as #book2, #book3.
Usage: python3 archive/one_letter_surnames_20261223.py read.json reviews.db [--read | --apply]"""
import collections as C, html, json, re, sqlite3, sys, time, unicodedata
sys.path[:0] = ['.', 'scripts']
import crossref_scraper as cs, db, people
f = people.fold; sq = lambda s: re.sub(r'[^a-z0-9]', '', unicodedata.normalize('NFKD', s.replace('ß', 'ss')).encode('ascii', 'ignore').decode().lower())
clean = lambda s: re.sub(r'\s+', ' ', html.unescape(re.sub(r'<[^>]+>', ' ', html.unescape(s or '')))).strip()
c = sqlite3.connect(sys.argv[2], timeout=60); c.row_factory = sqlite3.Row
if '--read' in sys.argv:
    import anthropic, requests
    from concurrent.futures import ThreadPoolExecutor
    s = requests.Session(); s.headers['User-Agent'] = 'PhilReviews/2.0 (+https://philreviews.org)'
    R = [dict(r) for r in c.execute("""select * from reviews where review_link like '%doi.org/%' and (length(book_author_last_name)=1 or book_author_last_name='F.R.C.P'
        or (book_author_last_name in ('Routledge','London','New','Oxford','Cambridge') and book_author_first_name like '%_ _%'))""")]
    doi = lambda r: r['review_link'].split('doi.org/')[1].split('#')[0].lower()
    D = sorted({doi(r) for r in R}); T = {}
    for k in range(0, len(D), 25):
        for w in range(8):
            x = s.get('https://api.crossref.org/works', params={'filter': ','.join('doi:' + d for d in D[k:k + 25]), 'rows': 50, 'select': 'DOI,title,subtitle'}, timeout=90)
            if x.status_code == 200: break
            time.sleep(6 * (w + 1))
        m = x.json()['message']
        for i in m['items']: T[i['DOI'].lower()] = clean(' '.join((i.get('title') or []) + (i.get('subtitle') or [])))
        time.sleep(1.5)
    print(len(R), 'rows', len(D), 'DOIs', len(T), 'found')
    src = open('/private/tmp/claude-502/s/508272833160/scratchpad/read872.py').read(); SYS = re.search(r'SYS="""(.*?)"""', src, re.S).group(1)
    items = [(r['id'], doi(r), r['publication_source'], (r['reviewer_first_name'] or '') + ' ' + (r['reviewer_last_name'] or ''), T.get(doi(r), '')) for r in R if T.get(doi(r))]
    cl = anthropic.Anthropic()
    def ask(b):
        m = '\n'.join(f"{i}. [{items[i][2]}; reviewer: {items[i][3]}] {items[i][4]}" for i in b)
        for _ in range(3):
            try:
                t = ''.join(x.text for x in cl.messages.create(model='claude-sonnet-5-5', max_tokens=8000, system=SYS, messages=[{'role': 'user', 'content': m}]).content if x.type == 'text')
                return json.loads(t[t.index('['):t.rindex(']') + 1])
            except Exception as e: err = e
        print('failed', b, err); return []
    out = []
    with ThreadPoolExecutor(4) as ex:
        for r in ex.map(ask, [range(k, min(k + 12, len(items))) for k in range(0, len(items), 12)]):
            for a in r: out.append(dict(zip(('id', 'doi', 'src', 'rev', 'raw'), items[a['n']]), kind=a['kind'], books=a['books']))
    json.dump(out, open(sys.argv[1], 'w'), ensure_ascii=False)
def joined(ps):
    ps = [(cs.name_case(g or ''), cs.name_case(l or '')) for g, l in ps if (l or '').strip()]
    head = [f'{g} {l}'.strip() for g, l in ps[:-1]]
    return ((', '.join(head) + ' and ' if head else '') + ps[-1][0]).strip(), ps[-1][1]
W = lambda t: db.book_words(db.split_symposium_label(t or '')[0])
n = C.Counter(); upd, add, rest = [], [], []
for a in json.load(open(sys.argv[1])):
    r = c.execute('select * from reviews where id=?', (a['id'],)).fetchone()
    if not r: continue
    good = [b for b in a['books'] if b['people'] and sq(b['title']) in sq(a['raw']) and all(sq(g + l) in sq(a['raw']) or sq(l + g) in sq(a['raw']) for g, l in b['people'])]
    if a['kind'] != 'review' or not good: rest.append((a['id'], a['kind'], a['raw'][:150], r['book_title'][:50], r['book_author_last_name'], [b['title'][:40] for b in a['books']])); continue
    title = lambda t: (t.title().replace("'S", "'s").replace('’S', '’s') if t.isupper() else t).strip(' .,')
    near = lambda b: W(b['title'])[:25] == W(r['book_title'])[:25] or W(b['title'])[:14] in W(r['book_title']) or W(r['book_title'])[:14] in W(b['title'])
    m = next((b for b in good if near(b)), good[0]); af, al = joined(m['people'])
    upd.append((title(m['title']), af, al, a['id'], r['book_title'], r['book_author_first_name'], r['book_author_last_name']))
    base = r['review_link'].split('#')[0]
    sibs = c.execute("select id,book_title,review_link from reviews where review_link=? or review_link like ? or lower(doi)=?", (base, base + '#%', a['doi'])).fetchall()
    k = 1 + max([int(x) for s in sibs for x in re.findall(r'#book(\d+)$', s['review_link'])] + [1])
    for b in good:
        if b is m or any(W(b['title'])[:25] == W(s['book_title'])[:25] for s in sibs): continue
        bf, bl = joined(b['people'])
        add.append((title(b['title']), bf, bl, r['reviewer_first_name'], r['reviewer_last_name'], r['publication_source'], r['publication_date'], f'{base}#book{k}', r['access_type'], 'review')); k += 1
print(len(upd), 'repaired;', len(add), 'further books;', len(rest), 'left'); 
for u in upd[::6]: print('  ', u[4][:60], '/', u[5], u[6], '->', u[0][:70], '/', u[1], u[2])
print('ADD'); [print('  ', x[0][:80], '/', x[1], x[2], '| by', x[4], x[5][:20]) for x in add[::5]]
print('LEFT'); [print('  ', x) for x in rest]
if '--apply' in sys.argv:
    with c:
        c.executemany('update reviews set book_title=?,book_author_first_name=?,book_author_last_name=? where id=?', [u[:4] for u in upd])
        c.executemany('insert or ignore into reviews (book_title,book_author_first_name,book_author_last_name,reviewer_first_name,reviewer_last_name,publication_source,publication_date,review_link,access_type,entry_type,reviewed) values (?,?,?,?,?,?,?,?,?,?,1)', add)
