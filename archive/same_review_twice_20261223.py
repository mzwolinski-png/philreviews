"""One-off, 2026-12-23: one printed review held as two rows, reached through two providers.

Same book, same reviewer, same journal, and one of:
  ethics    International Journal of Ethics is Ethics before 1938; same month
  jstor     a JSTOR record and the publisher's own, within seven months (online first, then the issue)
  ebsco     a database record and a JSTOR or publisher record, same month
  publisher two publishers' DOIs for one journal that changed hands, same year
  link      the same address written two ways
Two records from ONE provider are never merged: those are usually two reviews.
Usage: python3 archive/same_review_twice_20261223.py reviews.db [--apply]
"""
import collections, datetime, re, sqlite3, sys
sys.path[:0] = ['.', 'scripts']
import db, people

c = sqlite3.connect(sys.argv[1]); c.row_factory = sqlite3.Row
MOVED = {'Environmental Values': {'10.3197', '10.1177'}, 'Hypatia': {'10.1353', '10.1111', '10.1017'}}

def provider(r):
    link, doi = r['review_link'] or '', (r['doi'] or '').lower()
    if 'ebsco' in link: return 'ebsco'
    if 'jstor' in link or doi.startswith('10.2307'): return 'jstor'
    m = re.match(r'(10\.\d+)/', doi) or re.search(r'doi\.org/(10\.\d+)/', link)
    return m.group(1) if m else 'web'

def address(r):
    link = re.sub(r'^https?://(www\.)?', '', (r['review_link'] or '').lower()).split('?')[0]
    m = re.match(r'marketsandmorality\.com/article/(\d+)', link)
    return m.group(0) if m else re.sub(r'(#p\d+)-\d$', r'\1', re.sub(r'/(?=#|$)', '', link))

def day(r):
    m = re.match(r'(\d{4})(?:-(\d\d))?(?:-(\d\d))?', r['publication_date'] or '')
    if not m: return None
    y, mo, d = (int(x or 0) for x in m.groups())
    return datetime.date(y, min(max(mo, 1), 12), min(max(d, 1), 28))

def why(a, b):
    A, B, da, dt = provider(a), provider(b), day(a), day(b)
    if address(a) and address(a) == address(b): return 'link'
    if not da or not dt: return None
    month, apart = (da.year, da.month) == (dt.year, dt.month), abs((da - dt).days)
    if a['publication_source'] != b['publication_source']: return 'ethics' if month else None
    if A == B: return None
    if 'ebsco' in (A, B): return 'ebsco' if month else None
    if 'jstor' in (A, B) and 'web' not in (A, B): return 'jstor' if apart <= 215 else None
    if {A, B} <= MOVED.get(a['publication_source'], set()) and da.year == dt.year: return 'publisher'

def rank(r):
    p = provider(r)
    return (r['publication_source'] == 'International Journal of Ethics', p == 'ebsco', p == 'jstor', p == 'web' and 'review-of' in (r['review_link'] or ''), r['id'])

groups = collections.defaultdict(list)
for r in c.execute("select * from reviews where coalesce(entry_type,'')<>'symposium' and reviewer_last_name<>''"):
    j = r['publication_source']
    key = r['book_key'] or db.book_words(r['book_title']) + '|'
    if j == 'International Journal of Ethics' or (j == 'Ethics' and (r['publication_date'] or '9') < '1940'):
        j, key = 'Ethics', db.book_words(r['book_title'])[:18]
    groups[j, key, people.fold(r['reviewer_last_name'])].append(r)
drop, n = {}, collections.Counter()
for rows in groups.values():
    rows.sort(key=rank)
    for i, keep in enumerate(rows):
        if keep['id'] in drop: continue
        for r in rows[i + 1:]:
            if r['id'] in drop: continue
            fa, fb = people.fold(keep['reviewer_first_name']), people.fold(r['reviewer_first_name'])
            if fa and fb and fa[0] != fb[0]: continue
            k = why(keep, r)
            if k: drop[r['id']] = (keep, r, k); n[k, keep['publication_source']] += 1
print(len(drop), 'rows;', collections.Counter(k for _, _, k in drop.values()))
for (k, j), m in n.most_common(30): print('  ', m, k, j)
if '--show' in sys.argv:
    import random; random.seed(5)
    by = collections.defaultdict(list)
    for v in drop.values(): by[v[2]].append(v)
    for k, v in by.items():
        for a, b, _ in random.sample(v, min(12, len(v))):
            print(k, '|', a['book_title'][:45], '/', b['book_title'][:45], '|', a['reviewer_first_name'], a['reviewer_last_name'], '/', b['reviewer_first_name'], '|', a['publication_date'], b['publication_date'], '|', a['review_link'][-34:], b['review_link'][-34:])
if '--apply' in sys.argv:
    with c:
        for rid, (keep, r, k) in drop.items():
            better = {f: r[f] for f in ('subfield_primary', 'subfield_secondary', 'access_type', 'language', 'book_author_first_name',
                                        'review_summary') if r[f] and not keep[f]}
            if len(r['reviewer_first_name'] or '') > len(keep['reviewer_first_name'] or ''): better['reviewer_first_name'] = r['reviewer_first_name']
            for f, v in better.items(): c.execute(f"update reviews set {f}=? where id=?", (v, keep['id']))
            if r['doi']: c.execute("insert or ignore into excluded_dois (doi,reason) values (?,?)", (r['doi'].lower(), f"Duplicate of review {keep['id']}"))
            if address(r) != address(keep): c.execute("insert or ignore into excluded_links (review_link,reason) values (?,?)", (r['review_link'], f"Duplicate of review {keep['id']}"))
            c.execute("delete from reviews where id=?", (rid,))
    print('removed')
