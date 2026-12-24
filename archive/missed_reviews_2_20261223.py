"""One-off, 2026-12-23: reviews the scanner's present rules accept but never collected,
their citations read by Claude and held to the publisher's own words.
Usage: python3 archive/missed_reviews_2_20261223.py sift2.json read.json reviews.db [--apply]"""
import collections as C, difflib, html, json, re, sqlite3, sys, unicodedata
sys.path[:0] = ['.', 'scripts']
import crossref_scraper as cs, db, people
f = people.fold
o = [x for x in json.load(open(sys.argv[1])) if x[0] == 'oldrule']; A = json.load(open(sys.argv[2]))
c = sqlite3.connect(sys.argv[3], timeout=60); c.row_factory = sqlite3.Row
sim = lambda a, b: difflib.SequenceMatcher(None, a, b, autojunk=False).ratio()
W = lambda t: db.book_words(db.split_symposium_label(t or '')[0])
def titles(a, b):
    a, b = W(a), W(b)
    return a == b or min(len(a), len(b)) >= 8 and (a.startswith(b[:34]) or b.startswith(a[:34]) or sim(a, b) > .86)
FIX = {'Karma Lekshe': 'Karma Leskshe'}
def case(t):
    t = re.sub(r'\s+', ' ', t).strip(' .,')
    return t.title().replace("'S", "'s").replace('’S', '’s') if t.isupper() and len(t) > 6 else t
def joined(ps):
    ps = [(cs.name_case(FIX.get(g, g) or ''), cs.name_case(l or '')) for g, l in ps if (l or '').strip()]
    if not ps: return '', ''
    head = [f'{g} {l}'.strip() for g, l in ps[:-1]]
    return ((', '.join(head) + ' and ' if head else '') + ps[-1][0]).strip(), ps[-1][1]
rows, left = [], C.defaultdict(list)
for k, a in A.items():
    src, item = o[int(k)][1], o[int(k)][5]; raw = re.sub(r'\s+', ' ', re.sub('<[^>]+>', ' ', html.unescape(item['title'][0]))); doi = item['DOI'].lower()
    if a['kind'] != 'review' or not a['books']: left['not a review'].append(raw[:80]); continue
    if 'Symbolic Logic' in src and re.search(r'\bvol\.|\bpp\.|Journal|arXiv|Archive', raw, re.I): left['reviews a paper'].append(raw[:80]); continue
    if c.execute('select 1 from reviews where lower(doi)=? union select 1 from excluded_dois where lower(doi)=?', (doi, doi)).fetchone(): left['held or excluded'].append(raw[:80]); continue
    rev = joined([(p.get('given', ''), p.get('family') or p.get('name') or '') for p in item.get('author', [])])
    d = ((item.get('issued') or {}).get('date-parts') or [[None]])[0]
    if not d or not d[0]: left['no date'].append(raw[:80]); continue
    date = '%04d-%02d-%02d' % tuple((d + [1, 1])[:3])
    for n, b in enumerate(a['books'], 1):
        if not b['people']: left['no author named'].append((src, b['title'][:70], rev[1], doi)); continue
        au = joined(b['people'])
        rows.append(dict(book_title=case(b['title']), book_author_first_name=au[0], book_author_last_name=au[1], reviewer_first_name=rev[0], reviewer_last_name=rev[1], publication_source=src,
                         publication_date=date, review_link='https://doi.org/' + item['DOI'] + (f'#book{n}' if n > 1 else ''), doi=doi if n == 1 else '', access_type=cs._access_type_from_license(item) or '',
                         entry_type='review', symposium_group='', _v=(item.get('volume') or '', item.get('issue') or ''), _p=item.get('page') or '', _raw=raw))
# the same review already held under another address
held = C.defaultdict(list)
for r in c.execute("select * from reviews where publication_date>='2008'"): held[r['publication_source']].append(r)
new, moved, same = [], [], []
for r in rows:
    y = int(r['publication_date'][:4]); hit = None
    for h in held[r['publication_source']]:
        if abs(int(h['publication_date'][:4] or 0) - y) > 2 or not titles(h['book_title'], r['book_title']): continue
        a, b = f(h['reviewer_last_name']), f(r['reviewer_last_name'])
        if a == b or not a or (a and b and (a.split()[-1] == b.split()[-1] or sim(a, b) > .8)): hit = h; break
    if not hit: new.append(r)
    elif 'ebsco' in (hit['review_link'] or '') and r['doi']: moved.append((r, hit))
    else: same.append((r, hit))
# symposia, each taken whole from the publisher's page range
RP, CR = 'The Review of Politics', 'Critical Review of International Social and Political Philosophy'
SYMPOSIA = [  # journal, year, volume, issue, first page, last page, title, author first, last
 (RP, 2017, '79', '3', 475, 493, 'Leo Strauss and the Recovery of Medieval Political Philosophy', 'Joshua', 'Parens'),
 (RP, 2017, '79', '4', 675, 694, 'Modernity and Its Discontents: Making and Unmaking the Bourgeois from Machiavelli to Bellow', 'Steven B.', 'Smith'),
 (RP, 2018, '80', '1', 115, 135, "Sophistry and Political Philosophy: Protagoras' Challenge to Socrates", 'Robert C.', 'Bartlett'),
 (RP, 2018, '80', '3', 511, 532, 'Mere Civility: Disagreement and the Limits of Toleration', 'Teresa M.', 'Bejan'),
 (RP, 2019, '81', '4', 643, 671, "Liberalism's Religion", 'Cécile', 'Laborde'),
 (RP, 2020, '82', '1', 123, 144, "Hobbes's Kingdom of Light: A Study of the Foundations of Modern Political Philosophy", 'Devin', 'Stauffer'),
 (RP, 2020, '82', '4', 618, 641, "Nietzsche's Unfashionable Observations", 'Jeffrey', 'Church'),
 (RP, 2021, '83', '3', 398, 417, 'The Challenge of Nietzsche: How to Approach His Thought', 'Jeremy', 'Fortier'),
 (RP, 2022, '84', '1', 106, 124, 'Transnational Cosmopolitanism: Kant, Du Bois, and Justice as a Political Craft', 'Inés', 'Valdez'),
 (RP, 2022, '84', '2', 252, 275, 'Auch eine Geschichte der Philosophie', 'Jürgen', 'Habermas'),
 (RP, 2022, '84', '3', 422, 444, 'In the Shadow of Justice: Postwar Liberalism and the Remaking of Political Philosophy', 'Katrina', 'Forrester'),
 (RP, 2022, '84', '4', 592, 612, 'The Climate of History in a Planetary Age', 'Dipesh', 'Chakrabarty'),
 (RP, 2023, '85', '1', 98, 115, 'Leo Strauss on Democracy, Technology, and Liberal Education', 'Timothy W.', 'Burns'),
 (RP, 2023, '85', '2', 241, 258, 'Political Corruption: The Internal Enemy of Public Institutions', 'Emanuela Ceva and Maria Paola', 'Ferretti'),
 ('Philosophy and Phenomenological Research', 2020, '101', '2', 470, 502, 'Attention, Not Self', 'Jonardon', 'Ganeri'),
 ('Philosophy and Phenomenological Research', 2021, '103', '1', 217, 250, "Plato's Moral Psychology: Intellectualism, the Divided Soul, and the Desire for Good", 'Rachana', 'Kamtekar'),
 (CR, 2018, '21', '6', 767, 817, 'A Political Theory of Territory', 'Margaret', 'Moore'),
 (CR, 2021, '24', '7', 1048, 1099, 'De-Moralizing Gay Rights', 'Cyril', 'Ghosh'),
 ('Religious Studies', 2024, '60', '3', 468, 506, 'Minding Creation: Theological Panpsychism and the Doctrine of Creation', 'Joanna', 'Leidenhag'),
 ('Religious Studies', 2024, '60', '3', 507, 533, 'A Hidden Wisdom: Medieval Contemplatives on Self-Knowledge, Reason, Love, Persons, and Immortality', 'Christina', 'Van Dyke'),
 ('Philosophia', 2021, '49', '2', 513, 583, "Nietzsche's Constructivism: A Metaphysics of Material Objects", 'Justin', 'Remhof'),
 ('The Philosophical Forum', 2022, '53', '3', 135, 162, 'Richard Rorty: Outgrowing Modern Nihilism', 'Tracy', 'Llanera'),
 ('European Journal of Philosophy', 2018, '26', '2', 854, 888, "The Activity of Being: An Essay on Aristotle's Ontology", 'Aryeh', 'Kosman'),
 ('European Journal of Philosophy', 2018, '26', '4', 1410, 1434, 'How to Do Things with Pornography', 'Nancy', 'Bauer'),
 ('Journal of Philosophy of Education', 2023, '57', '2', 369, 443, 'The Main Enterprise of the World: Rethinking Education', 'Philip', 'Kitcher'),
 ('Studies in Philosophy and Education', 2022, '41', '3', 363, 388, "Wim Wenders's Road Movie Philosophy: Education Without Learning", 'René V.', 'Arcilla'),
 ('Mind & Language', 2025, '40', '3', 306, 340, 'Mental Imagery: Philosophy, Psychology, Neuroscience', 'Bence', 'Nanay'),
]
KEEP_GROUP = {'Mind & Language': 'Mind &amp; Language|2025|40|3', 'The Philosophical Forum': 'The Philosophical Forum|2022|53|3'}
items = json.load(open('/private/tmp/claude-502/s/508272833160/scratchpad/symitems.json'))
raw = lambda i: re.sub(r'\s+', ' ', re.sub('<[^>]+>', ' ', html.unescape((i.get('title') or [''])[0]))).strip()
first = lambda i: int((re.match(r'\d+', i.get('page') or '') or [0])[0])
last = lambda s: (f(s).split() or [''])[-1]
ISSN = {}
sym, update, indois, taken = [], [], set(), set()
for j, y, v, n, a, b, title, af, al in SYMPOSIA:
    pcs = []
    for i in items.values():
        if i.get('volume') == v and i.get('issue') == n and a <= first(i) <= b and i.get('author'): pcs.append(i)
    # several journals share a volume and issue number: keep the publisher prefix of the right one
    pre = {RP: '10.1017/s003467', CR: '10.1080/13698230', 'Philosophy and Phenomenological Research': '10.1111/phpr', 'Religious Studies': '10.1017/s003441', 'Philosophia': '10.1007/s11406', 'The Philosophical Forum': '10.1111/phil',
           'European Journal of Philosophy': '10.1111/ejop', 'Journal of Philosophy of Education': '10.1093/jopedu', 'Studies in Philosophy and Education': '10.1007/s11217', 'Mind & Language': '10.1111/mila'}[j]
    pcs = sorted((i for i in pcs if i['DOI'].lower().startswith(pre)), key=lambda i: (first(i), i['DOI']))
    group = KEEP_GROUP.get(j) or f"{j}|{y}|{v}|{n}|{re.sub(r'[^a-z0-9]+', '-', f(re.split(':', title)[0])).strip('-')[:40]}"
    authors = {last(al)} | ({'ceva'} if 'Ceva' in af else set()); others = [first(i) for i in pcs if last(i['author'][-1].get('family')) not in authors]
    line = []
    for i in pcs:
        rf, rl = joined([(p.get('given', ''), p.get('family') or '') for p in i['author']]); t = raw(i); own = last(rl) in authors
        intro = lambda x: bool(re.match(r'(Introduction\b|.*\bintroduction to\b)', raw(x), re.I))
        if own:
            before = [x for x in pcs if first(x) < first(i) and last(x['author'][-1].get('family')) not in authors and not intro(x)]
            lab = 'Précis' if re.search(r'pr[ée]cis|overview', t, re.I) or not before else "Author's Reply"
        else: lab = 'Introduction' if intro(i) else ''
        doi = i['DOI'].lower(); indois.add(doi)
        h = c.execute('select * from reviews where lower(doi)=?', (doi,)).fetchone()
        if not h:
            h = next((r for r in held[j] if r['id'] not in taken and (not r['doi'] or r['doi'].startswith('10.2307/')) and last(r['reviewer_last_name']) == last(rl) and abs(int(r['publication_date'][:4]) - y) <= 1
                      and (last(r['book_author_last_name']) in authors or f(r['book_title'])[:30] in f(t))), None)
        full = title + (f' [{lab}]' if lab else ''); line.append((rl, i.get('page'), lab, h['id'] if h else 'new'))
        d = (((i.get('issued') or {}).get('date-parts') or [[y]])[0] + [1, 1])[:3]
        if h: taken.add(h['id']); update.append((full, af, al, group, h['id']))
        else: sym.append(dict(book_title=full, book_author_first_name=af, book_author_last_name=al, reviewer_first_name=rf, reviewer_last_name=rl, publication_source=j, publication_date='%04d-%02d-%02d' % tuple(d),
                              review_link='https://doi.org/' + i['DOI'], doi=doi, access_type=cs._access_type_from_license(i) or '', entry_type='symposium', symposium_group=group))
    print('SYM', j[:24], y, title[:44], line)
out, fixed = [], []
for r in new:
    if r['review_link'].split('doi.org/')[-1].split('#')[0].lower() in indois: continue
    if f(r['reviewer_last_name']) and f(r['reviewer_last_name']) == f(r['book_author_last_name']): print('   author as reviewer, left out:', r['book_title'][:60]); continue
    # held under the review's headline: the row is there, its title is not
    h = None if '#book' in r['review_link'] else next((h for h in held[r['publication_source']] if h['id'] not in taken and last(h['reviewer_last_name']) == last(r['reviewer_last_name']) and last(r['reviewer_last_name'])
              and abs(int(h['publication_date'][:4] or 0) - int(r['publication_date'][:4])) <= 1 and len(f(h['book_title'])) > 7 and f(h['book_title'])[:40] in f(r['_raw'])), None)
    if h: fixed.append((r['book_title'], r['book_author_first_name'], r['book_author_last_name'], h['id'])); print('   title corrected:', h['id'], h['book_title'][:50], '->', r['book_title'][:60]); continue
    out.append({k: v for k, v in r.items() if not k.startswith('_')})
moved = [(r, h) for r, h in moved if h['id'] not in taken]
print(len(out), 'reviews and', len(sym), 'contributions to add;', len(update), 'held rows placed in symposia;', len(fixed), 'titles corrected;', len(moved), 'links;', {k: len(v) for k, v in left.items()})
bad = [r for r in out if re.search(r'\bPp\.|ISBN|University Press|[a-z][A-Z]', r['book_title'] + ' ' + r['book_author_first_name'] + ' ' + r['book_author_last_name'])]
print('look twice:'); [print('  ', r['book_title'][:80], '/', r['book_author_first_name'], r['book_author_last_name']) for r in bad]
if '--apply' in sys.argv:
    with c:
        for r in out + sym: c.execute(f"insert into reviews ({','.join(r)},reviewed) values ({','.join('?' * len(r))},1)", tuple(r.values()))
        c.executemany("update reviews set book_title=?,book_author_first_name=?,book_author_last_name=?,symposium_group=?,entry_type='symposium' where id=?", update)
        c.executemany('update reviews set book_title=?,book_author_first_name=?,book_author_last_name=? where id=?', fixed)
        for r, h in moved: c.execute('update reviews set review_link=?,doi=? where id=?', (r['review_link'], r['doi'], h['id']))
        # four articles in the same issue, filed as reviews of Llanera's book
        for d in ('10.1111/phil.12326', '10.1111/phil.12320', '10.1111/phil.12319', '10.1111/phil.12318'):
            c.execute('delete from reviews where lower(doi)=?', (d,)); c.execute("insert or ignore into excluded_dois (doi,reason) values (?,'article, not a review')", (d,))
        c.execute("update reviews set book_title=replace(book_title,'The Confucian Case','Against Political Equality: The Confucian Case'),book_author_first_name='Tongdong' where symposium_group='The Review of Politics|2021|83|2'")
    print('rows', c.execute('select count(*) from reviews').fetchone()[0])
