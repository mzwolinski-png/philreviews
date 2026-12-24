"""One-off, 2026-12-23: reviews skipped because the citation sat in the subtitle field,
and the recent symposia found among them, completed from Crossref.
Usage: python3 archive/missed_reviews_20261223.py sift2.json reviews.db [--apply]"""
import html, json, re, sqlite3, sys, time
sys.path[:0] = ['.', 'scripts']
import requests
import crossref_parsing as cp, crossref_scraper as cs, db

T, A = '10.1080/', '10.1093/analys/'
P, R, I = 'Précis', "Author's Reply", 'Introduction'
SYMPOSIA = [  # title, first, last, group, {doi: label}
 ("The Entanglement: How Art and Philosophy Make Us What We Are", 'Alva', 'Noë', 'Analysis|86|4|the-entanglement',
  {A+'anag045': P, A+'anag046': '', A+'anag047': '', A+'anag048': '', A+'anag049': R}),
 ("Moral Articulation: On the Development of New Moral Concepts", 'Matthew', 'Congdon', 'Analysis|2026|moral-articulation',
  {A+'anag060': P, A+'anag056': '', A+'anag057': '', A+'anag058': '', A+'anag059': R}),
 ("Time and the World: Every Thing and Then Some", 'M. Oreste', 'Fiocco', 'Analysis|2026|time-and-the-world',
  {A+'anag002': P, A+'anag004': '', A+'anag005': '', A+'anag006': '', A+'anag007': R}),
 ("Freedom and Perfection: German Political Thought from Leibniz to Marx", 'Douglas', 'Moggach', 'History of European Ideas|2026|freedom-and-perfection',
  {T+'01916599.2026.2749272': '', T+'01916599.2026.2749273': '', T+'01916599.2026.2749274': '', T+'01916599.2026.2749275': '', T+'01916599.2026.2749277': R}),
 ("Catastrophic Technology in Cold War Political Thought", 'Caroline', 'Ashcroft', 'History of European Ideas|2026|catastrophic-technology',
  {T+'01916599.2026.2690869': '', T+'01916599.2026.2690870': '', T+'01916599.2026.2690871': '', T+'01916599.2026.2690872': '', T+'01916599.2026.2690874': R}),
 ("Human Empire: Mobility and Demographic Thought in the British Atlantic World, 1500-1800", 'Ted', 'McCormick', 'History of European Ideas|2024|50|4|human-empire',
  {T+'01916599.2023.2282475': I, T+'01916599.2023.2282474': '', T+'01916599.2023.2282463': '', T+'01916599.2023.2277178': '', T+'01916599.2023.2277177': '', T+'01916599.2024.2381974': R}),
 ("Democracy and Empire: Labor, Nature, and the Reproduction of Capitalism", 'Inés', 'Valdez', 'Critical Review of International Social and Political Philosophy|2026|democracy-and-empire',
  {T+'13698230.2026.2645290': I, T+'13698230.2026.2645291': '', T+'13698230.2026.2645292': '', T+'13698230.2026.2645293': '', T+'13698230.2026.2645294': '', T+'13698230.2026.2645295': '', T+'13698230.2026.2645296': R}),
 ("Le pire des maux: Éthique et ontologie du spécisme", 'François', 'Jaquet', 'Dialogue|2026|65|2|le-pire-des-maux',
  {'10.1017/s0012217326101024': I, '10.1017/s001221732610105x': '', '10.1017/s0012217326101036': '', '10.1017/s0012217326101048': '', '10.1017/s0012217326101061': R}),
 ("Mind as Metaphor: A Defence of Mental Fictionalism", 'Adam', 'Toon', 'Philosophical Psychology|2025|39|3|mind-as-metaphor',
  {T+'09515089.2026.2612840': I, T+'09515089.2025.2519317': P, T+'09515089.2025.2527860': '', T+'09515089.2024.2436527': '', T+'09515089.2025.2564324': '', T+'09515089.2025.2606924': R}),
 ("Concepts at the Interface", 'Nicholas', 'Shea', 'Philosophical Psychology|2025|concepts-at-the-interface',
  {T+'09515089.2025.2599889': P, T+'09515089.2025.2605153': '', T+'09515089.2025.2584455': ''}),
]
SKIP = {'10.1515/kant-2024-2017', '10.5325/philrhet.58.4.0418', '10.1177/1477878518774087', '10.1080/00131857.2022.2085554'}
FIX = {  # what no rule could read
 '10.1057/s41296-018-0250-3': ('Anna Triandafyllidou and Tariq', 'Modood'), T+'01445340.2025.2466956': ('Luca Castagnoli and Paolo', 'Fait'),
 T+'01916599.2023.2267063': ('Joan-Pau Rubiés and Neil', 'Safier'), T+'01916599.2026.2680158': ('Gerardo', 'Tocchini'),
 T+'20403313.2026.2675795': ('Serrin', 'Rutledge-Prior'), '10.1093/mind/fzag039': ('Richard', 'Wollheim'), T+'20403313.2026.2753866': ('Sara Brimo and Anne', 'Jacquemet-Gauché'),
 '10.1007/s11406-026-00989-z': ('Vanessa', 'de Harven', 'The Unity of Stoic Metaphysics: Everything Is Something'), T+'01916599.2025.2543999': None,
 T+'00131857.2020.1738919': ('G. M. Mu, K. Dooley and A.', 'Luke', 'Bourdieu and Chinese Education: Inequality, Competition, and Change'), '10.1111/mila.70014': ('Philip', 'Pettit', 'When Minds Converse')}

s = requests.Session(); s.headers['User-Agent'] = 'PhilReviews/2.0 (+https://philreviews.org)'
sc = cs.CrossrefReviewScraper()
c = sqlite3.connect(sys.argv[2], timeout=60); c.row_factory = sqlite3.Row
rows, updates, done = [], [], set()

def fields(e, title, first, last, label='', group=''):
    return dict(book_title=title + (f' [{label}]' if label else ''), book_author_first_name=first, book_author_last_name=last,
                reviewer_first_name=e['Reviewer First Name'], reviewer_last_name=e['Reviewer Last Name'], publication_source=html.unescape(e['Publication Source']),
                publication_date=e['Publication Date'], review_link=e['Review Link'], access_type=e.get('Access Type') or '', doi=e['DOI'].lower(),
                entry_type='symposium' if group else 'review', symposium_group=group)

for title, first, last, group, pieces in SYMPOSIA:
    for doi, label in pieces.items():
        done.add(doi)
        r = s.get('https://api.crossref.org/works/' + doi, timeout=60); time.sleep(.7)
        if r.status_code != 200: print('   not on Crossref', doi); continue
        i = r.json()['message']; a = (i.get('author') or [{}])
        d = (i['issued']['date-parts'][0] + [1, 1])[:3]
        names = [cs.name_case(x.get('given', '')) + ' ' + cs.name_case(x.get('family', '')) for x in a[:-1]]
        e = {'Reviewer First Name': (', '.join(names) + ' and ' if names else '') + cs.name_case(a[-1].get('given', '')), 'Reviewer Last Name': cs.name_case(a[-1].get('family', '')),
             'Publication Source': group.split('|')[0], 'Publication Date': '%04d-%02d-%02d' % tuple(d), 'Review Link': 'https://doi.org/' + i['DOI'],
             'DOI': i['DOI'], 'Access Type': cs._access_type_from_license(i)}
        f = fields(e, title, first, last, label, group)
        held = c.execute("select id from reviews where lower(doi)=?", (doi.lower(),)).fetchone()
        if held: updates.append((f, held['id']))
        else: rows.append(f)
for why, src, kind, title, _, item in json.load(open(sys.argv[1])):
    doi = item['DOI'].lower()
    if why != 'newrule' or doi in done or doi in SKIP or src.startswith('Archiv'): continue
    item['reference-count'] = item.get('references-count', 0); item.setdefault('URL', 'https://doi.org/' + item['DOI'])
    e = sc.extract_review(item)
    if not e or c.execute("select 1 from reviews where lower(doi)=?", (doi,)).fetchone(): print('   left out', doi, title); continue
    fix = FIX.get(doi) or ()
    rows.append(fields(e, fix[2] if len(fix) > 2 else e['Book Title'], *(fix[:2] or (e['Book Author First Name'], e['Book Author Last Name']))))
print(len(rows), 'to add,', len(updates), 'held rows moved into a symposium;', sum(bool(r['symposium_group']) for r in rows), 'of the new ones are contributions')
print('no author:', [(r['book_title'], r['doi']) for r in rows if not r['book_author_last_name']])
if '--apply' in sys.argv:
    with c:
        for f, rid in updates:
            c.execute("update reviews set book_title=?,book_author_first_name=?,book_author_last_name=?,entry_type='symposium',symposium_group=? where id=?",
                      (f['book_title'], f['book_author_first_name'], f['book_author_last_name'], f['symposium_group'], rid))
        # Swingen's piece is held under an earlier DOI for the same text
        c.execute("delete from reviews where lower(doi)='10.1080/01916599.2023.2282468'")
        for f in rows:
            c.execute(f"insert into reviews ({','.join(f)},reviewed) values ({','.join('?' * len(f))},1)", tuple(f.values()))
        c.execute("insert or ignore into excluded_dois (doi,reason) values ('10.1080/01916599.2023.2282468','Duplicate of 10.1080/01916599.2023.2277177')")
