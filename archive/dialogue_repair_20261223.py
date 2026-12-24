"""One-off, 2026-12-23: Dialogue entries whose title or author the publisher's own title contradicts.
Usage: python3 archive/dialogue_repair_20261223.py suspects.json read.json reviews.db [--read | --apply]"""
import difflib, json, re, sqlite3, sys, unicodedata
sys.path[:0] = ['.', 'scripts']
import crossref_scraper as cs
S = json.load(open(sys.argv[1])); c = sqlite3.connect(sys.argv[3], timeout=60); c.row_factory = sqlite3.Row
k = lambda s: re.sub(r'[^a-z0-9]+', '', unicodedata.normalize('NFKD', (s or '').replace('ß', 'ss').replace('œ', 'oe').replace('æ', 'ae').replace('Æ', 'AE')).encode('ascii', 'ignore').decode().lower())
if '--read' in sys.argv:
    import anthropic
    from concurrent.futures import ThreadPoolExecutor
    SYS = re.search(r'SYS="""(.*?)"""', open('/private/tmp/claude-502/s/508272833160/scratchpad/read872.py').read(), re.S).group(1); cl = anthropic.Anthropic()
    def ask(b):
        m = '\n'.join(f"{i}. [Dialogue; reviewer: {S[i][5]}] {S[i][6]}" for i in b)
        for _ in range(3):
            try:
                t = ''.join(x.text for x in cl.messages.create(model='claude-sonnet-5-5', max_tokens=8000, system=SYS, messages=[{'role': 'user', 'content': m}]).content if x.type == 'text')
                return json.loads(t[t.index('['):t.rindex(']') + 1])
            except Exception as e: err = e
        print('failed', b, err); return []
    with ThreadPoolExecutor(5) as ex: A = {str(a['n']): a for r in ex.map(ask, [range(i, min(i + 15, len(S))) for i in range(0, len(S), 15)]) for a in r}
    json.dump(A, open(sys.argv[2], 'w'), ensure_ascii=False)
A = json.load(open(sys.argv[2])); up = []; same = nothing = 0
for i, s in enumerate(S):
    a = A.get(str(i)); r = c.execute('select * from reviews where id=?', (s[1],)).fetchone()
    if not a or not r or a['kind'] != 'review' or '#' in r['review_link']: nothing += 1; continue
    good = [b for b in a['books'] if b['people'] and k(b['title']) in k(s[6]) and all(k(g + l) in k(s[6]) or k(l + g) in k(s[6]) or k(l) in k(s[6]) and len(k(l)) > 3 for g, l in b['people'])]
    if not good: nothing += 1; continue
    T, L = k(r['book_title']), k(r['book_author_last_name'])
    def fits(b):
        t = k(b['title']); names = [k(l) for _, l in b['people']]
        return (L and any(L == n or L.endswith(n) or n.endswith(L) or difflib.SequenceMatcher(None, L, n).ratio() > .8 for n in names)
                and (t[:14] == T[:14] or t in T or T in t and len(T) > 8 or difflib.SequenceMatcher(None, t, T).ratio() > .6))
    broken = re.search(r"[a-zé][A-Z]{2,}|[a-zéè][A-Z](?![A-Z])[a-z]|\bPp\.|\d pages|University Press|Translated by|Collection «", re.sub(r'\b(?:Mc|Mac|De|Le|La|Du|Di)(?=[A-Z])', '', r['book_title']))
    m = next((b for b in good if fits(b)), None)
    if m and not broken: same += 1; continue
    m = m or good[0]
    ps = [(cs.name_case(g or ''), cs.name_case(l)) for g, l in m['people'] if l]
    first = (', '.join(f'{g} {l}'.strip() for g, l in ps[:-1]) + ' and ' if len(ps) > 1 else '') + ps[-1][0]
    # "Platon: Les Lois / Luc Brisson" and collected works: the held form serves better
    if (not broken and ':' in r['book_title'] and k(ps[-1][1]) in k(r['book_title'].split(':')[0]) or r['book_title'].startswith(('The Collected Papers of Bertrand', 'The Works of Will', 'Computing and Logic', 'Questions Disp', 'Karl Leonard Rein', 'Meditations', 'Thomas D'))
            and not r['book_title'].startswith('Meditations')): continue
    up.append((m['title'].strip(' .,'), first.strip(), ps[-1][1], r['id'], r['book_title'], r['book_author_first_name'], r['book_author_last_name'], s[0]))
print(len(S), 'suspects:', same, 'agree,', nothing, 'nothing to go on,', len(up), 'to correct')
for u in up: print('  ', u[4][:55], '/', u[5], u[6], '->', u[0][:70], '/', u[1], u[2])
if '--apply' in sys.argv:
    with c: c.executemany('update reviews set book_title=?,book_author_first_name=?,book_author_last_name=? where id=?', [u[:4] for u in up])
