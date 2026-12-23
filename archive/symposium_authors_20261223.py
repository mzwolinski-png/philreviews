"""One-off, 2026-12-23: authors' own précis and replies missing from symposia we hold.

Candidates (gap.json) came from Crossref: same journal, contributor is the
book's author, title says précis/reply/response. Taken when volume and issue
match the symposium's; the rest were settled by hand below.
Usage: python3 archive/symposium_authors_20261223.py gap.json reviews.db [--apply]
"""
import json, re, sqlite3, sys, unicodedata
sys.path.insert(0, '.')
import db

# Different issue in Crossref (or no issue in the group's key) but the same symposium.
YES = set("""10.1017/s0012217323000379 10.1017/s0012217320000311 10.1080/01916599.2022.2059842
10.1080/01916599.2022.2064680 10.1080/01916599.2023.2275107 10.1080/01916599.2023.2245717
10.1080/01916599.2024.2307762 10.1080/01916599.2024.2322847 10.1080/01916599.2024.2355439
10.1080/01916599.2024.2322853 10.1080/01916599.2025.2520696 10.1080/01916599.2026.2724747
10.1080/0020174x.2022.2121080 10.1080/0020174x.2023.2298866 10.1080/09672559.2026.2754642
10.1080/20403313.2021.1930376 10.1007/s11016-018-0322-2 10.1007/s11016-018-0332-0
10.1007/s11016-018-0341-z 10.1007/s11016-019-00453-7 10.1007/s11098-022-01813-6
10.1111/j.1933-1592.2007.00104.x 10.1111/j.1933-1592.2007.00106.x 10.1111/j.1933-1592.2007.00108.x""".split())
# A correction notice; handled separately below; or not part of the symposium.
NO = set("""10.1007/s11406-022-00530-y 10.2307/2653522 10.2307/2653527 10.2307/2653635 10.2307/2653642
10.2307/2653643 10.2307/2102895 10.1353/pew.2022.0029""".split())
# Refused in June as "not a book review"; replies in a symposium we list belong with it.
RESTORE = {'10.1007/s11098-020-01551-7', '10.1007/s11098-020-01552-6', '10.1007/s11098-020-01553-5'}

def clean(t): return re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', '', t)).strip()

def label(title, many):
    t = clean(title)
    if re.search(r'pr[eé]cis', t, re.I): return 'Précis'
    m = re.search(r"\b(?:[Rr]eply|[Rr]eplies|[Rr]esponses?) to ((?:[A-Z][\w'’.-]+(?:,? (?:and |& )?|$))+)$", t)
    who = m and m.group(1).strip()
    if many and who and not re.search(r'Critics|Comment|Review|Symposium', who): return f"Author's Reply to {who}"
    return "Author's Reply"

def main(path, dbpath, apply):
    c = sqlite3.connect(dbpath); c.row_factory = sqlite3.Row
    cand, seen = [], set()
    for g, _, _, _, doi, title, _, year, vol, iss, _, _ in json.load(open(path)):
        if doi in NO or doi in seen: continue
        parts = g.split('|')
        if doi not in YES and (str(vol), str(iss)) != tuple((parts + ['', ''])[2:4]): continue
        seen.add(doi); cand.append((g, doi, title))
    n = {}
    for g, doi, t in cand:
        if not re.search('pr[eé]cis', t, re.I): n[g] = n.get(g, 0) + 1
    out = []
    for g, doi, title in cand:
        rows = c.execute("select * from reviews where symposium_group=? order by id", (g,)).fetchall()
        assert rows, g
        if c.execute("select 1 from reviews where lower(doi)=?", (doi,)).fetchone(): continue
        if doi not in RESTORE and c.execute("select 1 from excluded_dois where lower(doi)=?", (doi,)).fetchone():
            print('excluded, skipped', doi, title); continue
        roles = [db.split_symposium_label(r['book_title'])[1] for r in rows]
        lab = label(title, n.get(g, 0) + sum('Reply' in x for x in roles) > 1)
        # PPR 2001-2010 has both a JSTOR and a Wiley DOI for one piece.
        if lab in roles and lab in ('Précis', "Author's Reply"): 
            print('already there', doi, clean(title), '|', [(r['doi'], r['contribution_title']) for r in rows if db.split_symposium_label(r['book_title'])[1] == lab]); continue
        s = next((r for r in rows if not db.split_symposium_label(r['book_title'])[1]), rows[0])
        book = db.split_symposium_label(s['book_title'])[0].rstrip('*')
        out.append((f"{book} [{lab}]", s['book_author_first_name'], s['book_author_last_name'],
                    s['book_author_first_name'], s['book_author_last_name'], s['publication_source'],
                    s['publication_date'], 'https://doi.org/' + doi, s['access_type'], doi, 'symposium', g,
                    s['subfield_primary'], s['subfield_secondary'], s['language'], 1))
    for o in out: print('ADD', o[0], '|', o[3], o[4], '|', o[5], o[6], o[9])
    print(len(out), 'rows,', len({o[11] for o in out}), 'symposia')
    if apply:
        with c:
            c.executemany("delete from excluded_dois where lower(doi)=?", [(o[9],) for o in out])
            c.executemany("""insert into reviews (book_title,book_author_first_name,book_author_last_name,
              reviewer_first_name,reviewer_last_name,publication_source,publication_date,review_link,access_type,doi,
              entry_type,symposium_group,subfield_primary,subfield_secondary,language,reviewed)
              values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", out)

main(sys.argv[1], sys.argv[2], '--apply' in sys.argv)
