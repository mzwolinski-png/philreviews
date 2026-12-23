"""One-off, 2026-12-23: faults seen once every symposium was listed on /symposia. Usage: python3 ... reviews.db"""
import re, sqlite3, sys
sys.path[:0] = ['.', 'scripts']
import db
c = sqlite3.connect(sys.argv[1]); c.row_factory = sqlite3.Row
def q(sql, *a):
    n = c.execute(sql, a).rowcount; print(n, sql[:100], a[:2])
with c:
    q("update reviews set entry_type='symposium' where symposium_group<>'' and coalesce(entry_type,'')='review'")
    for r in c.execute("select id,book_title from reviews where symposium_group<>'' and (book_title like '%Press%, 20__)%')").fetchall():
        q("update reviews set book_title=? where id=?", re.sub(r" \([^()]*Press[^()]*, 20\d\d\)", "", r['book_title']), r['id'])
    q("update reviews set book_author_last_name='Shafer-Landau' where book_author_last_name='Shafer-landau'")
    q("update reviews set reviewer_last_name='Shafer-Landau' where reviewer_last_name='Shafer-landau'")
    for group, title in (('Journal of Moral Philosophy|2013|10|4', 'The Political Philosophy of T. M. Scanlon'),
                         ('Metaphilosophy|2011|42|4', 'The Work of Christine M. Korsgaard'),
                         ('Economics and Philosophy|2006|22|1', 'Globalization and Justice'),
                         ('Metaphilosophy|2005|36|5', 'Joseph Margolis'),
                         ('Economics and Philosophy|2002|18|2', 'Explanations and Social Ontology')):
        q("update reviews set book_title=? where symposium_group=?", title, group)
    q("""update reviews set book_title='The Construction of Social Reality', book_author_first_name='John R.',
         book_author_last_name='Searle' where symposium_group='Philosophy of the Social Sciences|1998|28|1'""")
    q("""update reviews set book_title='Why Machines Will Never Rule the World: Artificial Intelligence without Fear',
         book_author_first_name='Jobst Landgrebe and Barry', book_author_last_name='Smith'
         where book_title like 'Why Machines Will Never Rule the World%'""")
    q("update reviews set entry_type='symposium', symposium_group='Philosophical Books|2007|can-god-be-free' where id in (112526,112596)")
    # Filed as symposia by issue; in fact separate reviews
    q("""update reviews set book_title='School Choice and Social Justice', book_author_first_name='Harry',
         book_author_last_name='Brighouse', entry_type='review', symposium_group='', contribution_title=null where id=52388""")
    q("""update reviews set book_title='Morality and Our Complicated Form of Life: Feminist Wittgensteinian Metaethics',
         book_author_first_name='Peg', book_author_last_name="O'Connor", entry_type='review', symposium_group='',
         contribution_title=null where id=52109""")
    q("delete from reviews where id=56205")   # the same Hypatia review, reviewer misread as "Nehon"
    q("""update reviews set book_title='Political Solidarity', book_author_first_name='Sally J.',
         book_author_last_name='Scholz', entry_type='review', symposium_group='', contribution_title=null where id=52110""")
    q("""insert into reviews (book_title,book_author_first_name,book_author_last_name,reviewer_first_name,reviewer_last_name,
         publication_source,publication_date,review_link,access_type,doi,entry_type,symposium_group,subfield_primary,
         subfield_secondary,language,reviewed) select 'Democracy and the Political Unconscious','Noëlle','McAfee',
         reviewer_first_name,reviewer_last_name,publication_source,publication_date,review_link||'#book2',access_type,'',
         'review','',subfield_primary,subfield_secondary,language,1 from reviews where id=52110""")
    q("update reviews set entry_type='review', symposium_group='', contribution_title=null where id in (52108,52389,52390,52391,52392)")
# Pieces lying loose beside their own symposium: same book, same journal, same issue.
# Left alone: reviews of the book in another issue of that journal.
LOOSE = (5014,5093,5139,22457,38851,39655,43867,43993,44379,44534,47732,86357,114739,124293,124296,124314,124500,
         124745,125659,135198,137503,142456,148501,168159,172104,175584,191350,193787,209053,209457,209916,220318,
         233028,250042,250935,262637,268385,268441,268442,268469,268493,268835,269222,269270,269734,269809)
def fold(s): return db.book_words(s or '').split()[-1:]
with c:
    c.create_function('bk', 2, lambda t, l: ' '.join(db.book_words(db.split_symposium_label(t)[0]).split()) + '|' + ''.join(fold(l)))
    for rid in LOOSE:
        r = c.execute("select * from reviews where id=?", (rid,)).fetchone()
        near = c.execute("""select * from reviews where symposium_group<>'' and publication_source=? and book_key=?
                            and abs(julianday(publication_date)-julianday(?))<200""",
                         (r['publication_source'], r['book_key'], r['publication_date'])).fetchall()
        groups = {x['symposium_group'] for x in near}
        assert len(groups) == 1, (rid, groups)
        author = fold(r['reviewer_last_name']) == fold(r['book_author_last_name'])
        label = db.split_symposium_label(r['book_title'])[1]
        twin = [x for x in near if fold(x['reviewer_last_name']) == fold(r['reviewer_last_name'])]
        if twin and (not r['doi'] or not author):
            print('TWIN', rid, r['reviewer_last_name'], r['doi'], r['review_link'][:60], '<->', [(x['id'], x['doi'], x['book_title'][-22:]) for x in twin])
            if not r['doi']: q("delete from reviews where id=?", rid)
            continue
        title = r['book_title'] + (' [Précis]' if author and not label else '')
        q("update reviews set entry_type='symposium', symposium_group=?, book_title=? where id=?", groups.pop(), title, rid)
