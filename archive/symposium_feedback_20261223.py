"""One-off, 2026-12-23: errors found on symposium pages. Usage: python3 archive/symposium_feedback_20261223.py reviews.db"""
import sqlite3, sys
c = sqlite3.connect(sys.argv[1]); c.row_factory = sqlite3.Row
PPR = 'Philosophy and Phenomenological Research'
def q(sql, *a):
    n = c.execute(sql, a).rowcount
    print(n, sql[:90].replace('\n', ' '), a[:2]); return n
def remove(rid, why):
    r = c.execute("select * from reviews where id=?", (rid,)).fetchone()
    q("insert into rejection_log (review_id,book_title,book_author,publication_source,doi,note) values (?,?,?,?,?,?)",
      rid, r['book_title'], f"{r['book_author_first_name']} {r['book_author_last_name']}", r['publication_source'], r['doi'], why)
    if r['doi']: q("insert or ignore into excluded_dois (doi,reason) values (?,?)", r['doi'].lower(), why)
    q("insert or ignore into excluded_links (review_link,reason) values (?,?)", r['review_link'], why)
    q("delete from reviews where id=?", rid)
def add(title, af, al, rf, rl, date, doi, group, like):
    s = c.execute("select * from reviews where id=?", (like,)).fetchone()
    q("""insert into reviews (book_title,book_author_first_name,book_author_last_name,reviewer_first_name,
         reviewer_last_name,publication_source,publication_date,review_link,access_type,doi,entry_type,symposium_group,
         subfield_primary,subfield_secondary,language,reviewed) values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,1)""",
      title, af, al, rf, rl, PPR, date, 'https://doi.org/' + doi, s['access_type'], doi, 'symposium', group,
      s['subfield_primary'], s['subfield_secondary'], s['language'])
if '--slug' in sys.argv:   # after build_books.rebuild(): an address without "precis of part one"
    old, new = [f'moral-relativism-and-moral-objectivity-{x}harman' for x in ('precis-of-part-one-', '')]
    with c:
        q("delete from book_slug_redirects where old_slug=?", new)
        q("update book_slug_redirects set new_slug=? where new_slug=?", new, old)
        q("update books set slug=? where slug=?", new, old)
        q("insert into book_slug_redirects values (?,?)", old, new)
    sys.exit()
with c:
    # Wright, Truth and Objectivity
    g = PPR + '|1996|56|4'
    add('Truth and Objectivity [Précis]', 'Crispin', 'Wright', 'Crispin', 'Wright', '1996-12-01', '10.2307/2108286', g, 52956)
    add("Truth and Objectivity [Author's Reply]", 'Crispin', 'Wright', 'Crispin', 'Wright', '1996-12-01', '10.2307/2108293', g, 52956)
    remove(52954, 'Article, not part of the Truth and Objectivity symposium')
    q("update review_holds set resolved=1 where review_id=52954")
    q("update reviews set book_author_last_name='Wright' where id=259994")
    q("update reviews set reviewer_first_name='J. T.', reviewer_last_name='Whyte' where id=22061")
    q("delete from reviews where id=276333")   # the same BJPS review, by a database link
    # Strawson, Mental Reality: its own symposium in the McDowell issue, filed under essay titles
    g = PPR + '|1998|58|2|mental-reality'
    q("update reviews set book_title='Mental Reality', entry_type='symposium', symposium_group=?, contribution_title=null where id in (61190,61229,61429,61466)", g)
    add('Mental Reality [Précis]', 'Galen', 'Strawson', 'Galen', 'Strawson', '1998-06-01', '10.2307/2653522', g, 61190)
    add("Mental Reality [Author's Reply]", 'Galen', 'Strawson', 'Galen', 'Strawson', '1998-06-01', '10.2307/2653527', g, 61190)
    # Harman and Thomson
    g = PPR + '|1998|58|1'; t = 'Moral Relativism and Moral Objectivity'
    q("update reviews set book_title=? where book_title=?", t, t + ': Precis of Part One')
    q("update reviews set book_title=? where id=53045", t + ' [Précis]')
    q("update reviews set book_author_first_name='Gilbert Harman and Judith Jarvis', book_author_last_name='Thomson' where book_title like ?||'%'", t)
    q("update reviews set reviewer_first_name='Margaret' where id=89722 and reviewer_last_name='Gilbert'")
    a = ('Gilbert Harman and Judith Jarvis', 'Thomson')
    add(t + ' [Précis]', *a, 'Gilbert', 'Harman', '1998-03-01', '10.2307/2653635', g, 53046)
    add(t + " [Author's Reply]", *a, 'Gilbert', 'Harman', '1998-03-01', '10.2307/2653642', g, 53046)
    add(t + " [Author's Reply]", *a, 'Judith Jarvis', 'Thomson', '1998-03-01', '10.2307/2653643', g, 53046)
    # Commentators' pieces labelled as the author's own
    for r in c.execute("select id,book_title from reviews where id in (52104,52105,52106,52142,52144,52145,52146,52147,52153,52154,52155,104272,104087,104009,240381)").fetchall():
        q("update reviews set book_title=? where id=?", r['book_title'][:r['book_title'].rindex(' [')], r['id'])
    # Garbled book titles
    for group, title in {
        'Dialectica|2008|62|3': 'Conceptions of Truth',
        'Dialectica|2009|63|1': 'How Ficta Follow Fiction: A Syncretistic Account of Fictional Entities',
        'Dialectica|2010|64|2': 'The Unity of the Proposition',
        'Dialectica|2011|65|1': 'The Metaphysics of Knowledge',
        'Philosophia|2012|41|1': 'Moore and Wittgenstein: Scepticism, Certainty, and Common Sense',
        'Philosophia|2018|47|2': 'The Varieties of Self-Knowledge',
        'Philosophia|2020|49|3': "Hippocrates' Oath and Asclepius' Snake: The Birth of the Medical Profession",
        'Philosophical Psychology|2023|37|3': 'Are Mental Disorders Brain Disorders?',
        'Philosophical Psychology|1997|10|3': 'Connectionism and the Philosophy of Psychology'}.items():
        for r in c.execute("select id,book_title from reviews where symposium_group=?", (group,)).fetchall():
            lab = r['book_title'][r['book_title'].rindex(' ['):] if r['book_title'].endswith(']') else ''
            q("update reviews set book_title=? where id=?", title + lab, r['id'])
    q("update reviews set book_author_first_name='Keith' where symposium_group='Dialectica|2011|65|1'")
    q("update reviews set book_author_first_name='Terence Horgan and John', book_author_last_name='Tienson' where symposium_group='Philosophical Psychology|1997|10|3'")
    rid = c.execute("select id from reviews where symposium_group='Dialectica|2010|64|2' and reviewer_last_name='Gustafsson'").fetchone()[0]
    remove(rid, 'Article on preferences, not part of the Gaskin symposium')
    q("update reviews set doi='10.1353/pew.2022.0029' where id=249946")
    q("update reviews set book_author_first_name='Mitchell', book_author_last_name='Green' where symposium_group='Acta Analytica|2010|25|1b'")
    q("update reviews set reviewer_first_name='James', reviewer_last_name='Van Cleve' where reviewer_first_name='James Van' and reviewer_last_name='Cleve'")
    # Boston Review: reviewers missing, and two rows entered twice
    for rid, f, l in ((87813,'Geoffrey','Wildanger'),(87814,'Gili','Kliger'),(87843,'Tim','Maudlin'),(87879,'Brandon M.','Terry'),
                      (88733,'Thad','Williamson'),(88549,"Martin O'Neill and Thad",'Williamson')):
        q("update reviews set reviewer_first_name=?,reviewer_last_name=? where id=?", f, l, rid)
    q("update reviews set publication_date='2012-11-05' where id=88549")
    q("update reviews set publication_date='2019-03-18' where id=226924")
    q("delete from reviews where id=87808"); q("delete from reviews where id=229095")
