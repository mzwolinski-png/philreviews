"""Repair the symposia that grouping alone cannot join. python repair.py  (cwd = checkout with reviews.db)"""
import sys,re,sqlite3,collections
sys.path[:0]=['.','scripts']
import db,build_books
c=sqlite3.connect('reviews.db',timeout=60); c.row_factory=sqlite3.Row
S=db.split_symposium_label; W=db.book_words
log=[]
def setrow(i,**kw):
    r=c.execute('select * from reviews where id=?',(i,)).fetchone(); assert r,i
    kw={k:v for k,v in kw.items() if (r[k] or '')!=v}
    if kw:
        c.execute('update reviews set '+','.join(k+'=?' for k in kw)+' where id=?',(*kw.values(),i))
        log.append((i,{k:(r[k],v) for k,v in kw.items()}))
def book(ids,title,first,last,labels={}):
    for i in ids:
        lab=labels.get(i, S(c.execute('select book_title from reviews where id=?',(i,)).fetchone()[0])[1])
        setrow(i,book_title=title+(f' [{lab}]' if lab else ''),book_author_first_name=first,book_author_last_name=last)
def grp(g): return [r[0] for r in c.execute('select id from reviews where symposium_group=?',(g,))]
P,A,X,I="Précis","Author's Reply","Reviewer's Rejoinder","Symposium Introduction"
with c:
    lord=[165856,165857,165858,165859,165860]
    book([45456,165852,165853,165854,165855],"What's the Point of Knowledge?",'Michael','Hannon',{165855:A})
    book(lord,'The Importance of Being Rational','Errol','Lord',{165860:A})
    for i in lord: setrow(i,symposium_group='Analysis|81|1|importance-of-being-rational')
    book(grp('Analysis|81|2'),'Games: Agency as Art','C.','Thi Nguyen',{165851:A})
    book(grp('Analysis|81|3'),'The Metaphysics of Representation','J. Robert G.','Williams')
    book(grp('Analysis|81|4'),'The Epistemic Role of Consciousness','Declan','Smithies',{165846:A})
    # Baghramian and Coliva's Relativism (2020) is not Baghramian's own of 2004.
    book(grp('Analysis|82|3'),'Relativism','Maria Baghramian and Annalisa','Coliva',{165840:A})
    book(grp('Analysis|82|4'),'Radical Skepticism and Epistemic Intuition','Michael','Bergmann',{165838:A})
    book(grp('Analysis|84|4'),'Pragmatist Quietism: A Meta-Ethical System','Andrew','Sepielli')
    book(grp('Analysis|85|3'),'The Moral Universe','John Bengson, Terence Cuneo and Russ','Shafer-Landau',{165832:A})
    for i in (165830,165832): setrow(i,reviewer_first_name='John Bengson, Terence Cuneo and Russ',reviewer_last_name='Shafer-Landau')
    book(grp('Analysis|85|4'),'Awareness and the Substructure of Knowledge','Paul','Silva Jr',{45403:P,165829:A})
    book(grp('Between the Species: A Journal of Ethics|1992|8|2'),'Interpretation and Explanation in the Study of Animal Behavior, Volume I','Marc','Bekoff',{224605:X})
    book([53742],'Simulation and Similarity: Using Models to Understand the World','Michael','Weisberg')
    book(grp('Cosmos + Taxis|2020|8|1'),'Adam Smith: What He Thought, and Why it Matters','Jesse','Norman')
    book([251004],'The Classical Liberal Case for Israel','Walter E.','Block')
    setrow(53183,reviewer_first_name='Walter E.',reviewer_last_name='Block')
    book([52067,49509],'Philosophy and Its Epistemic Neuroses','Michael','Hymers',{49509:P})
    book([16669,16680],'Hunting Causes and Using Them: Approaches in Philosophy and Economics','Nancy','Cartwright')
    book([2455,2462],'Labor and the Law','Charles O.','Gregory'); setrow(2455,reviewer_last_name='Sinsheimer Jr')
    book(grp('History of European Ideas|2014|elmens-du-commerce'),'Elémens du commerce','François Véron Duverger de','Forbonnais')
    book(grp('History of European Ideas|2017'),'The Machiavellian Moment','J. G. A.','Pocock')
    book(grp('History of European Ideas|2022|john-stuart-mill'),'John Stuart Mill, Socialist','Helen','McCabe')
    book(grp('History of European Ideas|2022|parliament-the-mirror'),'Parliament the Mirror of the Nation: Representation, Deliberation, and Democracy in Victorian Britain','Gregory','Conti')
    book(grp('History of European Ideas|2023|liberalism-in-dark'),'Liberalism in Dark Times: The Liberal Ethos in the Twentieth Century','Joshua L.','Cherniss')
    setrow(105731,reviewer_first_name='Sophie',reviewer_last_name='Marcotte Chénard')
    book(grp('History of European Ideas|2024|of-rule-and'),"Of Rule and Office: Plato's Ideas of the Political",'Melissa','Lane')
    book(grp('History of European Ideas|2024|the-belief-in'),'The Belief in Intuition','Adriana Alfaro','Altamirano')
    book(grp('History of European Ideas|2024|the-life-and'),'The Life and Death of States: Central Europe and the Transformation of Modern Sovereignty','Natasha','Wheatley')
    book(grp('Inquiry|1983|26|4'),'After Virtue: A Study in Moral Theory','Alasdair','MacIntyre',{52111:I,52115:A})
    setrow(52111,reviewer_first_name='',reviewer_last_name=''); setrow(52115,reviewer_last_name='MacIntyre'); setrow(52114,reviewer_first_name='Stephen R. L.')
    book(grp('International Journal for Philosophy of Religion|2024|95|2'),'The open future: why future contingents are all false','Patrick','Todd',{277278:P})
    book([40671],'Relativism and the Foundations of Philosophy','Steven D.','Hales')
    book(grp('Journal of Philosophy of Education|2018'),'Democracy and Education','John','Dewey')
    book(grp('Metascience|2017|because-without-cause'),'Because Without Cause: Non‐Causal Explanations in Science and Mathematics','Marc','Lange',{103983:''})
    lf=grp('Philosophical Psychology|1989|2|1'); book(lf,'Logical Form in Natural Language','William G.','Lycan')
    book(grp('Philosophical Psychology|1991|4|1'),'Color for Philosophers: Unweaving the Rainbow','C. L.','Hardin')
    book(grp('Philosophical Psychology|2011|24|4'),'Beyond Reduction: Philosophy of Mind and Post-Reductionist Philosophy of Science','Steven','Horst')
    book([44461],'Critical Theory of Legal Revolutions','Hauke','Brunkhorst')
    book([23660],'Political Philosophy in Japan: Nishida, the Kyoto School, and Co-Prosperity','Christopher S','Goto-Jones')
    vag=[271238,271241,271242,277351,277353]
    for i in vag: setrow(i,symposium_group='Philosophy and Phenomenological Research|2005|71|3|vagueness-and-contradiction')
    book([52521,52522,52523,52524,52525,277352],'Lack of Character: Personality and Moral Behavior','John M.','Doris')
    book([240097,240098,240099,277247],'Gut Reactions: A Perceptual Theory of Emotion','Jesse J','Prinz',{240099:''})
    book(grp('Philosophy and Phenomenological Research|2008|77|3'),'Moral Skepticisms','Walter','Sinnott-Armstrong')
    book(grp('Philosophy and Phenomenological Research|2010|80|3'),'Intricate Ethics: Rights, Responsibilities, and Permissible Harm','Frances','Kamm')
    book([52883],'Moral Knowledge','Sarah','McGrath')
    book(grp('Philosophy and Phenomenological Research|2024|109|2'),'The World According to Kant: Appearances and Things in Themselves in Critical Idealism','Anja','Jauernig',{240221:P,240225:A})
    book([43981],'The Call from the Stranger on a Journey Home: Curriculum in a Third Space','Hongyu','Wang')
    book([43953],'Education and Human Values: Reconciling Talent with an Ethics of Care','Michael','Slote')
    book([43985,44002,44021,44036],"Adam Smith's Pluralism: Rationality, Education, and the Moral Sentiments",'Jack Russell','Weinstein')
    book(grp('The British Journal of Aesthetics|2010|50|1'),'The Philosophy of Literature','Peter','Lamarque')
    book([52394],'Dangerous Art: On Moral Criticism of Artworks','James','Harold')
    book([52395],"Why It's OK to Enjoy the Work of Immoral Artists",'Mary Beth','Willard')
    for g in ('Studies in Philosophy and Education|2010|29|1|peters',): book(grp(g),'Derrida, Deconstruction, and the Politics of Pedagogy','Michael A','Peters')
    book(grp('Studies in Philosophy and Education|2012|31|6'),'Jacques Rancière: Education, Truth, Emancipation','Charles','Bingham')
    book([145863],'Nicolas de Cues et G. W. Leibniz: Infini, Expression et Singularité','Anne-Lise','Rey')
    for i in (260121,260122,260123,260124,260125): setrow(i,symposium_group='The Review of Politics|2026|88|1|dean-of-shandong')
    # "Author, Title" and "Author: Title", then subtitle present or absent.
    split=[r[0] for r in c.execute("select symposium_group,count(*) from reviews where entry_type='symposium' and symposium_group!='' group by 1")]
    for g in split:
        rows=c.execute("select * from reviews where symposium_group=? and entry_type='symposium'",(g,)).fetchall()
        for r in rows:
            t,lab=S(r['book_title']); m=re.match(r"^([^,:]{4,60}?)(?:'s)?[,:]\s+(\S.*)$",t)
            last=(W(r['book_author_last_name']).split() or [''])[-1]
            if m and last and W(m[1].replace("'s",'')).split()[-1:]==[last] and any(W(S(o['book_title'])[0])==W(m[2]) for o in rows if o['id']!=r['id']):
                o=next(o for o in rows if o['id']!=r['id'] and W(S(o['book_title'])[0])==W(m[2]))
                book([r['id']],S(o['book_title'])[0],o['book_author_first_name'],o['book_author_last_name'])
        rows=c.execute("select * from reviews where symposium_group=? and entry_type='symposium'",(g,)).fetchall()
        ts=collections.defaultdict(set)
        for r in rows: ts[build_books.book_key('x',r['book_author_last_name'])].add(S(r['book_title'])[0])
        for k,names in ts.items():
            if len({W(n) for n in names})<2: continue
            words=sorted(names,key=lambda n:len(W(n)))
            if not all(W(words[-1]).startswith(W(n)) for n in names): continue
            best=max(names,key=len)
            last=next(r['book_author_last_name'] for r in rows if build_books.book_key('x',r['book_author_last_name'])==k)
            for n in names:
                if W(n)==W(best): continue
                # Same author, and this symposium shows both titles are one book: fix its other reviews too.
                for r in c.execute('select id,book_title from reviews where book_key in (?,?)',(build_books.book_key(n,last),)*2).fetchall()+[r for r in rows if S(r['book_title'])[0]==n]:
                    lab=S(r['book_title'])[1]
                    setrow(r['id'],book_title=best+(f' [{lab}]' if lab else ''))
    dups=[161806,140269,140287,140211,56167]+[r[0] for r in c.execute("select id from reviews where symposium_group='Deutsche Zeitschrift für Philosophie|2008' and book_title like 'Weisen der%'")]
    for i in dups:
        r=c.execute('select * from reviews where id=?',(i,)).fetchone(); log.append((i,{'deleted':(r['book_title'],r['reviewer_last_name'])}))
        c.execute('insert or ignore into excluded_links(review_link,reason) values(?,?)',(r['review_link'],'duplicate symposium entry')); c.execute('delete from reviews where id=?',(i,))
c.close()
import json; json.dump(log,open('repair_log.json','w'),ensure_ascii=False)
print(len(log),'rows changed;',len(dups),'duplicates')
print(build_books.rebuild()); db.rebuild_fts()
c=sqlite3.connect('reviews.db')
for g, in c.execute("select symposium_group from reviews where entry_type='symposium' and symposium_group!='' group by 1 having count(distinct coalesce(book_key,id))>1").fetchall():
    print('LEFT',g,c.execute("select book_title,book_author_last_name,count(*) from reviews where symposium_group=? group by book_key",(g,)).fetchall())
