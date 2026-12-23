"""One-off, 2026-12-23: one book under two or more nearly identical titles.

merge.json holds [kept title, book keys, ...] groups. Pairs came from a
similarity scan of titles by authors of one surname; spelling, typing and
small-word differences were taken by rule, the rest read one by one. Separate
volumes, editions in other languages and doubtful pairs were left alone.
Usage: python3 archive/similar_titles_20261223.py merge.json reviews.db [--apply]
"""
import json, sqlite3, sys
sys.path[:0] = ['.', 'scripts']
import db

c = sqlite3.connect(sys.argv[2]); c.row_factory = sqlite3.Row
log = []
for title, keys, *_ in json.load(open(sys.argv[1])):
    for key in keys:
        for r in c.execute("select id, book_title from reviews where book_key=?", (key,)):
            label = db.split_symposium_label(r['book_title'])[1]
            if db.split_symposium_label(r['book_title'])[0] == title:
                continue
            log.append((title + (f" [{label}]" if label else ""), r['id'], r['book_title']))
print(len(log), 'reviews get the kept title')
if '--apply' in sys.argv:
    json.dump(log, open('backups/similar_titles_log_20261223.json', 'w') if __import__('os').path.isdir('backups') else open('/dev/null', 'w'), ensure_ascii=False)
    with c:
        c.executemany("update reviews set book_title=? where id=?", [x[:2] for x in log])
