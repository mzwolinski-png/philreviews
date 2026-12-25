#!/usr/bin/env python3
"""Weekly review app — interactive Keep / Flag / Reject for new entries.

Persistent local Flask app showing every entry still awaiting review
(``reviewed = 0``), with auto-flagged suspects pre-highlighted. The headless
weekly ``update.py`` run leaves new entries at ``reviewed = 0``; this app lets
the user triage them whenever:

  Keep   -> mark reviewed (stays live)
  Flag   -> stays live, your note saved to review_flags for Claude to act on
  Reject -> deleted (+ DOI excluded so it won't re-import)

Rows Claude could not settle (``review_holds``) are listed first, each with its
note and, where there is one, a proposed correction that "Apply fix" writes.

On submit, decisions are applied to the local DB and synced to production in
the background. Run:  python3 review_app.py  (then open http://localhost:8770)
"""

import html
import json
import re
import os
import sqlite3
import subprocess
import sys
import threading
import time

from flask import Flask, request, jsonify, abort

import db

ROOT = os.path.dirname(os.path.abspath(__file__))
try:
    from scripts.integrity_check import (_author_junk_reasons, author_reads_as_a_title,
                                         title_is_only_names)
except Exception:
    def _author_junk_reasons(s):
        return []

    def author_reads_as_a_title(first, last):
        return False

    def title_is_only_names(title):
        return False

PORT = 8770
app = Flask(__name__)


def _suspect_reasons(af, al, title, entry_type, rf="", rl=""):
    reasons = [f"author:{w}" for w in _author_junk_reasons(af)]
    reasons += [f"author:{w}" for w in _author_junk_reasons(al)]
    # Added 2026-10-11, after a week in which rows like "Michael Heidelberger
    # and Gregor Schiemann" by "The Significance" were shown as fine.
    if (af or al) and author_reads_as_a_title(af, al):
        reasons.append("author:reads-as-title")
    if title_is_only_names(title or ""):
        reasons.append("title:only-names")
    if title and (re.search(r",\s*eds?\.?$", title, re.I) or re.search(r"\s[A-Z]$", title)):
        reasons.append("title:ends-like-a-name")
    if al and al == (rl or "") and af == (rf or "") and (entry_type or "review") != "symposium":
        reasons.append("author:same-as-reviewer")
    if not af and not al and (entry_type or "review") != "symposium":
        reasons.append("missing-author")
    if "<" in (title or ""):
        reasons.append("title:html")
    if title and " " not in title and any(
            title[i].islower() and title[i + 1].isupper() for i in range(len(title) - 1)):
        reasons.append("title:concatenated")
    return sorted(set(reasons))


def load_pending():
    conn = db._connect()
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT id, book_title, book_author_first_name, book_author_last_name, "
        "reviewer_first_name, reviewer_last_name, publication_source, publication_date, "
        "subfield_primary, review_link, entry_type, doi "
        "FROM reviews WHERE reviewed = 0 ORDER BY publication_source, id"
    ).fetchall()
    conn.close()
    items = []
    for r in rows:
        af, al = r["book_author_first_name"] or "", r["book_author_last_name"] or ""
        reasons = _suspect_reasons(af, al, r["book_title"], r["entry_type"],
                                   (r["reviewer_first_name"] or "").strip(),
                                   (r["reviewer_last_name"] or "").strip())
        items.append({
            "id": r["id"],
            "title": r["book_title"] or "(no title)",
            "author": f"{af} {al}".strip() or "—",
            "reviewer": f"{r['reviewer_first_name'] or ''} {r['reviewer_last_name'] or ''}".strip() or "—",
            "source": r["publication_source"] or "—",
            "date": (r["publication_date"] or "")[:10],
            "subfield": r["subfield_primary"] or "—",
            "link": r["review_link"] or "",
            "suspect": bool(reasons),
            "reasons": reasons,
        })
    items.sort(key=lambda x: (not x["suspect"], x["source"].lower(), x["id"]))
    return items


_LABELS = {"book_title": "Title", "author": "Author", "reviewer": "Reviewer",
           "publication_date": "Date", "entry_type": "Type", "symposium_group": "Symposium"}


def _fix_lines(row, fix):
    """(label, now, proposed) for each thing a hold's fix would change."""
    out = []
    name = lambda f, l: f"{f or ''} {l or ''}".strip() or "—"
    for who, label in (("book_author", "author"), ("reviewer", "reviewer")):
        cols = (f"{who}_first_name", f"{who}_last_name")
        if any(c in fix for c in cols):
            out.append((_LABELS[label], name(row[cols[0]], row[cols[1]]),
                        name(fix.get(cols[0], row[cols[0]]), fix.get(cols[1], row[cols[1]]))))
    for col in ("book_title", "publication_date", "entry_type", "symposium_group"):
        if col in fix:
            out.append((_LABELS[col], row[col] or "—", fix[col] or "—"))
    if "translation" in fix:
        out.append(("One page", "separate pages", " = ".join(
            f"{e['title']} ({e['language']})" for e in fix["translation"]["editions"])))
    return [t for t in out if t[1] != t[2]]


def load_holds():
    """Open holds whose review still exists, oldest first."""
    conn = db._connect()
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        "SELECT h.id AS hold_id, h.note, h.suggest, h.fix, r.* FROM review_holds h "
        "JOIN reviews r ON r.id = h.review_id WHERE h.resolved = 0 ORDER BY h.id").fetchall()
    conn.close()
    items = []
    for r in rows:
        fix = json.loads(r["fix"]) if r["fix"] else {}
        fix = {k: v for k, v in fix.items() if k in db.HOLD_FIX_COLUMNS or k == "translation"}
        changes = _fix_lines(r, fix)
        suggest = r["suggest"] or ""
        if suggest == "fix" and not changes:
            suggest = ""
        items.append({
            "id": r["id"],
            "title": r["book_title"] or "(no title)",
            "author": f"{r['book_author_first_name'] or ''} {r['book_author_last_name'] or ''}".strip() or "—",
            "reviewer": f"{r['reviewer_first_name'] or ''} {r['reviewer_last_name'] or ''}".strip() or "—",
            "source": r["publication_source"] or "—",
            "date": (r["publication_date"] or "")[:10],
            "subfield": r["subfield_primary"] or "—",
            "link": r["review_link"] or "",
            "note": r["note"] or "",
            "suggest": suggest,
            "changes": changes,
        })
    return items


def _translation_ruling(conn, rid, join):
    """Record a held translation pair in translations.json, whichever way it was decided."""
    hold = conn.execute("SELECT fix FROM review_holds WHERE review_id = ? AND resolved = 0 "
                        "ORDER BY id DESC", (rid,)).fetchone()
    pair = (json.loads(hold["fix"]) if hold and hold["fix"] else {}).get("translation")
    if pair:
        sys.path.insert(0, os.path.join(ROOT, "scripts"))
        import find_translations
        (find_translations.join if join else find_translations.keep_apart)(pair)


def apply_decisions(accept, reject, flags, fixes=()):
    conn = db._connect()
    conn.row_factory = sqlite3.Row
    for rid in fixes:
        _translation_ruling(conn, rid, True)
    for rid in accept:
        _translation_ruling(conn, rid, False)
    for rid in fixes:
        hold = conn.execute("SELECT fix FROM review_holds WHERE review_id = ? AND resolved = 0 "
                            "ORDER BY id DESC", (rid,)).fetchone()
        fix = json.loads(hold["fix"]) if hold and hold["fix"] else {}
        fix = {k: v for k, v in fix.items() if k in db.HOLD_FIX_COLUMNS}
        if fix:
            conn.execute(f"UPDATE reviews SET {', '.join(k + ' = ?' for k in fix)} WHERE id = ?",
                         (*fix.values(), rid))
    decided = list(accept) + list(fixes) + [f["id"] for f in flags] + [r["id"] for r in reject]
    conn.executemany("UPDATE review_holds SET resolved = 1 WHERE review_id = ? AND resolved = 0",
                     [(rid,) for rid in decided])
    for rid in accept:
        conn.execute("UPDATE reviews SET reviewed = 1 WHERE id = ?", (rid,))
    for f in flags:
        conn.execute("UPDATE reviews SET reviewed = 1 WHERE id = ?", (f["id"],))
        conn.execute("INSERT INTO review_flags (review_id, note) VALUES (?, ?)",
                     (f["id"], (f.get("note") or "").strip()))
    for r in reject:
        rid = r["id"]
        note = (r.get("note") or "").strip()
        row = conn.execute(
            "SELECT book_title, book_author_first_name, book_author_last_name, "
            "publication_source, doi, review_link FROM reviews WHERE id = ?", (rid,)).fetchone()
        if row:
            author = f"{row['book_author_first_name'] or ''} {row['book_author_last_name'] or ''}".strip()
            conn.execute(
                "INSERT INTO rejection_log (review_id, book_title, book_author, "
                "publication_source, doi, note) VALUES (?,?,?,?,?,?)",
                (rid, row["book_title"], author, row["publication_source"], row["doi"], note))
            reason = "Rejected in weekly review" + (f": {note}" if note else "")
            if row["doi"]:
                conn.execute("INSERT OR IGNORE INTO excluded_dois (doi, reason) VALUES (?, ?)",
                             (row["doi"], reason))
            # items without a DOI are only recognisable by link; exclude that too
            if row["review_link"]:
                conn.execute("INSERT OR IGNORE INTO excluded_links (review_link, reason) VALUES (?, ?)",
                             (row["review_link"], reason))
        conn.execute("DELETE FROM reviews WHERE id = ?", (rid,))
    conn.commit()
    conn.close()


SYNC_LOG = os.path.join(ROOT, "review_sync.log")


# Every sync refreshes the book index, including rejection-only batches.
_SYNC = "from deploy import sync_to_fly; raise SystemExit(0 if sync_to_fly() else 1)"


def background_sync():
    """Sync to production in a detached subprocess (a fresh process inherits the
    LaunchAgent env and is independent of the Flask request lifecycle), logging
    the outcome to review_sync.log so failures are visible, not swallowed."""
    try:
        with open(SYNC_LOG, "a") as lf:
            lf.write("--- sync triggered ---\n")
            lf.flush()
            r = subprocess.run(
                [sys.executable, "-c", _SYNC],
                cwd=ROOT, capture_output=True, text=True, timeout=900)
            if r.stdout:
                lf.write(r.stdout)
            if r.stderr:
                lf.write(r.stderr)
            lf.write(f"--- sync exit={r.returncode} ---\n")
    except Exception as e:
        try:
            with open(SYNC_LOG, "a") as lf:
                lf.write(f"--- sync ERROR: {e} ---\n")
        except Exception:
            pass


PAGE = """<!doctype html><html><head><meta charset="utf-8">
<title>Weekly review</title>
<style>
:root{--keep:#1a7f4b;--flag:#b8860b;--rej:#b3261e;--bg:#f6f7f9;--card:#fff;--line:#e3e6ea;--navy:#1a3a5c}
*{box-sizing:border-box}body{font:15px/1.45 -apple-system,Segoe UI,Roboto,sans-serif;margin:0;background:var(--bg);color:#1b1f24;padding-bottom:96px}
header{background:var(--navy);color:#fff;padding:18px 22px}header h1{margin:0;font-size:19px}header p{margin:6px 0 0;opacity:.85;font-size:13px}
.wrap{max-width:1000px;margin:18px auto;padding:0 16px}
.sec{font-size:13px;text-transform:uppercase;letter-spacing:.05em;color:#6b7480;margin:22px 4px 8px}
.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:12px 14px;margin:8px 0}
.card.suspect{border-left:4px solid var(--flag)}
.card.reject{opacity:.5;background:#fbeceb}.card.reject .title{text-decoration:line-through}
.card.flag{background:#fff9e8}
.row{display:flex;gap:14px;align-items:flex-start}
.meta{flex:1;min-width:0}.title{font-weight:600}.by{color:#444}.sub{color:#6b7480;font-size:13px;margin-top:3px}
.badge{display:inline-block;font-size:11px;padding:2px 7px;border-radius:20px;margin-right:6px;vertical-align:1px}
.b-src{background:#eef0f2;color:#444}.b-sf{background:#e4f0ff;color:#1b4f8a}.b-sus{background:#fff2d6;color:#8a5a00}
a.lk{color:var(--navy);font-size:13px}
.btns{display:flex;gap:6px;flex-shrink:0}
.tg{border:1px solid var(--line);background:#fff;border-radius:7px;padding:7px 11px;cursor:pointer;font-weight:600;font-size:13px}
.tg.k.on{background:var(--keep);color:#fff;border-color:var(--keep)}
.tg.f.on{background:var(--flag);color:#fff;border-color:var(--flag)}
.tg.r.on{background:var(--rej);color:#fff;border-color:var(--rej)}
.note{display:none;margin-top:10px;width:100%;border:1px solid var(--line);border-radius:7px;padding:8px;font:14px inherit;resize:vertical}
.card.flag .note,.card.reject .note{display:block}
footer{position:fixed;bottom:0;left:0;right:0;background:#fff;border-top:1px solid var(--line);padding:14px 22px;display:flex;align-items:center;gap:16px;box-shadow:0 -2px 10px rgba(0,0,0,.05)}
#tally{font-size:14px}.k{color:var(--keep);font-weight:600}.f{color:var(--flag);font-weight:600}.r{color:var(--rej);font-weight:600}
#go{margin-left:auto;background:var(--navy);color:#fff;border:0;border-radius:8px;padding:11px 22px;font-size:15px;font-weight:600;cursor:pointer}
#go:disabled{opacity:.5}
#done{display:none;text-align:center;padding:60px 20px}#done h2{color:var(--keep)}
.toolbar{margin:4px;font-size:13px}.toolbar button{background:#fff;border:1px solid var(--line);border-radius:6px;padding:5px 10px;cursor:pointer;margin-right:6px}
.empty{text-align:center;padding:80px 20px;color:#6b7480}
.qcard{background:#fff;border:1px solid var(--line);border-left:4px solid var(--navy);border-radius:10px;padding:14px 16px;margin:8px 0}
.qcard .q{font-weight:600;font-size:16px;margin-bottom:8px}
.qcard ol{margin:0 0 8px;padding-left:22px}.qcard li{margin:2px 0}
.qcard li.ans{color:var(--keep);font-weight:600}.qcard li.ans:after{content:"  ✓ correct answer";font-size:12px}
.qcard .ex{color:#444;font-size:14px;margin-bottom:10px}
.qcard.approve{background:#eef8f2}.qcard.reject{opacity:.55;background:#fbeceb}
.qbtns{display:flex;gap:6px}.tg.a.on{background:var(--keep);color:#fff;border-color:var(--keep)}
.qcard .note{display:block}
.card.held{border-left:4px solid var(--navy)}.card.held.reject{opacity:1}.card.held.fix{background:#eef8f2}
.why{margin-top:9px;padding:9px 11px;background:#f1f4f8;border-radius:7px;font-size:14px;white-space:pre-line}
.chg{margin-top:8px;font-size:14px;border-collapse:collapse}.chg td{padding:2px 10px 2px 0;vertical-align:top}
.chg .lab{color:#6b7480}.chg .was{color:var(--rej);text-decoration:line-through}.chg .now{color:var(--keep);font-weight:600}
.boxes{display:grid;grid-template-columns:repeat(auto-fill,minmax(230px,1fr));gap:8px;margin-top:9px}.bx{font-size:12px;color:#6b7480}.bx input{width:100%;padding:6px 8px;border:1px solid var(--line);border-radius:6px;font:14px inherit;color:#1b1f24}
.tg.x.on{background:var(--keep);color:#fff;border-color:var(--keep)}.tg.sug{box-shadow:0 0 0 2px #c9d6e6}
</style></head><body>
<header><h1>Weekly review</h1>
<p>{{N}} entries awaiting review. Default is <b>Keep</b>. <b>Flag</b> keeps it live and saves a note for Claude; <b>Reject</b> deletes it. Suspect entries (auto-detected) are highlighted and listed first.{{HELD}}</p></header>
<div id="news" class="wrap why" style="display:none"></div>
<div id="app" class="wrap">{{BODY}}</div>
<div id="done"><h2>✓ Submitted</h2><p id="dmsg"></p><p>Decisions applied and syncing to production. You can close this tab.</p></div>
<footer id="ft"><span id="tally"></span><button id="go" onclick="submit()">Submit decisions</button></footer>
<script>
const dec={},notes={},qdec={},qnotes={};
function qset(id,v){qdec[id]=(qdec[id]===v?undefined:v);const c=document.querySelector('[data-q="'+id+'"]');
 c.classList.toggle('approve',qdec[id]==='approve');c.classList.toggle('reject',qdec[id]==='reject');
 c.querySelector('.a').classList.toggle('on',qdec[id]==='approve');c.querySelector('.r').classList.toggle('on',qdec[id]==='reject');}
function set(id,v){dec[id]=v;render(id);tally();}
function note(id,el){notes[id]=el.value;}
function all(v){document.querySelectorAll('[data-id]:not([data-hold])').forEach(c=>{dec[c.dataset.id]=v;render(c.dataset.id);});tally();}
function hset(id,v){if(dec[id]===v)delete dec[id];else dec[id]=v;render(id);tally();}
function render(id){const c=document.querySelector('[data-id="'+id+'"]');const v=dec[id];
 c.classList.toggle('reject',v==='reject');c.classList.toggle('flag',v==='flag');c.classList.toggle('fix',v==='fix');
 const x=c.querySelector('.x');if(x)x.classList.toggle('on',v==='fix');
 c.querySelector('.k').classList.toggle('on',v==='keep');
 c.querySelector('.f').classList.toggle('on',v==='flag');
 c.querySelector('.r').classList.toggle('on',v==='reject');}
function tally(){const ids=Object.keys(dec);const r=ids.filter(i=>dec[i]==='reject').length,f=ids.filter(i=>dec[i]==='flag').length,x=ids.filter(i=>dec[i]==='fix').length;
 const u=[...document.querySelectorAll('[data-hold]')].filter(c=>!dec[c.dataset.id]).length;
 document.getElementById('tally').innerHTML='<span class="k">'+(ids.length-r-f-x)+' keep</span>'+(x?' · <span class="k">'+x+' fix</span>':'')+' · <span class="f">'+f+' flag</span> · <span class="r">'+r+' reject</span>'+(u?' · '+u+' undecided (stay in the list)':'');}
const sdec={};
function sset(id,b){const c=b.closest('.card');const v=b.dataset.v;sdec[id]=(sdec[id]===v?undefined:v);
 c.querySelectorAll('.tg').forEach(t=>t.classList.toggle('on',t.dataset.v===sdec[id]));
 c.classList.toggle('fix',sdec[id]==='apply');c.classList.toggle('flag',sdec[id]==='flag');c.classList.toggle('reject',sdec[id]==='decline');}
fetch('/collect',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'}).then(r=>r.json()).then(j=>{const n=document.getElementById('news');
 if(j.new){n.innerHTML=j.new+' new from readers. <a href="/">Reload to see '+(j.new>1?'them':'it')+'</a> (this clears choices you have not submitted).';n.style.display='block';}
 else if(j.error){n.textContent='Could not check for new reader suggestions.';n.style.display='block';}}).catch(()=>{});
async function submit(){document.getElementById('go').disabled=true;
 const accept=[],reject=[],flags=[],fixes=[];
 Object.keys(dec).forEach(i=>{const id=Number(i);
  if(dec[i]==='reject')reject.push({id:id,note:notes[i]||''});
  else if(dec[i]==='fix')fixes.push(id);
  else if(dec[i]==='flag')flags.push({id:id,note:notes[i]||''});
  else accept.push(id);});
 const res=await fetch('/submit',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({accept,reject,flags,fixes,submissions:Object.keys(sdec).filter(i=>sdec[i]).map(i=>{const c=document.querySelector('[data-sub="'+i+'"]');return {id:Number(i),decision:sdec[i],note:c.querySelector('.note').value,boxes:Object.fromEntries([...c.querySelectorAll('[data-box]')].map(b=>[b.dataset.box,b.value]))};}),questions:Object.keys(qdec).filter(i=>qdec[i]).map(i=>({id:Number(i),decision:qdec[i],note:qnotes[i]||''}))})});
 const j=await res.json();
 document.getElementById('app').style.display='none';document.getElementById('ft').style.display='none';
 document.getElementById('dmsg').textContent=j.message;document.getElementById('done').style.display='block';}
document.querySelectorAll('[data-id]').forEach(c=>{if(!c.dataset.hold)dec[c.dataset.id]='keep';else if(c.dataset.suggest)dec[c.dataset.id]=c.dataset.suggest;if(c.dataset.hold)render(c.dataset.id);});tally();
</script></body></html>"""


def render_questions(qs):
    """Pending Question of the Week drafts. Nothing is approved by default:
    each needs an explicit Approve, which schedules it for the next Monday."""
    if not qs:
        return ""
    out = ['<div class="sec">Question of the Week — needs your approval</div>']
    for q in qs:
        lis = "".join(f'<li{" class=ans" if i == q["answer"] else ""}>{html.escape(c)}</li>'
                      for i, c in enumerate(q["choices"]))
        out.append(f'''<div class="qcard" data-q="{q['id']}">
<div class="q">{html.escape(q['question'])}</div><ol type="A">{lis}</ol>
<div class="ex">{html.escape(q['explanation'])}</div>
<div class="qbtns"><button class="tg a" onclick="qset({q['id']},'approve')">Approve</button>
<button class="tg r" onclick="qset({q['id']},'reject')">Reject</button>
<span style="color:#6b7480;font-size:13px;align-self:center">Leave both off to decide later.</span></div>
<textarea class="note" placeholder="Note for Claude (optional: what to change)…" oninput="qnotes[{q['id']}]=this.value"></textarea>
</div>''')
    return "\n".join(out)


def _linked(text):
    """Escaped note text with bare URLs made clickable."""
    return re.sub(r"(https?://[^\s<]+)", r'<a class="lk" href="\1" target="_blank" rel="noopener">\1</a>',
                  html.escape(text))


def render_holds(holds):
    """Rows Claude left for a decision. Nothing is decided unless Claude had a
    suggestion, which is then preselected; an undecided row stays in the list."""
    if not holds:
        return ""
    out = ['<div class="sec">Left for you — rows Claude could not settle</div>']
    for it in holds:
        i = it["id"]
        link = (f'<a class="lk" href="{html.escape(it["link"])}" target="_blank" rel="noopener">open ↗</a>'
                if it["link"] else "")
        chg = ""
        if it["changes"]:
            chg = '<table class="chg">' + "".join(
                f'<tr><td class="lab">{html.escape(lab)}</td><td class="was">{html.escape(was)}</td>'
                f'<td>→</td><td class="now">{html.escape(now)}</td></tr>'
                for lab, was, now in it["changes"]) + "</table>"
        sug = lambda v: " sug" if it["suggest"] == v else ""
        fixbtn = (f'<button class="tg x{sug("fix")}" onclick="hset({i},\'fix\')">Apply fix</button>'
                  if it["changes"] else "")
        out.append(f'''<div class="card held" data-id="{i}" data-hold="1" data-suggest="{it['suggest']}">
<div class="row"><div class="meta">
<div class="title">{html.escape(it['title'])}</div>
<div class="by">by {html.escape(it['author'])} · reviewed by {html.escape(it['reviewer'])} · {html.escape(it['date'])}</div>
<div class="sub"><span class="badge b-src">{html.escape(it['source'])}</span><span class="badge b-sf">{html.escape(it['subfield'])}</span><span class="badge b-src">#{i}</span> {link}</div>
</div>
<div class="btns">{fixbtn}<button class="tg k{sug("keep")}" onclick="hset({i},'keep')">Leave as is</button>
<button class="tg f" onclick="hset({i},'flag')">Flag</button>
<button class="tg r{sug("reject")}" onclick="hset({i},'reject')">Reject</button></div></div>
<div class="why">{_linked(it['note'])}</div>{chg}
<textarea class="note" placeholder="Note for Claude (what's right / what to do)…" oninput="note({i},this)"></textarea>
</div>''')
    return "\n".join(out)


_BOX_LABELS = {"book_title": "Title", "book_author_first_name": "Author, first name", "book_author_last_name": "Author, last name",
               "reviewer_first_name": "Reviewer, first name", "reviewer_last_name": "Reviewer, last name",
               "publication_source": "Journal", "publication_date": "Date", "review_link": "Link", "doi": "DOI",
               "access_type": "Access (Open or Restricted)", "language_this": "Language of this entry", "language_other": "Language of the other"}


def render_submissions(cards):
    """What readers sent in. Nothing is preselected: an untouched card stays."""
    if not cards:
        return ""
    e = lambda x: html.escape(str(x or ""))
    out = ['<div class="sec">Sent in by readers</div>']
    for c in cards:
        i = c["id"]
        now = "".join(f'<tr><td class="lab">{e(k)}</td><td>{_linked(str(v or "—"))}</td></tr>' for k, v in c["now"])
        boxes = "".join(f'<label class="bx">{_BOX_LABELS[k]}<input data-box="{k}" value="{e(v)}"></label>' for k, v in c["boxes"])
        page = f' · <a class="lk" href="https://philreviews.org{e(c["page"])}" target="_blank" rel="noopener">page ↗</a>' if c["page"].startswith("/") else ""
        said = "".join(f'<div class="why">{label}{_linked(c[k])}</div>' for k, label in (("problem", ""), ("comment", "They say: "), ("source", "Source: ")) if c[k])
        out.append(f'''<div class="card held" data-sub="{i}"><div class="row"><div class="meta">
<div class="title">{e(c['kind'])}</div><div class="sub">{e(c['created'])}{" · from " + e(c['email']) if c['email'] else ""}{page}</div></div>
<div class="btns">{f'<button class="tg x" data-v="apply" onclick="sset({i},this)">Apply</button>' if c['can_apply'] else ""}
<button class="tg f" data-v="flag" onclick="sset({i},this)">Flag for Claude</button>
<button class="tg r" data-v="decline" onclick="sset({i},this)">Decline</button></div></div>
<table class="chg">{now}</table>{said}<div class="boxes">{boxes}</div>
<textarea class="note" placeholder="Note for Claude…"></textarea></div>''')
    return "\n".join(out)


def settle_submissions(decisions):
    """Returns (counts by decision, [what could not be applied])."""
    if not decisions:
        return {}, []
    sys.path.insert(0, os.path.join(ROOT, "scripts"))
    import submissions
    done, problems = {}, []
    waiting = {s["id"]: s for s in submissions.waiting()}
    for d in decisions:
        s, what, note = waiting.get(int(d["id"])), d.get("decision"), (d.get("note") or "").strip()
        if not s or what not in ("apply", "flag", "decline"):
            continue
        if what == "apply" and s["kind"] == "not_review" and s["review_id"]:
            apply_decisions([], [{"id": s["review_id"], "note": "sent in by a reader"}], [])
        elif what == "apply":
            conn = db._connect()
            conn.row_factory = sqlite3.Row
            try:
                submissions.apply(s["id"], d.get("boxes") or {}, conn)
                conn.commit()
            except (submissions.NotApplied, sqlite3.IntegrityError) as exc:
                conn.rollback()
                problems.append(f"#{s['id']}: {exc}")
                continue
            finally:
                conn.close()
        elif what == "flag":
            conn = db._connect()
            with conn:
                conn.execute("INSERT INTO review_flags (review_id, note) VALUES (?, ?)",
                             (s["review_id"], submissions.as_text(s) + (f" | Matt: {note}" if note else "")))
            conn.close()
        submissions.settle(s["id"], what, note)
        done[what] = done.get(what, 0) + 1
    return done, problems


def render_body(items, qs=(), holds=(), subs=()):
    head = render_submissions(subs) + render_questions(qs) + render_holds(holds)
    if not items:
        return head + ('' if holds or subs else '<div class="empty"><h2>✓ All caught up</h2><p>Nothing awaiting review.</p></div>')
    out = [head, '<div class="toolbar"><button onclick="all(\'keep\')">Keep all</button>'
           '<button onclick="all(\'reject\')">Reject all</button></div>']
    last = None
    for it in items:
        sec = "⚠ Suspect — auto-flagged" if it["suspect"] else f"{it['source']}"
        cur = "SUSPECT" if it["suspect"] else it["source"]
        if cur != last:
            out.append(f'<div class="sec">{html.escape(sec)}</div>')
            last = cur
        sus = (f'<span class="badge b-sus" title="{html.escape(", ".join(it["reasons"]))}">SUSPECT</span>'
               if it["suspect"] else "")
        link = (f'<a class="lk" href="{html.escape(it["link"])}" target="_blank" rel="noopener">open ↗</a>'
                if it["link"] else "")
        out.append(f'''<div class="card{' suspect' if it['suspect'] else ''}" data-id="{it['id']}">
<div class="row"><div class="meta">
<div class="title">{html.escape(it['title'])}</div>
<div class="by">by {html.escape(it['author'])} · reviewed by {html.escape(it['reviewer'])} · {html.escape(it['date'])}</div>
<div class="sub">{sus}<span class="badge b-src">{html.escape(it['source'])}</span><span class="badge b-sf">{html.escape(it['subfield'])}</span> {link}</div>
</div>
<div class="btns"><button class="tg k on" onclick="set({it['id']},'keep')">Keep</button>
<button class="tg f" onclick="set({it['id']},'flag')">Flag</button>
<button class="tg r" onclick="set({it['id']},'reject')">Reject</button></div></div>
<textarea class="note" placeholder="Note for Claude (what's wrong / what to do)…" oninput="note({it['id']},this)"></textarea>
</div>''')
    return "\n".join(out)


@app.route("/")
def index():
    holds = load_holds()
    held = {h["id"] for h in holds}
    items = [it for it in load_pending() if it["id"] not in held]
    note = (f" <b>{len(holds)} more</b> are rows Claude left for you: each shows the question and any suggested "
            "action is preselected (click it again to leave the row undecided)." if holds else "")
    return (PAGE.replace("{{N}}", str(len(items))).replace("{{HELD}}", note)
            .replace("{{BODY}}", render_body(items, db.pending_questions(), holds, load_submissions())))


def load_submissions():
    sys.path.insert(0, os.path.join(ROOT, "scripts"))
    import submissions
    return [submissions.card(s) for s in submissions.waiting()]


_collecting = threading.Lock()
_collected_at = 0.0


@app.route("/collect", methods=["POST"])
def collect():
    """Fetch what readers have sent since the last look, at most every ten minutes."""
    global _collected_at
    _local_only()
    if not _collecting.acquire(blocking=False):
        return jsonify(new=0)
    try:
        if time.monotonic() - _collected_at < 600 and _collected_at:
            return jsonify(new=0)
        sys.path.insert(0, os.path.join(ROOT, "scripts"))
        import submissions
        new = submissions.collect()
        _collected_at = time.monotonic()
        return jsonify(new=new)
    except Exception as exc:
        app.logger.error("Could not collect submissions (%s)", type(exc).__name__)
        return jsonify(new=0, error=True)
    finally:
        _collecting.release()


_ALLOWED_HOSTS = {f"localhost:{PORT}", f"127.0.0.1:{PORT}"}
_ALLOWED_ORIGINS = {f"http://localhost:{PORT}", f"http://127.0.0.1:{PORT}"}


def _local_only():
    """Reject anything that isn't a genuine same-machine request. Guards the
    state-changing endpoint against localhost-CSRF / DNS-rebinding: a web page
    the user visits cannot (a) forge the Host header (DNS-rebinding defense),
    (b) send a cross-origin application/json POST without a CORS preflight we
    never approve, or (c) supply a foreign Origin."""
    if request.host not in _ALLOWED_HOSTS:
        abort(403)
    origin = request.headers.get("Origin")
    if origin and origin not in _ALLOWED_ORIGINS:
        abort(403)
    if not request.is_json:  # forces a preflight for cross-origin callers
        abort(415)


@app.route("/submit", methods=["POST"])
def submit():
    _local_only()
    data = request.get_json(silent=True) or {}
    accept = [int(i) for i in data.get("accept", [])]
    reject = [{"id": int(x["id"]), "note": x.get("note", "")} for x in data.get("reject", [])]
    flags = [{"id": int(f["id"]), "note": f.get("note", "")} for f in data.get("flags", [])]
    fixes = [int(i) for i in data.get("fixes", [])]
    apply_decisions(accept, reject, flags, fixes)
    done, problems = settle_submissions(data.get("submissions", []))
    qmsg = []
    for qd in data.get("questions", []):
        if qd.get("decision") in ("approve", "reject"):
            db.decide_question(int(qd["id"]), qd["decision"], qd.get("note", ""))
            qmsg.append(qd["decision"] + "d")
    threading.Thread(target=background_sync, daemon=True).start()
    extra = f" Question of the Week: {', '.join(qmsg)}." if qmsg else ""
    if done:
        extra += " Reader suggestions: " + ", ".join(f"{n} {w}" for w, n in (
            (w, done.get(k, 0)) for k, w in (("apply", "applied"), ("flag", "flagged"), ("decline", "declined"))) if n) + "."
    if problems:
        extra += " Not applied, still in the list: " + "; ".join(problems) + "."
    fixed = f"{len(fixes)} corrected, " if fixes else ""
    return jsonify({"message": f"{fixed}{len(accept)} kept, {len(flags)} flagged, {len(reject)} rejected.{extra}"})


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=PORT, debug=False)
