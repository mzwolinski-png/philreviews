"""Outlets whose reviews are only partly philosophy: The European Legacy,
Œconomia and Reason.

crossref() and reason() return plain items; read() has the model name the book and say
whether philosophers would care about it, and nothing it names is accepted
unless the item itself says so. The European Legacy publishes bare book titles,
so its authors come from our own index or Open Library.
"""
import html
import json
import logging
import re
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date, timedelta

import requests

import db

log = logging.getLogger(__name__)
MODEL = "claude-sonnet-5-5"
HEADERS = {"User-Agent": "PhilReviews/2.0 (+https://philreviews.org)"}
LEGACY, OECONOMIA, REASON = "The European Legacy: Toward New Paradigms", "Œconomia", "Reason"
ISSN = {LEGACY: "1084-8770", OECONOMIA: "2269-8450"}

PROMPT = """You screen items from {source} for PhilReviews, an index of reviews of books of interest to academic philosophers. {about}

For each item say:
- review: true if it reviews one or more books; false for an article, interview, editorial, speech, list or reviews of films, games and music.
- keep: true if the book has a real connection to philosophy, so that a philosopher in some field would count it as reading for their work.
  KEEP philosophy of any kind and tradition; political, legal, moral and social theory; the history of ideas; political economy as ideas and the philosophy or method of economics; theology and religion at the level of ideas; theory of art, literature, science, education or technology; studies of a philosopher or major thinker.
  DROP books that are plainly something else: history of events, countries, wars or institutions; biography or letters of politicians, soldiers, artists or novelists; fiction, poetry and studies of particular writers with no philosophical theme; art and film history; current affairs, party politics and policy; applied economics and economic history; popular science and natural history; devotional or practical religion; memoirs.
  It is not enough that ideas play some part in a book on another subject. A book that sits on the line is kept only if its title shows a philosophical question, concept or thinker.
- books: every book reviewed, as {{"title": full title with subtitle, "authors": [full names of the authors, or of the editors of a collection; never translators]}}. Copy titles and names from the item; if no author is given there, use [].
- likely: when the item names no author but you are certain who wrote or edited the first book, that person's full name (it will be checked); else "".
- reason: at most 8 words.
Reply with ONLY a JSON array, one object per item, in order: [{{"item": 1, "review": true, "keep": true, "books": [{{"title": "..", "authors": [".."]}}], "likely": "", "reason": ".."}}]

Items:
"""
ABOUT = {
    REASON: "It is a libertarian magazine of politics and culture. Each item gives the opening and closing words of an article and the places where it cites a book. Count it as a review only if it discusses a book at some length; columns of brief notices, round-ups of recommendations, excerpts, interviews and news stories are not reviews. Give only the books under review, not others mentioned, and when several are reviewed together list only those that would pass KEEP on their own. KEEP libertarian, liberal, conservative and socialist political thought, legal theory, economic thought and method, ethics, science and society as ideas, and studies of thinkers (Hayek, Rand, Friedman, Mises, Rothbard and the like). DROP policy, politics, politicians, crime, drugs policy, business, technology news, music, film, television, sport and food.",
    LEGACY: "It covers European history, literature, art, politics and thought. Each item is a bare title; a book review carries the title of the book, sometimes with its editors.",
    OECONOMIA: "It covers the history, methodology and philosophy of economics. A review is titled 'Author, Book title'. KEEP the philosophy and method of economics, rationality and choice, value, welfare, justice, markets and morals, liberalism and its critics, and studies of economists who are also read as philosophers or social theorists (Smith, Hume, Mill, Marx, Keynes, Hayek, Sen, Polanyi and the like). DROP macroeconomics, money and banking, histories of the profession, of schools, institutions or techniques, and studies of other economists.",
}

plain = lambda s: re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", s or ""))).strip()
_NOT_REVIEWS = re.compile(r"^(books? received|book reviews?|reviews?|editorial\b.*|editor.?s? .*|introduction|foreword|errat\w+|corrig\w+|correction\b.*|in memoriam\b.*|contributors|announcements?|index\b.*|varia)$", re.I)


# --- fetching ---------------------------------------------------------------
def _get(url, params):
    for attempt in range(4):
        try:
            r = requests.get(url, headers=HEADERS, params=params, timeout=60)
            if r.status_code < 500 and r.status_code != 429:
                return r
        except requests.RequestException:
            if attempt == 3:
                raise
        time.sleep(5 * (attempt + 1))
    r.raise_for_status()
    return r


def pages(item):
    m = re.match(r"(\d+)\s*[-–]\s*(\d+)$", item.get("page") or "")
    return int(m[2]) - int(m[1]) + 1 if m else 0


def crossref_item(work, source):
    """One Crossref record as an item, or None when its length or title shows it is not a review."""
    title = plain((work.get("title") or [""])[0])
    title = title[:len(title) // 2].strip() if len(title) > 40 and title[:len(title) // 2].strip() == title[len(title) // 2:].strip() else title
    year = (work.get("issued", {}).get("date-parts") or [[None]])[0]
    if not title or not work.get("author") or _NOT_REVIEWS.match(title) or not year[0]:
        return None
    # Pages come when the issue does; until then a review looks like an article.
    if source == LEGACY and not (1 <= pages(work) <= 4 and year[0] >= 1999):
        return None
    if source == OECONOMIA and not re.match(r"[^,:?«“]{3,150}, \S", title):
        return None
    a = work["author"]
    first, last = " and ".join(plain(x.get("given")) + (f" {plain(x.get('family'))}" if x is not a[-1] else "") for x in a), plain(a[-1].get("family"))
    m = re.match(r"((?:[A-Z]\. ?)+)(\S.*)", last)   # "Frederick M" + "W. Schweizer"
    if m:
        first, last = f"{first} {m[1].strip()}", m[2]
    doi = work["DOI"].lower()
    return {"source": source, "text": title, "title": title, "link": f"https://doi.org/{doi}", "doi": doi,
            "date": "-".join(f"{n:02d}" for n in [year[0], *([*year[1:], 1, 1])[:2]]), "reviewer": (first, last),
            "access": "Open" if source == OECONOMIA else "Restricted"}


def crossref(source, since=None):
    cursor, out = "*", []
    while True:
        params = {"rows": 500, "cursor": cursor}
        if since:
            params["filter"] = f"from-index-date:{since}"
        r = _get(f"https://api.crossref.org/journals/{ISSN[source]}/works", params)
        r.raise_for_status()
        message = r.json()["message"]
        out += message["items"]
        cursor = message.get("next-cursor")
        if len(message["items"]) < 500 or not cursor:
            return [i for i in (crossref_item(w, source) for w in out) if i]
        time.sleep(1)


BOOKS = 101504   # Reason's "Book Reviews" category
_CITED = re.compile(r"\b(?:pages|pp\.?),? (?:\(?paper\)?,? )?[$£]\d", re.I)


def reason_item(post):
    text = plain(post["content"]["rendered"])
    return {"source": REASON, "text": text, "title": plain(post["title"]["rendered"]), "link": post["link"], "doi": "",
            "date": post["date"][:10], "reviewer": ("", ""), "access": "Open"}


def reason(since=None, **query):
    """Pieces filed as book reviews, or matching another query of the site's index."""
    out = []
    for page in range(1, 60):
        params = {"per_page": 50, "page": page, "_fields": "link,date,title,content", **(query or {"categories": BOOKS})}
        if since:
            params["after"] = f"{since}T00:00:00"
        r = _get("https://reason.com/wp-json/wp/v2/posts", params)
        if r.status_code == 400:   # past the last page
            break
        r.raise_for_status()
        out += r.json()
        if len(r.json()) < 50:
            break
        time.sleep(1.5)
    return [reason_item(p) for p in out]


def reason_author(link):
    """The byline, which only the page itself carries."""
    time.sleep(1)
    r = _get(link, {})
    names = [plain(n) for n in re.findall(r'<meta name="author" content="([^"]+)"', r.text)] if r.ok else []
    names = [n for m in names for n in re.split(r",? and |, ", m) if n and "Reason" not in n and "Staff" not in n]
    return authors(names)


# --- reading ----------------------------------------------------------------
def _said(name, text):
    """Does the item itself carry these words?"""
    have = set(db.book_words(text).split())
    words = db.book_words(name).split()
    return bool(words) and sum(w in have for w in words) >= len(words) * .85


def split_name(name):
    name = re.sub(r",? (Jr|Sr|II|III|IV)\.?$", lambda m: f"\0{m[1]}", name.strip())
    base, _, suffix = name.partition("\0")
    parts = base.split()
    if not parts:
        return "", ""
    n = len(parts) - 1
    while n > 1 and parts[n - 1] in {"de", "von", "van", "der", "den", "du", "di", "la", "le", "del", "da", "dos", "ten", "ter", "zu"}:
        n -= 1
    return " ".join(parts[:n]), " ".join(parts[n:]) + (f" {suffix}." if suffix in ("Jr", "Sr") else f" {suffix}" if suffix else "")


def authors(names):
    """Several authors as the index writes them: the last surname alone in the surname field."""
    names = [n for n in names if n]
    if not names:
        return "", ""
    first, last = split_name(names[-1])
    if len(names) == 1:
        return first, last
    return ", ".join(names[:-1]) + f" and {first}", last


def shown(item):
    """What the model sees of an item."""
    t = item["text"]
    if item["source"] != REASON:
        return t
    cited = [t[max(0, m.start() - 170):m.end() + 6] for m in _CITED.finditer(t)][:4]
    return "\n   ".join([f"Title: {item['title']}", f"Opening: {t[:480]}", *(f"Cites: {c}" for c in cited), f"Closing: {t[-160:]}"])


def _ask(client, batch):
    source = batch[0]["source"]
    text = "".join(f"\n{n}. {shown(i)}" for n, i in enumerate(batch, 1))
    for _ in range(2):
        reply = client.messages.create(model=MODEL, max_tokens=8000, messages=[
            {"role": "user", "content": PROMPT.format(source=source, about=ABOUT[source]) + text}])
        found = re.search(r"\[.*\]", "".join(b.text for b in reply.content if b.type == "text"), re.S)
        try:
            return {int(v["item"]): v for v in json.loads(found.group(0))}
        except (AttributeError, ValueError, KeyError, TypeError):
            continue
    return {}


def read(items, client=None, workers=4):
    """Adds verdict, reason, books and reviewer to each item. An unanswered item keeps verdict None."""
    if client is None:
        import anthropic
        client = anthropic.Anthropic(max_retries=5)
    batches = [[i for i in items if i["source"] == s][n:n + 12] for s in dict.fromkeys(i["source"] for i in items)
               for n in range(0, sum(i["source"] == s for i in items), 12)]

    def run(batch):
        try:
            answers = _ask(client, batch)
        except Exception as e:
            log.warning(f"Reading failed, left for next time: {type(e).__name__}: {str(e)[:100]}")
            answers = {}
        for n, item in enumerate(batch, 1):
            v = answers.get(n)
            item.update(verdict=None, reason="", books=[])
            if not v:
                continue
            item["reason"], item["likely"] = str(v.get("reason", ""))[:80], plain(v.get("likely"))
            whole = f"{item['title']} {item['text']}"
            for b in v.get("books") or []:
                title = plain(b.get("title"))
                if title and _said(title, whole) and (item["source"] != REASON or db.book_words(re.split(r"[:?]", title)[0]) in db.book_words(whole)):
                    item["books"].append((title, [plain(a) for a in b.get("authors") or [] if _said(a, whole)]))
            item["verdict"] = ("not a review" if not v.get("review") or not item["books"] else "keep" if v.get("keep") else "drop")
    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(run, batches))
    return items


# --- authors for bare titles ------------------------------------------------
def _library(query):
    time.sleep(1)
    try:
        r = _get("https://openlibrary.org/search.json", {**query, "fields": "title,subtitle,author_name,first_publish_year", "limit": 20})
        return r.json().get("docs", []) if r.ok else []
    except (requests.RequestException, ValueError):
        return []


def find_author(title, year, conn, likely=""):
    """(first, last) for a title nobody else shares, from our index, then Open Library.

    ``likely`` is a guess: it counts once either of them has that person as an author of the title."""
    straight = lambda s: s.replace("’", "'")
    title = straight(title)
    main = re.split(r"[:.?]", title)[0].strip()
    words, head = db.book_words(title), db.book_words(main)
    guess = db.book_words(split_name(likely)[1]).split()[-1:] if likely else []

    def pick(shelf):
        """The guessed author if one of these books is theirs; else the only author of this very title."""
        shelf = [(straight(t), p) for t, p in shelf]
        for t, p in shelf:
            if guess and guess[0] in db.book_words(f"{p[0]} {p[1]}").split() and db.book_words(re.split(r"[:.?]", t)[0]) == head:
                return p
        people = [p for t, p in shelf if db.book_words(t) == words or (len(head.split()) >= 4 and db.book_words(re.split(r"[:.?]", t)[0]) == head)]
        if len({db.book_words(last) for _, last in people}) == 1 and len(words.split()) > 1:
            return max(people, key=lambda q: len(q[0] or ""))
        return None

    if not head:
        return None
    rows = conn.execute("SELECT DISTINCT book_author_first_name, book_author_last_name, book_title FROM reviews "
                        "WHERE replace(book_title, char(8217), char(39)) LIKE ? AND book_author_last_name <> ''", (main + "%",)).fetchall()
    found = pick([(db.split_symposium_label(t)[0], (f or "", last)) for f, last, t in rows])
    if found:
        return found
    for query in ([{"title": main, "author": likely}] if likely else []) + [{"title": title.replace(":", " ")}]:
        found = pick([(d.get("title", "") + (f": {d['subtitle']}" if d.get("subtitle") else ""),
                       authors([re.sub(r"^([^,]+), ([^,]+)$", r"\2 \1", a) for a in d["author_name"][:4]]))
                      for d in _library(query) if d.get("author_name") and (d.get("first_publish_year") or 0) <= int(year)])
        if found:
            return found
    return None


# --- the index --------------------------------------------------------------
def records(item, conn):
    """The rows for one kept item: a second book gets the link with #book2."""
    out = []
    for n, (title, names) in enumerate(item["books"], 1):
        title = re.sub(r"\.? (Edited|Translated|Ed\.|Trans\.) by .*$", "", title).strip(" .,") if item["source"] == LEGACY else title.strip(" .,")
        first, last = authors(names) if names else (find_author(title, item["date"][:4], conn, item.get("likely", "") if n == 1 else "") or ("", ""))
        out.append({"book_title": title, "book_author_first_name": first, "book_author_last_name": last,
                    "reviewer_first_name": item["reviewer"][0], "reviewer_last_name": item["reviewer"][1],
                    "publication_source": item["source"], "publication_date": item["date"],
                    "review_link": item["link"] + (f"#book{n}" if n > 1 else ""), "doi": item["doi"] if n == 1 else "",
                    "access_type": item["access"], "entry_type": "review"})
    return out


def new(items):
    return [i for i in items if not db.review_link_exists(i["link"]) and not (i["doi"] and db.doi_exists(i["doi"]))]


def run(days=60, dry_run=False, client=None):
    """The weekly check. A window much wider than a week, because pages arrive late and a failed item is simply tried again."""
    since, stats = (date.today() - timedelta(days=days)).isoformat(), {"new": 0, "added_reviews": [], "gated_out": [], "failed": []}
    items = []
    for name in (*ISSN, REASON):
        try:
            items += new(reason(since) if name == REASON else crossref(name, since))
        except (requests.RequestException, ValueError, KeyError) as e:
            log.error(f"{name}: {type(e).__name__}: {str(e)[:120]}")
            stats["failed"].append(name)
    read(items, client) if items else None
    with closing(db._connect()) as conn:
        for item in items:
            if item["source"] == REASON and item["verdict"] == "keep":
                item["reviewer"] = reason_author(item["link"])
            if item["verdict"] in ("drop", "not a review"):
                stats["gated_out"].append(f"{item['source']}: {item['title'][:60]} ({item['reason'] or item['verdict']})")
                if not dry_run:
                    db.exclude_link(item["link"], f"relevance gate: {item['reason'] or item['verdict']}")
            elif item["verdict"] == "keep":
                for r in records(item, conn):
                    if not dry_run:
                        db.insert_review(r)
                    stats["new"] += 1
                    stats["added_reviews"].append({"book_title": r["book_title"], "journal": r["publication_source"],
                                                   "book_author": f"{r['book_author_first_name']} {r['book_author_last_name']}".strip(),
                                                   "reviewer": f"{r['reviewer_first_name']} {r['reviewer_last_name']}".strip()})
    return stats


if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO)
    print(json.dumps(run(dry_run="--apply" not in sys.argv), ensure_ascii=False, indent=1))
