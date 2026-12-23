#!/usr/bin/env python3
"""
Send weekly digest emails to verified subscribers.

Reads newly indexed entries from the verified release, groups by
subscriber preferences (subfield filters), and sends personalized digests.

Usage:
    python3 scripts/send_digest.py          # normal run
    python3 scripts/send_digest.py --dry-run  # preview without sending
"""

import os
import sys
from datetime import date, datetime, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
from notify import send_email, FROM_PUBLIC, BASE_URL
from scraper_base import setup_logging, notify_failure
from scripts import mail_delivery as delivery

log = setup_logging("send_digest", os.path.join(ROOT, "scripts", "send_digest.log"))


def _get_subscribers_from_fly():
    return delivery.fetch_verified("digest")


def _sections(reviews, label_all=False):
    """Show issue dates independently of when PhilReviews added each entry."""
    today = date.today()
    recent, older, upcoming, unknown = {}, {}, {}, {}
    for row in reviews:
        raw = (row.get("publication_date") or "").strip()
        label = raw[:4] if raw[:4].isdigit() else ""
        try:
            day = date.fromisoformat(raw)
        except ValueError:
            # Only put a partial date in a category when it is unambiguous.
            if raw.endswith("-00"):
                raw = raw[:-3]
            if len(raw) == 7 and raw[4] == "-" and raw[5:].isdigit() and 1 <= int(raw[5:]) <= 12:
                label = raw
            current = today.isoformat()[:len(label)]
            category = (unknown if not label or label == current else
                        upcoming if label > current else older)
        else:
            label = day.isoformat()
            category = upcoming if day > today else older if day < today - timedelta(days=30) else recent
        journal = row.get("publication_source") or "Unknown journal"
        category.setdefault(journal, []).append((row, label))
    for title, journals in (("Recent issues", recent), ("Earlier issues", older),
                            ("Future issue dates", upcoming), ("Other additions", unknown)):
        for index, journal in enumerate(sorted(journals)):
            yield title if index == 0 or label_all else None, journal, journals[journal]


# A bulk import can index thousands of old reviews in a week (14,419 in one
# week of November 2026). Name the newest few and count the rest.
MAX_OLDER = 50


def _cap_older(reviews):
    """Return (reviews to list, how many older ones are only counted)."""
    recent = {r["id"] for title, _, entries in _sections(reviews, label_all=True)
              if title in ("Recent issues", "Future issue dates") for r, _ in entries}
    older = [r for r in reviews if r["id"] not in recent]
    older.sort(key=lambda r: ((r.get("publication_date") or ""), r["id"]), reverse=True)
    keep = recent | {r["id"] for r in older[:MAX_OLDER]}
    return [r for r in reviews if r["id"] in keep], max(0, len(older) - MAX_OLDER)


def _omitted_line(omitted):
    return (f"We also added {omitted:,} older review{'s' if omitted != 1 else ''} "
            "not listed here. You can find them by searching the site.")


def filter_for_subscriber(reviews, subfields_str):
    """Filter reviews to match subscriber's subfield preferences."""
    if subfields_str == "all":
        return reviews
    wanted = set(subfields_str.split(","))
    return [
        r for r in reviews
        if (r.get("subfield_primary") or "") in wanted
        or (r.get("subfield_secondary") or "") in wanted
    ]


def get_digest_question(conn, dry_run=False):
    """This Monday's approved Question of the Week, or None.

    The question goes in only if its page is already live: the email links to
    the answer, and a link that 404s is worse than no question."""
    q = db._question_row(conn.execute(
        f"SELECT {db._Q_COLS} FROM weekly_questions WHERE status='approved' AND week_of=?",
        (date.today().isoformat(),)).fetchone())
    if not q:
        log.info("No approved Question of the Week for today.")
        return None
    url = f"{BASE_URL}/question/{q['id']}"
    try:
        import requests
        ok = requests.get(url, timeout=20).status_code == 200
    except Exception:
        ok = False
    if not ok:
        log.error(f"Question {q['id']} is approved but {url} is not live; leaving it out.")
        if dry_run:
            return None
        try:
            send_email("[PhilReviews] Question of the Week left out of the digest",
                       f"Question {q['id']} is approved for today, but {url} did not load, "
                       "so the digest went without it. Has the app been deployed?")
        except Exception as exc:
            log.error("Could not send question alert (%s)", type(exc).__name__)
        return None
    return q


def _question_text(q):
    if not q:
        return []
    lines = ["QUESTION OF THE WEEK", q["question"]]
    lines += [f"  {'ABCD'[i]}) {c}" for i, c in enumerate(q["choices"])]
    lines += [f"See the answer: {BASE_URL}/question/{q['id']}", ""]
    return lines


def format_digest(reviews, token, question=None, omitted=0):
    """Format a plain-text digest email."""
    lines = [
        "PhilReviews Weekly Digest",
        f"{datetime.now():%B %d, %Y}",
        "",
    ] + _question_text(question) + [
        f"{len(reviews) + omitted:,} newly indexed review{'s' if len(reviews) + omitted != 1 else ''}",
        "",
    ]

    for section, journal, entries in _sections(reviews):
        if section:
            lines.extend([section.upper(), ""])
        lines.append(f"--- {journal} ---")
        for r, issue in entries:
            title = r.get("book_title", "?")
            author = " ".join(filter(None, [
                r.get("book_author_first_name", ""),
                r.get("book_author_last_name", ""),
            ]))
            reviewer = " ".join(filter(None, [
                r.get("reviewer_first_name", ""),
                r.get("reviewer_last_name", ""),
            ]))
            link = r.get("review_link") or ""
            if not link and r.get("doi"):
                link = f"https://doi.org/{r['doi']}"

            entry = f"  {title}"
            if author:
                entry += f" by {author}"
            if reviewer:
                entry += f" (rev. {reviewer})"
            lines.append(entry + (f" [{issue}]" if issue else ""))
            if link:
                lines.append(f"    {link}")
        lines.append("")

    if omitted:
        lines.extend([_omitted_line(omitted), ""])
    lines.extend([
        "---",
        f"Browse all reviews: {BASE_URL}",
        f"Unsubscribe: {BASE_URL}/unsubscribe?token={token}",
    ])

    return "\n".join(lines)


def _h(s):
    """HTML-escape."""
    import html as _html
    return _html.escape(str(s or ""))


def _question_html(q, navy, rule, grey):
    if not q:
        return ""
    url = f"{BASE_URL}/question/{q['id']}"
    choices = "".join(
        f'<a href="{url}?pick={i}" style="display:block;margin:6px 0;padding:9px 12px;'
        f'border:1px solid {rule};border-radius:6px;background:#ffffff;color:#22303a;'
        f'text-decoration:none;font-size:15px;"><b style="color:{navy};">{"ABCD"[i]}</b>'
        f'&nbsp;&nbsp;{_h(c)}</a>'
        for i, c in enumerate(q["choices"]))
    return f"""\
  <div style="background:#eaf1f5;border-radius:8px;padding:16px 18px;margin:0 0 24px;">
    <div style="font-family:Helvetica,Arial,sans-serif;font-size:11px;color:{navy};
         text-transform:uppercase;letter-spacing:1.5px;font-weight:bold;margin-bottom:6px;">
      Question of the Week</div>
    <div style="font-size:17px;line-height:1.4;font-weight:bold;margin-bottom:8px;">{_h(q['question'])}</div>
    <div style="font-family:Helvetica,Arial,sans-serif;">{choices}</div>
    <div style="font-family:Helvetica,Arial,sans-serif;font-size:12.5px;color:{grey};margin-top:8px;">
      Pick one to see the answer.</div>
  </div>
"""


def format_digest_html(reviews, token, question=None, omitted=0):
    """Styled HTML version of the digest (sent alongside the plain-text
    fallback). Email-client constraints: inline styles only, no web fonts
    (Georgia/serif approximates the site's Libre Baskerville), single-column
    layout that survives Gmail/Outlook/Apple Mail."""
    navy = "#1a3a5c"
    rule = "#d7e1ea"
    grey = "#4a5a68"

    parts = [f"""\
<!DOCTYPE html>
<html><body style="margin:0;padding:0;background:#f4f7fa;">
<div style="max-width:640px;margin:0 auto;padding:24px 16px;
     font-family:Georgia,'Times New Roman',serif;color:#22303a;">
  <div style="text-align:center;padding:18px 0 6px;">
    <a href="{BASE_URL}" style="text-decoration:none;">
      <span style="font-size:26px;font-weight:bold;color:{navy};
            letter-spacing:0.5px;">Phil<span style="color:#7a93ab;">Reviews</span></span>
    </a>
    <div style="font-family:Helvetica,Arial,sans-serif;font-size:12px;color:{grey};
         text-transform:uppercase;letter-spacing:2px;margin-top:6px;">
      Weekly Digest &middot; {datetime.now():%B %-d, %Y}</div>
  </div>
  <div style="border-top:2px solid {navy};margin:14px 0 18px;"></div>
  <p style="font-size:15px;margin:0 0 20px;color:{grey};text-align:center;">
    {len(reviews) + omitted:,} newly indexed review{'s' if len(reviews) + omitted != 1 else ''} of philosophy books</p>
""", _question_html(question, navy, rule, grey)]

    for section, journal, entries in _sections(reviews):
        if section:
            parts.append(f'<h2 style="color:{navy};font-size:18px;">{section}</h2>')
        parts.append(f"""\
  <div style="font-family:Helvetica,Arial,sans-serif;font-size:12px;color:{navy};
       text-transform:uppercase;letter-spacing:1.5px;font-weight:bold;
       border-bottom:1px solid {rule};padding-bottom:4px;margin:22px 0 10px;">
    {_h(journal)}</div>
""")
        for r, issue in entries:
            title = _h(r.get("book_title", "?"))
            author = " ".join(filter(None, [r.get("book_author_first_name", ""),
                                            r.get("book_author_last_name", "")]))
            reviewer = " ".join(filter(None, [r.get("reviewer_first_name", ""),
                                              r.get("reviewer_last_name", "")]))
            link = r.get("review_link") or (
                f"https://doi.org/{r['doi']}" if r.get("doi") else "")
            title_html = (f'<a href="{_h(link)}" style="color:{navy};'
                          f'text-decoration:none;border-bottom:1px solid {rule};">'
                          f'{title}</a>' if link else title)
            byline = f' <span style="color:{grey};">by {_h(author)}</span>' if author else ""
            rev_line = (f'<div style="font-family:Helvetica,Arial,sans-serif;'
                        f'font-size:12.5px;color:{grey};margin-top:2px;">'
                        f'Reviewed{" by " + _h(reviewer) if reviewer else ""}</div>'
                        if reviewer else "")
            if issue:
                rev_line += f'<div style="font-size:12px;color:{grey};">{_h(issue)}</div>'
            parts.append(f"""\
  <div style="margin:0 0 12px;">
    <div style="font-size:15.5px;line-height:1.45;">{title_html}{byline}</div>
    {rev_line}
  </div>
""")

    if omitted:
        parts.append(f'<p style="font-size:14px;color:{grey};">{_omitted_line(omitted)}</p>')
    parts.append(f"""\
  <div style="border-top:1px solid {rule};margin:26px 0 14px;"></div>
  <div style="text-align:center;font-family:Helvetica,Arial,sans-serif;
       font-size:12.5px;color:{grey};line-height:2;">
    <a href="{BASE_URL}" style="color:{navy};">Browse all reviews</a>
    &nbsp;&middot;&nbsp;
    <a href="{BASE_URL}/unsubscribe?token={token}" style="color:{grey};">Unsubscribe</a><br>
    You're receiving this because you subscribed at philreviews.org.
  </div>
</div>
</body></html>""")
    return "".join(parts)


def run_digest(dry_run=False):
    with delivery.batch("digest", dry_run) as batch, delivery.published_catalog() as catalog:
        if batch.lower is None:
            # One-time bootstrap. Persist before fetching so a delayed retry
            # never shifts the start forward and loses eligible entries.
            lower = catalog.execute("SELECT coalesce(max(id),0) FROM reviews "
                                    "WHERE created_at < ?", (batch.cutoff,)).fetchone()[0]
            batch.advance(lower)
        reviews = delivery.additions(catalog, batch.lower)
        if not reviews:
            log.info("No new entries for this digest")
            return 0
        recipients = _get_subscribers_from_fly()
        if recipients is None:
            raise RuntimeError("Subscriber fetch failed")
        question = get_digest_question(catalog, dry_run) if recipients else None
        sent = failed = 0
        for sub in recipients:
            email = sub["email"]
            seen = batch.sent(email)
            items = [r for r in filter_for_subscriber(reviews, sub["subfields"]) if r["id"] not in seen]
            if not items:
                continue
            if dry_run:
                log.info("Preview: %d matching entries", len(items))
                continue
            subject = f"[PhilReviews] {len(items):,} newly indexed review{'s' if len(items) != 1 else ''}"
            shown, omitted = _cap_older(items)
            body = format_digest(shown, sub["token"], question, omitted)
            html = format_digest_html(shown, sub["token"], question, omitted)
            if send_email(subject, body, to=email, from_addr=FROM_PUBLIC, html_body=html):
                batch.record(email, [r["id"] for r in items])
                sent += 1
            else:
                failed += 1
        log.info("Digest: %d additions, %d accepted, %d failed", len(reviews), sent, failed)
        if failed:
            raise RuntimeError(f"Digest delivery failed for {failed} recipients. Retry the digest.")
        batch.advance(reviews[-1]["id"])
        return sent


def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    try:
        run_digest(args.dry_run)
    except Exception:
        # send_email never raises with an address in it; the cause is needed here.
        log.exception("Digest incomplete")
        if not args.dry_run:
            msg = "Check scripts/send_digest.log, then rerun python3 scripts/send_digest.py."
            notify_failure("weekly_digest", msg)
            send_email("[PhilReviews] Weekly digest incomplete", msg)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
