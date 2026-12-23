#!/usr/bin/env python3
"""
Send per-book / per-author alert emails to followers.

Runs in the weekly pipeline after the DB sync: fetches verified follows from
the Fly.io subscribers DB (same fly-ssh path as send_digest), matches them
against newly published catalog additions, and sends one
email per follower listing all their hits. Quiet weeks send nothing.

Matching (uses db.norm_follow_value — diacritic-stripped lowercase alnum):
- author follow: the normalized follow value must appear as a token substring
  of the normalized "first last" author string (so joined multi-author
  strings like "Stephen Macedo and Frances Lee" match a "Frances Lee" follow).
- book follow: match the chosen slug after resolving redirects.
- contributions to a book symposium count too, and arrive as one item.
- legacy and explicit title-only alerts: normalized titles must match exactly, or one must extend the
  other at a word boundary (handles subtitle-present/absent variants).
"""

from contextlib import closing
import logging
import os
import sqlite3
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import db
from notify import send_follow_alert
from scripts import mail_delivery as delivery

log = logging.getLogger("follow_alerts")


def _get_follows_from_fly():
    return delivery.fetch_verified("follow")


def _title_matches(norm_follow: str, norm_title: str) -> bool:
    if not norm_follow or not norm_title:
        return False
    if norm_follow == norm_title:
        return True
    longer, shorter = ((norm_title, norm_follow)
                       if len(norm_title) >= len(norm_follow)
                       else (norm_follow, norm_title))
    return len(shorter) >= 10 and longer.startswith(shorter + " ")


def _author_matches(norm_follow: str, norm_author: str) -> bool:
    if not norm_follow or not norm_author:
        return False
    return f" {norm_follow} " in f" {norm_author} "


def match_follows(follows, reviews, redirects=None):
    """Group matches per email: {email: [{follow_value, follow_type, token,
    reviews: [...]}]}."""
    per_email = {}
    for f in follows:
        hits = []
        for r in reviews:
            if (r.get("created_at") or "") < (f.get("created_at") or ""):
                continue
            author = " ".join(filter(None, [r.get("book_author_first_name"),
                                            r.get("book_author_last_name")]))
            if f["follow_type"] == "book":
                identity = f["norm_value"]
                if identity.startswith("slug:"):
                    slug = identity[5:]
                    ok = (redirects or {}).get(slug, slug) == r.get("book_slug")
                else:
                    ok = _title_matches(identity, db.norm_follow_value(r.get("book_title")))
            else:
                ok = _author_matches(f["norm_value"], db.norm_follow_value(author))
            if ok:
                link = r.get("review_link") or (
                    f"https://doi.org/{r['doi']}" if r.get("doi") else
                    "https://philreviews.org")
                hits.append({
                    "id": r.get("id"),
                    "group": (r.get("symposium_group") or "") if r.get("entry_type") == "symposium" else "",
                    "continues": bool(r.get("symposium_continues")),
                    "book_slug": r.get("book_slug") or "",
                    "role": db.split_symposium_label(r.get("book_title"))[1],
                    "contribution": r.get("contribution_title") or "",
                    "book_title": db.split_symposium_label(r.get("book_title"))[0],
                    "book_author": author,
                    "reviewer": " ".join(filter(None, [r.get("reviewer_first_name"),
                                                       r.get("reviewer_last_name")])),
                    "journal": r.get("publication_source", ""),
                    "link": link,
                })
        if hits:
            per_email.setdefault(f["email"], []).append({
                "follow_value": f["follow_value"],
                "follow_type": f["follow_type"],
                "token": f["token"],
                "reviews": hits,
            })
    return per_email


def _unsent(matches, seen):
    """Keep the unsubscribe links for overlapping alerts but list each review once."""
    pending, ids = [], set()
    for match in matches:
        rows = [r for r in match["reviews"] if r["id"] not in seen]
        if rows:
            pending.append(dict(match, reviews=[r for r in rows if r["id"] not in ids]))
            ids.update(r["id"] for r in rows)
    return pending, ids


def send_follow_alerts(since_utc=None, dry_run=False):
    """An explicit date is for local previews only. Real sends use the durable cursor."""
    if since_utc and not dry_run:
        raise ValueError("Use the published checkpoint for delivery")
    catalog = closing(db.open_catalog()) if since_utc else delivery.published_catalog()
    with delivery.batch("follow", dry_run) as batch, catalog as conn:
        conn.row_factory = sqlite3.Row
        if batch.lower is None:
            if not since_utc:
                raise RuntimeError("Run the updated weekly job to initialize follow delivery")
            batch.advance(0)
        rows = delivery.additions(conn, batch.lower, since_utc)
        reviews = rows
        # Later contributions to a symposium are announced as such.
        first = min((r["id"] for r in rows), default=0)
        known = {g: conn.execute("SELECT 1 FROM reviews WHERE symposium_group=? AND id<? LIMIT 1",
                                 (g, first)).fetchone() is not None
                 for g in {r.get("symposium_group") for r in rows} if g}
        for r in rows:
            r["symposium_continues"] = known.get(r.get("symposium_group"), False)
        redirects = dict(conn.execute("SELECT old_slug,new_slug FROM book_slug_redirects"))
        follows = _get_follows_from_fly() if reviews else []
        if follows is None:
            raise RuntimeError("Follow fetch failed")
        sent = total = failed = 0
        for email, matches in match_follows(follows, reviews, redirects).items():
            pending, ids = _unsent(matches, batch.sent(email))
            total += len(ids)
            if not ids or dry_run:
                continue
            if send_follow_alert(email, pending):
                batch.record(email, ids)
                sent += 1
            else:
                failed += 1
        if failed:
            raise RuntimeError(f"Follow delivery failed for {failed} recipients. Retry alerts.")
        if rows and not since_utc:
            batch.advance(rows[-1]["id"])
        return {"follows": len(follows), "emails_sent": sent, "matches": total}


if __name__ == "__main__":
    import argparse
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("since", nargs="?", help="local preview only, UTC")
    parser.add_argument("--apply", action="store_true", help="send outstanding published alerts")
    args = parser.parse_args()
    print(send_follow_alerts(args.since, dry_run=not args.apply))
