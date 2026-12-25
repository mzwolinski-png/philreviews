#!/usr/bin/env python3
"""
PhilReviews weekly update — single unified script.

Default run: NDPR + Daily Nous + Unpopulist + Crossref delta check.
Then: classify → integrity check → sync to Fly.io → admin email → subscriber digest.

Usage:
    python3 update.py              # full weekly update (all scrapers)
    python3 update.py --crossref   # Crossref delta check only
    python3 update.py --ndpr       # NDPR only
    python3 update.py --daily-nous # Daily Nous only
    python3 update.py --mainstream # mainstream media scraper (uses API quota)
    python3 update.py --dry-run    # don't write to database
"""

import argparse
from contextlib import closing
import tempfile
import json
import fcntl
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

# Ensure imports work regardless of cwd
ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import db
from deploy import WEEKLY_STATE, sync_to_fly
from scripts import mail_delivery
from notify import send_run_summary
from scraper_base import setup_logging, notify_failure

LOG_FILE = os.path.join(ROOT, "scripts", "weekly_update.log")
STATE_FILE = str(WEEKLY_STATE)

log = setup_logging("update", LOG_FILE)


def count_reviews():
    with closing(db.open_catalog()) as conn:
        n = conn.execute("SELECT COUNT(*) FROM reviews").fetchone()[0]
        if not n:
            raise RuntimeError("Refusing to update an empty review catalog")
        return n


# --- State management (for Crossref delta) ---

def load_state() -> dict:
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            return json.load(f)
    return {}


def save_state(state: dict):
    # A killed process must not leave a truncated checkpoint.
    with tempfile.NamedTemporaryFile("w", dir=os.path.dirname(STATE_FILE),
                                     delete=False) as tmp:
        try:
            json.dump(state, tmp, indent=2)
            tmp.flush()
            os.fsync(tmp.fileno())
            os.replace(tmp.name, STATE_FILE)
        finally:
            if os.path.exists(tmp.name):
                os.unlink(tmp.name)


def get_from_date(state: dict) -> str:
    last_run = state.get("last_run")
    if last_run:
        dt = datetime.fromisoformat(last_run) - timedelta(days=2)
    else:
        dt = datetime.now() - timedelta(days=14)
    return dt.strftime("%Y-%m-%d")


# --- Scrapers ---

def run_crossref_delta(from_date, dry_run=False, *, checkpoints=None):
    """Crossref delta check across all journals since from_date."""
    log.info(f"Starting Crossref delta check (since {from_date})...")
    import requests
    from crossref_scraper import (CrossrefReviewScraper, is_book_review, _to_db_fields,
                                  apply_reviews_floor, fill_hume_studies_reviewers)

    scraper = CrossrefReviewScraper()
    total_new = 0
    added_reviews = []
    gated_out = []
    windows = dict(checkpoints or {})
    failed = []
    next_start = (datetime.now(timezone.utc) - timedelta(days=2)).date().isoformat()
    import relevance_gate

    for journal_name in sorted(scraper.JOURNALS.keys()):
        journal_cfg = scraper.JOURNALS.get(journal_name, {})
        detection_mode = journal_cfg.get("detection_mode", "all")
        is_all_reviews = journal_cfg.get("all_reviews", False)

        since = windows.setdefault(journal_name, from_date)
        log.info(f"Checking {journal_name} (since {since})...")
        try:
            params = {
                # crossref_name: Crossref matches container-title exactly, and
                # some journals deposit under a name that differs from ours
                "filter": f"container-title:{journal_cfg.get('crossref_name', journal_name)},"
                          f"from-index-date:{since}",
                "rows": 100, "cursor": "*",
                "mailto": "mzwolinski@sandiego.edu",
            }
            items = []
            while True:
                resp = requests.get(
                    "https://api.crossref.org/works", params=params, timeout=30
                )
                resp.raise_for_status()
                data = resp.json()
                batch = data["message"]["items"]
                if not isinstance(batch, list):
                    raise ValueError("Invalid Crossref items")
                if not batch:
                    break
                items.extend(batch)
                next_cursor = data.get("message", {}).get("next-cursor", "")
                if not next_cursor:
                    if len(batch) >= params["rows"]:
                        raise ValueError("Missing Crossref cursor on a full page")
                    break
                params["cursor"] = next_cursor
                time.sleep(0.5)
        except Exception as e:
            failed.append(journal_name)
            log.error(f"  Error fetching {journal_name}: {e}")
            time.sleep(1)
            continue

        if is_all_reviews:
            reviews = items
        else:
            reviews = [item for item in items if is_book_review(item, detection_mode)]
        reviews = apply_reviews_floor(reviews, journal_cfg.get("reviews_from"))

        if not reviews:
            windows[journal_name] = next_start
            log.info(f"  {journal_name}: {len(items)} items, 0 reviews")
            time.sleep(1)
            continue

        log.info(f"  {journal_name}: {len(items)} items, {len(reviews)} reviews found")

        new_count = 0
        fresh = []
        for item in reviews:
            extracted = scraper.extract_review(item)
            if not extracted:
                continue
            doi = extracted.get("DOI", "")
            link = extracted.get("Review Link", "")
            if doi and db.doi_exists(doi):
                continue
            if link and db.review_link_exists(link):
                continue
            fresh.append(extracted)

        fill_hume_studies_reviewers(fresh)

        if journal_name in relevance_gate.JOURNAL_GUIDANCE and fresh and not dry_run:
            # Journals mostly outside philosophy: drop the plainly unrelated
            fresh, dropped = relevance_gate.screen(fresh, source=journal_name)
            for r in dropped:
                log.info(f"    gate dropped: {r.get('Book Title', '')[:60]} -- {r['_gate_reason']}")
                db.exclude_link(r.get("Review Link", ""), f"relevance gate: {r['_gate_reason']}")
                gated_out.append(f"{journal_name}: {r.get('Book Title', '')[:60]} ({r['_gate_reason']})")

        for extracted in fresh:
            db_record = _to_db_fields(extracted)
            title = db_record.get("book_title", "?")

            if dry_run:
                log.info(f"    [DRY RUN] Would add: {title}")
                new_count += 1
                continue

            db.insert_review(db_record)
            new_count += 1
            log.info(f"    Added: {title}")
            added_reviews.append({
                "book_title": title,
                "book_author": " ".join(filter(None, [
                    db_record.get("book_author_first_name", ""),
                    db_record.get("book_author_last_name", ""),
                ])),
                "journal": journal_name,
                "reviewer": " ".join(filter(None, [
                    db_record.get("reviewer_first_name", ""),
                    db_record.get("reviewer_last_name", ""),
                ])),
            })

        total_new += new_count
        windows[journal_name] = next_start
        time.sleep(1)

    log.info(f"Crossref delta: {total_new} new reviews from {len(scraper.JOURNALS)} journals")
    return {"new": total_new, "journals": len(scraper.JOURNALS), "added_reviews": added_reviews,
            "gated_out": gated_out, "windows": windows, "failed": failed}


def run_ndpr(dry_run=False):
    log.info("Starting NDPR scraper...")
    try:
        from ndpr_scraper import NDPRScraper
        scraper = NDPRScraper()
        reviews = scraper.get_recent_reviews(limit=30)
        if not reviews:
            log.info("NDPR: no reviews found")
            return {"found": 0, "new": 0}
        new_reviews = scraper.check_for_duplicates(reviews)
        new_count = len(new_reviews)
        if new_reviews and not dry_run:
            scraper.add_to_db(new_reviews)
        log.info(f"NDPR: {len(reviews)} found, {new_count} new")
        return {"found": len(reviews), "new": new_count}
    except Exception:
        log.exception("NDPR scraper failed")
        return None


def run_daily_nous(dry_run=False):
    log.info("Starting Daily Nous scraper...")
    try:
        from daily_nous_scraper import DailyNousScraper
        scraper = DailyNousScraper()
        stats = scraper.run_incremental(dry_run=dry_run)
        log.info(f"Daily Nous: {stats.get('reviews_parsed', 0)} parsed, {stats.get('uploaded', 0)} new")
        return stats
    except Exception:
        log.exception("Daily Nous scraper failed")
        return None


def run_philosophy_now(dry_run=False):
    log.info("Starting Philosophy Now scraper...")
    try:
        from philosophy_now_scraper import PhilosophyNowScraper
        scraper = PhilosophyNowScraper()
        stats = scraper.run(dry_run=dry_run)  # incremental by default
        return stats
    except Exception:
        log.exception("Philosophy Now scraper failed")
        return None


def run_lawliberty(dry_run=False):
    log.info("Starting Law & Liberty scraper...")
    try:
        from lawliberty_scraper import LawLibertyScraper
        scraper = LawLibertyScraper()
        stats = scraper.run(dry_run=dry_run)  # incremental via RSS
        return stats
    except Exception:
        log.exception("Law & Liberty scraper failed")
        return None


def run_public_discourse(dry_run=False):
    log.info("Starting Public Discourse scraper...")
    try:
        from public_discourse_scraper import PublicDiscourseScraper
        scraper = PublicDiscourseScraper()
        stats = scraper.run(dry_run=dry_run)  # 2 feed pages by default
        return stats
    except Exception:
        log.exception("Public Discourse scraper failed")
        return None


def run_bjps(dry_run=False):
    log.info("Starting BJPS Review of Books scraper...")
    try:
        from bjps_scraper import BJPSScraper
        scraper = BJPSScraper()
        stats = scraper.run(dry_run=dry_run)
        return stats
    except Exception:
        log.exception("BJPS scraper failed")
        return None


def run_syndicate(dry_run=False):
    log.info("Starting Syndicate scraper...")
    try:
        from syndicate_scraper import SyndicateScraper
        scraper = SyndicateScraper()
        stats = scraper.run(dry_run=dry_run)
        return stats
    except Exception:
        log.exception("Syndicate scraper failed")
        return None


def run_crb(dry_run=False):
    log.info("Starting Claremont Review of Books scraper...")
    try:
        from crb_scraper import CRBScraper
        scraper = CRBScraper()
        stats = scraper.run(dry_run=dry_run)  # RSS feed incremental
        return stats
    except Exception:
        log.exception("CRB scraper failed")
        return None


def run_tpm(dry_run=False):
    """TPM Archive is historical (1998-2021), no new reviews expected."""
    # Skipping in weekly runs since the archive site has stopped publishing
    return None


def run_quillette(dry_run=False):
    log.info("Starting Quillette scraper...")
    try:
        from quillette_scraper import QuilletteScraper
        scraper = QuilletteScraper()
        stats = scraper.run(dry_run=dry_run)  # first 2 pages
        return stats
    except Exception:
        log.exception("Quillette scraper failed")
        return None


def run_apa_blog(dry_run=False):
    log.info("Starting APA Blog scraper...")
    try:
        from apa_blog_scraper import APABlogScraper
        scraper = APABlogScraper()
        stats = scraper.run(dry_run=dry_run)  # first 2 pages
        return stats
    except Exception:
        log.exception("APA Blog scraper failed")
        return None


def run_tir(dry_run=False):
    log.info("Starting The Independent Review scraper...")
    try:
        from tir_scraper import TIRScraper
        scraper = TIRScraper()
        stats = scraper.run(dry_run=dry_run)  # last 4 issues
        if stats and stats.get("blocked"):
            log.warning("TIR skipped: independent.org is behind a Cloudflare "
                        "challenge (no Crossref DOIs exist as a fallback)")
        return stats
    except Exception:
        log.exception("TIR scraper failed")
        return None


def run_radical_philosophy(dry_run=False):
    log.info("Starting Radical Philosophy scraper...")
    try:
        from radical_philosophy_scraper import RadicalPhilosophyScraper
        scraper = RadicalPhilosophyScraper()
        stats = scraper.run(dry_run=dry_run, max_pages=2)  # recent 200 posts
        return stats
    except Exception:
        log.exception("Radical Philosophy scraper failed")
        return None


def run_marx_philosophy(dry_run=False):
    log.info("Starting Marx & Philosophy Review of Books scraper...")
    try:
        from marx_philosophy_scraper import MarxPhilosophyScraper
        return MarxPhilosophyScraper().run(dry_run=dry_run)  # stops at the first page with nothing new
    except Exception:
        log.exception("Marx & Philosophy scraper failed")
        return None


def run_bmcr(dry_run=False):
    log.info("Starting Bryn Mawr Classical Review scraper (ancient philosophy only)...")
    try:
        from bmcr_scraper import BMCRScraper
        return BMCRScraper().run(dry_run=dry_run)  # current and previous month
    except Exception:
        log.exception("BMCR scraper failed")
        return None


def run_mm(dry_run=False):
    log.info("Starting Markets & Morality scraper...")
    try:
        from mm_scraper import MMScraper
        scraper = MMScraper()
        stats = scraper.run(dry_run=dry_run)  # RSS feed (incremental)
        return stats
    except Exception:
        log.exception("Markets & Morality scraper failed")
        return None


def run_cosmos_taxis(dry_run=False):
    log.info("Starting Cosmos + Taxis scraper...")
    try:
        from cosmos_taxis_scraper import CosmosTaxisScraper
        scraper = CosmosTaxisScraper()
        # C+T deposits nothing with Crossref, so its own issue pages are the
        # only route in. Defaults to this year and last: back issues never
        # change, and --backfill walks the lot.
        return scraper.run(dry_run=dry_run)
    except Exception:
        log.exception("Cosmos + Taxis scraper failed")
        return None


def run_atlantic(dry_run=False):
    log.info("Starting The Atlantic scraper...")
    try:
        from atlantic_scraper import AtlanticScraper
        scraper = AtlanticScraper()
        stats = scraper.run(dry_run=dry_run)  # books/culture feed (incremental)
        return stats
    except Exception:
        log.exception("The Atlantic scraper failed")
        return None


def run_unpopulist(dry_run=False):
    log.info("Starting Unpopulist scraper...")
    try:
        from unpopulist_scraper import UnpopulistScraper
        scraper = UnpopulistScraper()
        stats = scraper.run(dry_run=dry_run)
        log.info(f"Unpopulist: {stats.get('found', 0)} found, {stats.get('new', 0)} new")
        return stats
    except Exception:
        log.exception("Unpopulist scraper failed")
        return None


def run_mainstream(dry_run=False, active_since_days=None, limit=None):
    log.info("Starting mainstream media scraper...")
    try:
        from dotenv import load_dotenv
        load_dotenv()
        from mainstream_review_scraper import MainstreamReviewScraper
        scraper = MainstreamReviewScraper(
            google_api_key=os.environ.get("GOOGLE_CSE_API_KEY"),
            google_cx=os.environ.get("GOOGLE_CSE_CX"),
            guardian_api_key=os.environ.get("GUARDIAN_API_KEY"),
            nyt_api_key=os.environ.get("NYT_API_KEY"),
            brave_api_key=os.environ.get("BRAVE_API_KEY"),
        )
        stats = scraper.run(dry_run=dry_run, active_since_days=active_since_days,
                            limit=limit)
        log.info(f"Mainstream: {stats.get('results_verified', 0)} verified, {stats.get('uploaded', 0)} uploaded")
        return stats
    except Exception:
        log.exception("Mainstream scraper failed")
        return None


def _get_subscriber_count():
    # Primary: the /health endpoint over HTTPS (reliable; reads the production
    # subscribers DB locally on the server). Falls back to the SSH tunnel, which
    # is flaky when the WireGuard tunnel is cold (the old cause of "?").
    try:
        import requests
        r = requests.get("https://philreviews.org/health", timeout=20)
        subs = r.json().get("subscribers")
        if isinstance(subs, int):
            return subs
    except Exception:
        pass
    try:
        result = subprocess.run(
            ["fly", "ssh", "console", "-a", "philreviews", "-C",
             "python3 -c \"import sqlite3; c=sqlite3.connect('/data/subscribers.db'); "
             "print(c.execute('SELECT COUNT(*) FROM subscribers WHERE verified=1').fetchone()[0])\""],
            capture_output=True, text=True, timeout=90,
        )
        return int(result.stdout.strip())
    except Exception:
        return "?"


# --- Main ---

def _run_update():
    parser = argparse.ArgumentParser(description="PhilReviews weekly update")
    parser.add_argument("--crossref", action="store_true", help="Crossref delta only")
    parser.add_argument("--ndpr", action="store_true", help="NDPR only")
    parser.add_argument("--daily-nous", action="store_true", help="Daily Nous only")
    parser.add_argument("--mainstream", action="store_true", help="Mainstream media (uses API quota)")
    parser.add_argument("--dry-run", action="store_true", help="Don't write to database")
    args = parser.parse_args()

    selective = args.crossref or args.ndpr or args.daily_nous or args.mainstream
    run_all = not selective

    if args.dry_run:
        log.info("=== DRY RUN MODE ===")

    start_time = datetime.now()
    # created_at is stored in UTC (SQLite CURRENT_TIMESTAMP), so created_at-based
    # queries (email new-reviews list, HTML report) must compare against a UTC
    # marker — not local time, which would miss everything by the TZ offset.
    start_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    log.info("=" * 60)
    log.info(f"PhilReviews weekly update — {start_time.isoformat()}")
    log.info("=" * 60)

    state = load_state()
    from_date = get_from_date(state)
    before = count_reviews()
    retry_checks = bool(state.get("checks_pending_since"))
    if not args.dry_run:
        with closing(db._connect()) as conn, conn:
            db.ensure_fts_update_trigger(conn)
        before_id, alert_cursor = mail_delivery.prepare_follows()
        # Other publishers must not ship a partial ingest or skip a failed check.
        state.setdefault("checks_pending_since", from_date)
        save_state(state)
    log.info(f"Reviews before update: {before}")
    errors = []

    # --- Run scrapers ---
    ndpr_stats = None
    dn_stats = None
    unpop_stats = None
    crossref_stats = None
    mainstream_stats = None
    phil_now_stats = None
    ll_stats = None
    pd_stats = None
    bjps_stats = None
    syndicate_stats = None
    crb_stats = None
    quillette_stats = None
    apa_stats = None
    tir_stats = None
    rp_stats = None
    mm_stats = None
    atlantic_stats = None
    ct_stats = None
    mp_stats = None
    bmcr_stats = None
    crossref_added = []

    if run_all or args.ndpr:
        ndpr_stats = run_ndpr(dry_run=args.dry_run)

    if run_all or args.daily_nous:
        dn_stats = run_daily_nous(dry_run=args.dry_run)

    if run_all:
        unpop_stats = run_unpopulist(dry_run=args.dry_run)
        phil_now_stats = run_philosophy_now(dry_run=args.dry_run)
        ll_stats = run_lawliberty(dry_run=args.dry_run)
        pd_stats = run_public_discourse(dry_run=args.dry_run)
        bjps_stats = run_bjps(dry_run=args.dry_run)
        syndicate_stats = run_syndicate(dry_run=args.dry_run)
        crb_stats = run_crb(dry_run=args.dry_run)
        quillette_stats = run_quillette(dry_run=args.dry_run)
        apa_stats = run_apa_blog(dry_run=args.dry_run)
        # TIR retired 2026-08-30: independent.org sits behind a Cloudflare
        # challenge sitewide and TIR deposits no Crossref DOIs, so there is no
        # automated route in. It is quarterly (~22 reviews/issue) and Matt gets
        # its TOC alerts, so those four emails a year replace the scraper.
        # run_tir() and tir_scraper.py are kept for if the block is ever lifted.
        tir_stats = None
        rp_stats = run_radical_philosophy(dry_run=args.dry_run)
        mm_stats = run_mm(dry_run=args.dry_run)
        atlantic_stats = run_atlantic(dry_run=args.dry_run)
        ct_stats = run_cosmos_taxis(dry_run=args.dry_run)
        mp_stats = run_marx_philosophy(dry_run=args.dry_run)
        bmcr_stats = run_bmcr(dry_run=args.dry_run)

    if run_all or args.crossref:
        crossref_stats = run_crossref_delta(from_date, dry_run=args.dry_run,
                                            checkpoints=state.get("crossref_from"))
        if crossref_stats["failed"]:
            errors.append("Crossref sources to retry: " + ", ".join(crossref_stats["failed"]))
        crossref_added = crossref_stats.get("added_reviews", []) if crossref_stats else []

    # Guardian philosophy reviews: gate the Guardian's new book reviews since the
    # last run through the Haiku relevance gate (captures philosophy books not
    # already in the DB — beyond the cross-reference scraper's reach). Cheap
    # weekly delta; the one-time full-archive backfill is run separately.
    # MUST run BEFORE the mainstream scan: both share the Guardian API's
    # 500/day quota, and mainstream can exhaust it (2026-07-05: this step then
    # retried 429s for 9.5h until the quota reset at midnight UTC). This needs
    # ~3 calls; mainstream can burn the rest.
    guardian_phil_stats = None
    if run_all and not args.dry_run:
        try:
            import guardian_backfill
            gkey = os.environ.get("GUARDIAN_API_KEY")
            if gkey:
                guardian_phil_stats = guardian_backfill.run(gkey, since=str(from_date)[:10])
                log.info(f"Guardian philosophy: {guardian_phil_stats['gate_pass']} new "
                         f"reviews ({guardian_phil_stats['inserted']} inserted)")
        except Exception:
            log.exception("Guardian philosophy step failed")

    # The per-book web search is no longer part of the weekly run (retired
    # 2026-12-05): it judged hits from search snippets, and 25 of the 26 rows
    # it added that week were wrong. Each outlet it covered has its own
    # scraper. It still runs by hand with --mainstream.
    if args.mainstream:
        mainstream_stats = run_mainstream(dry_run=args.dry_run)

    # NYT philosophy reviews: read daily from the Times' public feeds by
    # scripts/nyt_daily_backfill.py, because the feeds hold only a week of items
    # and the Article Search API this step used is closing. The weekly run
    # counts what the daily job added and says so when it has stopped running.
    nyt_phil_stats = None
    if run_all and not args.dry_run:
        try:
            import nyt_feed
            conn = db._connect()
            try:
                added = conn.execute(
                    "SELECT COUNT(*) FROM reviews WHERE publication_source LIKE "
                    "'The New York Times%' AND created_at >= ?",
                    (str(from_date)[:10],)).fetchone()[0]
            finally:
                conn.close()
            nyt_phil_stats = {"inserted": added, "feed_age": nyt_feed.days_since_ok()}
            log.info(f"NYT (daily job): {added} new since {str(from_date)[:10]}; "
                     f"feed last read {nyt_phil_stats['feed_age']} day(s) ago")
        except Exception:
            log.exception("NYT daily-job check failed")

    # Perlentaucher: new German-press philosophy reviews from the last ~10 days
    # of daily roundups (gate filters to philosophy). Captures FAZ/SZ/Zeit/NZZ
    # etc. that no English index carries; full topic backfill is run separately.
    perlentaucher_stats = None
    if run_all and not args.dry_run:
        try:
            import perlentaucher_scraper
            perlentaucher_stats = perlentaucher_scraper.run(recent_days=10)
            log.info(f"Perlentaucher: {perlentaucher_stats['books_relevant']} phil books "
                     f"({perlentaucher_stats['notes_inserted']} notes inserted)")
        except Exception:
            log.exception("Perlentaucher step failed")

    # OpenEdition Lectures: new French comptes rendus since the last run (OAI
    # from-date). Full archive backfill is run separately.
    openedition_stats = None
    if run_all and not args.dry_run:
        try:
            import openedition_scraper
            openedition_stats = openedition_scraper.run(from_date=str(from_date)[:10])
            log.info(f"OpenEdition Lectures: {openedition_stats['gate_pass']} new "
                     f"({openedition_stats['inserted']} inserted)")
        except Exception:
            log.exception("OpenEdition step failed")

    # The European Legacy, Œconomia and Reason: only partly philosophy, so a model
    # reads each item and keeps the books philosophers would want.
    mixed_stats = None
    if run_all and not args.dry_run:
        try:
            import mixed_outlets
            mixed_stats = mixed_outlets.run()
            log.info(f"European Legacy, Œconomia and Reason: {mixed_stats['new']} new, {len(mixed_stats['gated_out'])} passed over")
        except Exception:
            log.exception("European Legacy / Œconomia / Reason step failed")

    # La Vie des idées: shallow re-scan of the Philosophie rubric (newest first;
    # dedup skips what's already in the DB) for new philosophy recensions.
    laviedesidees_stats = None
    if run_all and not args.dry_run:
        try:
            import laviedesidees_scraper
            laviedesidees_stats = laviedesidees_scraper.run(max_offset=80)
            log.info(f"La Vie des idées: {laviedesidees_stats['gate_pass']} new "
                     f"({laviedesidees_stats['inserted']} inserted)")
        except Exception:
            log.exception("La Vie des idées step failed")

    # Books & Ideas (LVI's English edition): runs AFTER the LVI step so newly
    # translated reviews upgrade their French rows to the English version
    # (prefer-English policy); B&I-exclusive recensions are gated and inserted.
    booksandideas_stats = None
    if run_all and not args.dry_run:
        try:
            import booksandideas_scraper
            booksandideas_stats = booksandideas_scraper.run(max_offset=80)
            log.info(f"Books & Ideas: {booksandideas_stats['upgraded_to_english']} upgraded, "
                     f"{booksandideas_stats['inserted']} new")
        except Exception:
            log.exception("Books & Ideas step failed")

    # LRB: scan the newest ~3 issues for philosophy reviews (metadata only,
    # access_type Paywalled). resume/save_cursor off so this never touches the
    # full-archive backfill cursor; dedup makes re-scans cheap.
    lrb_stats = None
    if run_all and not args.dry_run:
        try:
            import lrb_scraper
            lrb_stats = lrb_scraper.run(max_issues=3, resume=False, save_cursor=False)
            log.info(f"LRB: {lrb_stats['gate_pass']} new ({lrb_stats['inserted']} inserted)")
        except Exception:
            log.exception("LRB step failed")

    # Surface any scrapers that crashed (a runner returns None only on an
    # exception). Without this, a broken scraper silently vanishes from the
    # report — no count, no error — so it could stay dead for weeks unnoticed.
    attempted = []
    if run_all or args.ndpr:
        attempted.append(("NDPR", ndpr_stats))
    if run_all or args.daily_nous:
        attempted.append(("Daily Nous", dn_stats))
    if run_all:
        attempted += [
            ("Unpopulist", unpop_stats), ("Philosophy Now", phil_now_stats),
            ("Law & Liberty", ll_stats), ("Public Discourse", pd_stats),
            ("BJPS", bjps_stats), ("Syndicate", syndicate_stats), ("CRB", crb_stats),
            ("Quillette", quillette_stats), ("APA Blog", apa_stats),
            ("Radical Philosophy", rp_stats), ("Markets & Morality", mm_stats),
            ("Atlantic", atlantic_stats), ("Cosmos + Taxis", ct_stats),
            ("Marx & Philosophy", mp_stats),
            ("BMCR", bmcr_stats),
        ]
    if run_all or args.crossref:
        attempted.append(("Crossref", crossref_stats))
    if args.mainstream:
        attempted.append(("Mainstream", mainstream_stats))
    for _name, _st in attempted:
        if _st is None:
            errors.append(f"{_name} scraper FAILED (returned no result — see log for traceback)")

    # Philosophia book-symposium detection. Philosophia's italic_only mode skips the
    # "Précis of X" and "Replies to ..." pieces (no italic book title), so symposia
    # are never assembled. This rolling-window pass reconstructs each symposium
    # (book + author + all pieces, labeled) and groups it. Additive/idempotent: it
    # only fills ungrouped/missing rows and never overrides an existing group.
    philosophia_symp_stats = None
    if (run_all or args.crossref) and not args.dry_run:
        try:
            import philosophia_symposia
            philosophia_symp_stats = philosophia_symposia.run(window_months=24)
            log.info(
                f"Philosophia symposia: {philosophia_symp_stats['inserted']} pieces added, "
                f"{philosophia_symp_stats['updated']} grouped "
                f"({philosophia_symp_stats['symposia']} symposia scanned)")
        except Exception:
            log.exception("Philosophia symposia detection failed")

    after = count_reviews()
    net_new = after - before
    log.info("-" * 40)
    log.info(f"Reviews after update: {after}")
    log.info(f"Net new reviews added: {net_new}")
    tier1_removed = 0
    tier1_removed_items = []
    stale_sources = []
    undecided_sources = []
    coverage_lines = []
    silent_crossref = []
    initials_expanded = None
    reconcile_report_path = None
    autofix = None

    # A retry may insert zero rows, even when the previous run never
    # finished its checks. Preserve the original lower bound in that case.
    checks_ok = True
    added = False
    if not args.dry_run:
        with closing(db.open_catalog()) as conn:
            added = bool(conn.execute("SELECT 1 FROM reviews WHERE id>? LIMIT 1", (before_id,)).fetchone())
    if not args.dry_run and (added or net_new > 0 or retry_checks):
        check_from = state["checks_pending_since"]
        # Classify
        try:
            from classify_subfields import classify_new_reviews
            classified = classify_new_reviews()
            log.info(f"Subfield classification: {classified} entries classified")
        except Exception:
            log.exception("Subfield classification failed")

        # Integrity check
        try:
            from integrity_check import run_integrity_check
            ic = run_integrity_check(since=check_from)
            log.info(f"Integrity check: {ic['checked']} checked, {ic['fixed']} fixed, {ic['deleted']} deleted")
            for d in ic['details']:
                log.info(f"  {d}")
        except Exception:
            checks_ok = False
            errors.append("Integrity check failed, publication blocked")
            log.exception("Integrity check failed")

        # Retry Crossref for entries missing reviewer names (Project MUSE lag)
        try:
            from integrity_check import retry_missing_reviewers
            rr = retry_missing_reviewers()
            if rr['updated']:
                log.info(f"Reviewer retry: {rr['updated']}/{rr['checked']} filled in")
                for d in rr['details']:
                    log.info(f"  {d}")
        except Exception:
            log.exception("Reviewer retry failed")

        # Look up missing book authors via OpenAlex
        try:
            from integrity_check import retry_missing_book_authors
            ba = retry_missing_book_authors()
            # Log every run, not only the ones that filled something: a week
            # of "0 filled" looked the same as the step not running at all.
            log.info(f"Book author retry: {ba['updated']}/{ba['checked']} filled in")
            if ba['updated']:
                for d in ba['details']:
                    log.info(f"  {d}")
        except Exception:
            log.exception("Book author retry failed")

        # Expand initials-only book authors ("P. Gomberg" -> "Paul Gomberg");
        # JAP and Political Studies Review deposit initials. Reviews since
        # 2015 only, and never authors the index mostly writes as initials.
        try:
            import expand_initials
            initials_expanded = expand_initials.expand_recent(days=14)
            ei = initials_expanded
            log.info(f"Initials expansion: {ei['updated']}/{ei['checked']} expanded")
            for d in ei['details']:
                log.info(f"  {d}")
        except Exception:
            log.exception("Initials expansion failed")

        # Who OpenAlex and ORCID say wrote each new review: evidence for reviewer pages.
        try:
            import reviewer_ids
            log.info("Reviewer ids: %d checked" % reviewer_ids.fill())
        except Exception:
            log.exception("Reviewer ids failed")

        # Books probably listed already under a slightly different title: Matt decides.
        try:
            import similar_titles
            log.info("Similar titles: %d put in the review app" % similar_titles.hold())
        except Exception:
            log.exception("Similar titles failed")

        # Books probably listed already in another language: Matt decides.
        try:
            import find_translations
            held, failed = find_translations.hold()
            log.info(f"Translations: {held} put in the review app" + (f", {len(failed)} batches failed: {failed[0]}" if failed else ""))
        except Exception:
            log.exception("Translations failed")

        # What each new symposium contribution is itself called.
        try:
            import contribution_titles
            log.info("Contribution titles: %d checked, %d recorded" % contribution_titles.fill())
        except Exception:
            log.exception("Contribution titles failed")

        # Tier 1 filter: drop popular/fringe-source reviews of books we don't
        # have evidence are philosophy (no other DB review by the same author
        # of a book sharing 2+ significant title words).
        try:
            from tier1_filter import cleanup_tier1
            t1 = cleanup_tier1()
            tier1_removed = t1.get('deleted', 0)
            tier1_removed_items = t1.get('removed', [])
            if tier1_removed:
                log.info(f"Tier 1 filter: removed {tier1_removed}/{t1['checked']} reviews")
                for r in tier1_removed_items:
                    log.info(f"  removed + blocked: {r['source']}: {r['title'][:60]} ({r['author']})")
        except Exception:
            checks_ok = False
            errors.append("Tier 1 filter failed, publication blocked")
            log.exception("Tier 1 filter failed")

        # Future issues whose pages do not exist yet wait outside the site.
        try:
            import not_yet_online
            log.info("Not yet online: %d back, %d set aside" % not_yet_online.sweep())
        except Exception:
            log.exception("Not-yet-online check failed")

        # Source health: a scraper that finds nothing reports success, so a
        # broken detection rule is invisible. Classify sources once, then alarm
        # only on ones that are supposed to be live (audit 2026-09-21).
        try:
            sys.path.insert(0, os.path.join(ROOT, "scripts"))
            import source_health
            source_health.seed()
            stale_sources = source_health.check_stale()
            undecided_sources = source_health.needs_decision()
            silent_crossref = source_health.check_crossref_names()
            if silent_crossref:
                log.warning(f"Crossref: {len(silent_crossref)} scanned journal(s) return nothing under their name")
            if stale_sources:
                log.warning(f"Source health: {len(stale_sources)} active source(s) have gone quiet")
                for s in stale_sources[:10]:
                    log.warning(f"  STALE {s['source']}: {s['why']} (last {s['last_reviewed']})")
            if undecided_sources:
                log.info(f"Source health: {len(undecided_sources)} source(s) awaiting a live/ceased decision")
        except Exception:
            log.exception("Source health check failed")

        # Holes, sharp falls and recent reviews we did not pick up.
        try:
            import coverage_gaps
            coverage_lines = coverage_gaps.lines(coverage_gaps.record(coverage_gaps.find()))
        except Exception:
            log.exception("Coverage check failed")

        # LLM auto-fix: repair suspect entries (garbled title/author fields
        # the deterministic pass missed) before sync + report, so the admin
        # email lists what was changed instead of asking for manual fixes.
        # Only high-confidence fixes are applied; the rest stay flagged.
        autofix = None
        try:
            from auto_fix_suspects import auto_fix_recent
            autofix = auto_fix_recent(since=start_utc)
        except Exception:
            log.exception("Auto-fix pass failed")

        # Title reconciliation: auto-apply Category A (pure case/punctuation
        # variants — cannot merge distinct works), and surface Category B
        # (subtitle add/remove) as a review-only report for manual approval.
        try:
            from reconcile_titles import run_weekly, write_catb_report
            rec = run_weekly(db_path=db.DB_PATH)
            if rec["catA_applied"]:
                log.info(f"Title reconcile: auto-applied {rec['catA_applied']} "
                         f"case/punctuation fixes across {rec['catA_books']} books")
            if rec["catB"]:
                rep = os.path.join(ROOT, "reports",
                                   f"title_merges_{start_time:%Y-%m-%d}.html")
                write_catb_report(rec["catB"], rep)
                reconcile_report_path = rep
                log.info(f"Title reconcile: {rec['catB_books']} subtitle-merge "
                         f"proposals for review -> {rep}")
        except Exception:
            log.exception("Title reconciliation failed")

        # Recompute net_new now that post-processing (integrity check + Tier 1
        # filter) has removed false positives. The admin email should report
        # the post-cut numbers, not the raw scrape count.
        after = count_reviews()
        net_new = after - before
        log.info(f"Net new after post-processing: {net_new} (Tier 1 removed {tier1_removed})")

    # The publisher rebuilds the book index after all corrections. Never
    # advance a source's checkpoint before the release has been verified.
    sync_ok = False
    if not args.dry_run:
        if checks_ok:
            state.pop("checks_pending_since", None)
            save_state(state)
            sync_ok = sync_to_fly()
            if not sync_ok:
                errors.append("Catalog publication unconfirmed. Check release status before retrying.")
        else:
            notify_failure("catalog_checks", "Publication blocked by failed editorial checks")
        if sync_ok:
            state["last_new_count"] = net_new
            if run_all:
                state["last_run"] = start_time.isoformat()
            if crossref_stats:
                state["crossref_from"] = crossref_stats["windows"]
            save_state(state)

    log.info("Update complete.")
    log.info("=" * 60)

    # --- Admin email ---
    if not args.dry_run:
        detail_lines = []
        if initials_expanded and initials_expanded['updated']:
            detail_lines.append(f"Initials expanded: {initials_expanded['updated']}")
            detail_lines += [f"  {d}" for d in initials_expanded['details'][:20]]
        if ndpr_stats:
            detail_lines.append(f"NDPR: {ndpr_stats.get('new', 0)} new")
        if dn_stats:
            detail_lines.append(f"Daily Nous: {dn_stats.get('uploaded', 0)} new")
        if unpop_stats:
            detail_lines.append(f"Unpopulist: {unpop_stats.get('new', 0)} new")
        if phil_now_stats:
            detail_lines.append(f"Philosophy Now: {phil_now_stats.get('uploaded', 0)} new")
        if ll_stats:
            detail_lines.append(f"Law & Liberty: {ll_stats.get('uploaded', 0)} new")
            for g in ll_stats.get("gated_out", []):
                detail_lines.append(f"  dropped as not philosophy: {g}")
        if pd_stats:
            detail_lines.append(f"Public Discourse: {pd_stats.get('uploaded', 0)} new")
        if bjps_stats:
            detail_lines.append(f"BJPS Review: {bjps_stats.get('uploaded', 0)} new")
        if syndicate_stats:
            detail_lines.append(f"Syndicate: {syndicate_stats.get('uploaded', 0)} new")
        if crb_stats:
            detail_lines.append(f"CRB: {crb_stats.get('uploaded', 0)} new")
        if quillette_stats:
            detail_lines.append(f"Quillette: {quillette_stats.get('uploaded', 0)} new")
        if apa_stats:
            detail_lines.append(f"APA Blog: {apa_stats.get('uploaded', 0)} new")
        if tir_stats:
            detail_lines.append(f"The Independent Review: {tir_stats.get('uploaded', 0)} new")
        if rp_stats:
            detail_lines.append(f"Radical Philosophy: {rp_stats.get('uploaded', 0)} new")
        if mm_stats:
            detail_lines.append(f"Markets & Morality: {mm_stats.get('uploaded', 0)} new")
        if atlantic_stats:
            detail_lines.append(
                f"The Atlantic: {atlantic_stats.get('uploaded', 0)} new "
                f"({atlantic_stats.get('off_topic', 0)} off-topic skipped)")
        if ct_stats:
            detail_lines.append(
                f"Cosmos + Taxis: {ct_stats.get('inserted', 0)} new "
                f"({ct_stats.get('already_indexed', 0)} already indexed)")
        if mp_stats:
            detail_lines.append(f"Marx & Philosophy: {mp_stats.get('uploaded', 0)} new")
        if bmcr_stats:
            detail_lines.append(f"BMCR: {bmcr_stats.get('uploaded', 0)} new")
        if crossref_stats:
            detail_lines.append(f"Crossref: {crossref_stats.get('new', 0)} new (across {crossref_stats.get('journals', 0)} journals)")
            for g in crossref_stats.get("gated_out", []):
                detail_lines.append(f"  dropped as not philosophy: {g}")
        if philosophia_symp_stats and (philosophia_symp_stats['inserted'] or philosophia_symp_stats['updated']):
            detail_lines.append(
                f"Philosophia symposia: {philosophia_symp_stats['inserted']} pieces added, "
                f"{philosophia_symp_stats['updated']} grouped")
        if mainstream_stats:
            detail_lines.append(f"Mainstream: {mainstream_stats.get('uploaded', 0)} new")
        if guardian_phil_stats and guardian_phil_stats.get("inserted"):
            detail_lines.append(f"Guardian philosophy: {guardian_phil_stats['inserted']} new")
        if nyt_phil_stats and nyt_phil_stats.get("inserted"):
            detail_lines.append(f"New York Times: {nyt_phil_stats['inserted']} new")
        if nyt_phil_stats and (nyt_phil_stats["feed_age"] is None
                               or nyt_phil_stats["feed_age"] > 3):
            detail_lines.append(
                "WARNING: the daily Times feed job has not read the feed for "
                f"{nyt_phil_stats['feed_age'] if nyt_phil_stats['feed_age'] is not None else 'any'} "
                "days (scripts/nyt_backfill.log)")
        if perlentaucher_stats and perlentaucher_stats.get("notes_inserted"):
            detail_lines.append(f"Perlentaucher (German press): {perlentaucher_stats['notes_inserted']} new")
        if openedition_stats and openedition_stats.get("inserted"):
            detail_lines.append(f"OpenEdition Lectures (FR): {openedition_stats['inserted']} new")
        if mixed_stats and (mixed_stats["new"] or mixed_stats["gated_out"] or mixed_stats["failed"]):
            detail_lines.append(f"European Legacy, Œconomia and Reason: {mixed_stats['new']} new, "
                                f"{len(mixed_stats['gated_out'])} passed over as not philosophy or not reviews")
            detail_lines += [f"  {x}" for x in mixed_stats["gated_out"][:25]]
            detail_lines += [f"  WARNING: could not read {name}" for name in mixed_stats["failed"]]
        if laviedesidees_stats and laviedesidees_stats.get("inserted"):
            detail_lines.append(f"La Vie des idées (FR): {laviedesidees_stats['inserted']} new")
        if booksandideas_stats and (booksandideas_stats.get("inserted") or booksandideas_stats.get("upgraded_to_english")):
            detail_lines.append(f"Books & Ideas: {booksandideas_stats['inserted']} new, "
                                f"{booksandideas_stats['upgraded_to_english']} upgraded to English")
        if lrb_stats and lrb_stats.get("inserted"):
            detail_lines.append(f"LRB: {lrb_stats['inserted']} new")
        if tier1_removed:
            detail_lines.append(f"Tier 1 filter removed and blocked: {tier1_removed} (non-philosophy)")
            # these no longer come back by themselves, so a wrong one has to be seen here
            for r in tier1_removed_items[:40]:
                detail_lines.append(f"  {r['source']}: {r['title'][:70]}"
                                    + (f" ({r['author']})" if r['author'] else ""))
            if len(tier1_removed_items) > 40:
                detail_lines.append(f"  … and {len(tier1_removed_items) - 40} more (see weekly_update.log)")
        if reconcile_report_path:
            detail_lines.append(
                f"Title merges to review: file://{reconcile_report_path}")
        detail_lines.append(f"Subscribers: {_get_subscriber_count()}")

        # Suspect entries: the auto-fix pass (before sync) repaired the
        # high-confidence garbles; report what changed for spot-checking and
        # list only the genuinely ambiguous leftovers for manual review.
        try:
            if autofix and autofix['fixed']:
                n = len(autofix['fixed'])
                detail_lines.append(
                    f"🔧 {n} suspect entr{'y' if n == 1 else 'ies'} "
                    f"auto-fixed (spot-check):")
                for f in autofix['fixed']:
                    if f['old_title'] != f['new_title']:
                        detail_lines.append(
                            f"   [{f['id']}] {f['source']}: title "
                            f"\"{f['old_title'][:45]}\" -> \"{f['new_title'][:45]}\"")
                    if f['old_author'] != f['new_author']:
                        detail_lines.append(
                            f"   [{f['id']}] {f['source']}: author "
                            f"\"{f['old_author'][:40]}\" -> \"{f['new_author'][:40]}\"")
            remaining = autofix['remaining'] if autofix else None
            if remaining is None:
                # Auto-fix pass didn't run — fall back to flag-only behavior
                from integrity_check import flag_suspect_recent
                remaining = flag_suspect_recent(since=start_utc)['suspects']
            if remaining:
                n = len(remaining)
                detail_lines.append(
                    f"⚠ {n} suspect entr{'y' if n == 1 else 'ies'} needing review:")
                for s in remaining:
                    detail_lines.append(
                        f"   [{s['id']}] {s['source']}: \"{s['title'][:55]}\" "
                        f"/ \"{s['author']}\"  ({s.get('note') or ', '.join(s['reasons'])})")
                    log.warning(f"SUSPECT [{s['id']}] {s['source']}: "
                                f"{s['title'][:60]!r} / {s['author']!r} <- {s['reasons']}")
        except Exception:
            log.exception("Suspect-entry reporting failed")

        # Interactive review queue: new entries are left at reviewed=0 for
        # Keep/Flag/Reject triage in the review app.
        try:
            import db as _db
            with _db._connect() as _c:
                pending = _c.execute(
                    "SELECT COUNT(*) FROM reviews WHERE reviewed = 0").fetchone()[0]
            if pending:
                detail_lines.append(
                    f"📋 Review queue: {pending} entr"
                    f"{'y' if pending == 1 else 'ies'} awaiting review — "
                    f"run `python3 review_app.py` then open http://localhost:8770")
            # Surface any still-open flags from previous reviews
            with _db._connect() as _c:
                open_flags = _c.execute(
                    "SELECT COUNT(*) FROM review_flags WHERE resolved = 0").fetchone()[0]
            if open_flags:
                detail_lines.append(f"🚩 {open_flags} flagged entr"
                                    f"{'y' if open_flags == 1 else 'ies'} awaiting Claude's attention")
        except Exception:
            log.exception("Review-queue summary failed")

        # Collect full list of added reviews (Crossref already tracked;
        # for other scrapers, query by created_at)
        added_reviews = list(crossref_added)
        if net_new > len(added_reviews):
            conn = db.open_catalog()
            conn.row_factory = sqlite3.Row
            extra_rows = conn.execute(
                """SELECT book_title, book_author_first_name, book_author_last_name,
                          reviewer_first_name, reviewer_last_name, publication_source
                   FROM reviews WHERE created_at >= ? ORDER BY publication_source, book_title""",
                (start_utc,),
            ).fetchall()
            conn.close()
            existing_titles = {r["book_title"] for r in added_reviews}
            for row in extra_rows:
                if row["book_title"] not in existing_titles:
                    added_reviews.append({
                        "book_title": row["book_title"] or "?",
                        "book_author": " ".join(filter(None, [
                            row["book_author_first_name"] or "",
                            row["book_author_last_name"] or "",
                        ])),
                        "journal": row["publication_source"] or "",
                        "reviewer": " ".join(filter(None, [
                            row["reviewer_first_name"] or "",
                            row["reviewer_last_name"] or "",
                        ])),
                    })

        # Generate the HTML spot-check report for entries added this run
        report_path = None
        try:
            from generate_weekly_report import generate_report
            report_path = generate_report(since=start_utc)
            log.info(f"Weekly report written: {report_path}")
        except Exception:
            log.exception("Failed to generate weekly report")

        try:
            # Surface source health in the email itself — a warning that only
            # reaches the log is a warning nobody reads.
            health_lines = []
            if stale_sources:
                health_lines.append("")
                health_lines.append(f"SOURCES THAT HAVE GONE QUIET ({len(stale_sources)}):")
                for sv in stale_sources[:15]:
                    health_lines.append(
                        f"  {sv['source']} — last issue {sv['last_reviewed']} ({sv['why']})")
                if len(stale_sources) > 15:
                    health_lines.append(f"  ...and {len(stale_sources) - 15} more")
            if silent_crossref:
                health_lines.append("")
                health_lines.append(
                    f"CROSSREF RETURNS NOTHING UNDER THESE NAMES ({len(silent_crossref)}), "
                    "renamed or ceased? Fix in journals.CROSSREF_NAMES, or mark ceased:")
                for sc in silent_crossref[:15]:
                    health_lines.append(f"  {sc['source']} (searched as \"{sc['crossref_name']}\")")
            if coverage_lines:
                health_lines += ["", *coverage_lines]
            try:
                import submissions
                submissions.collect()
                sent_in = len(submissions.waiting())
                if sent_in:
                    health_lines += ["", f"SENT IN BY READERS: {sent_in} waiting in the review app"]
            except Exception:
                log.exception("Reader suggestions could not be collected")
                health_lines += ["", "Reader suggestions could not be collected this week (see the log)"]
            if undecided_sources:
                health_lines.append("")
                health_lines.append(
                    f"AWAITING A LIVE/CEASED DECISION ({len(undecided_sources)}): "
                    "run scripts/source_health.py to review")

            send_run_summary("weekly update", {
                "before": before,
                "after": after,
                "details": ("\n".join(detail_lines) or "(no scrapers produced output)")
                           + "\n".join(health_lines),
                "errors": errors,
                "duration_s": (datetime.now() - start_time).total_seconds(),
                "added_reviews": added_reviews,
                "report_path": report_path,
            })
        except Exception:
            log.exception("Failed to send email notification")

    # Note: subscriber digest runs separately on Monday 8 AM via LaunchAgent

    # A batch with removals can have additions even at zero net growth.
    # Check the persistent boundary too, so a quiet run retries failed sends.
    if sync_ok and (added or before_id > alert_cursor):
        try:
            from send_follow_alerts import send_follow_alerts
            log.info("Follow alerts: %s", send_follow_alerts())
        except Exception:
            log.exception("Follow alerts incomplete")
            notify_failure("follow_alerts", "Retry python3 scripts/send_follow_alerts.py --apply")
            raise SystemExit(1)

    if not args.dry_run and not sync_ok:
        raise SystemExit(1)


def main():
    try:
        with open(STATE_FILE + ".lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            _run_update()
    except Exception as exc:
        notify_failure("weekly_update", str(exc))
        raise


if __name__ == "__main__":
    main()
