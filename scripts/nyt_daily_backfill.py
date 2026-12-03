#!/usr/bin/env python3
"""Daily Times jobs, driven by a LaunchAgent (com.philreviews.nyt-backfill, 2am).

1. New reviews from the Times' public Books feeds (nyt_feed). The feeds hold
   about a week of items, which is why this runs daily. Needs no Times key.
2. Until the Times deletes API accounts (from 4 January 2027): a night's worth
   of the per-book search of every well-reviewed book (nyt_sweep).
3. The year-by-year archive walk this script was written for. It reached its
   floor in 2026 and does nothing now; kept so the state file still means
   something.

Does NOT sync to Fly — the weekly update.py sync pushes the accumulated rows.
Secrets come from .env (none embedded in the plist).
"""
import json
import logging
import os
import sys
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from dotenv import load_dotenv
load_dotenv(os.path.join(ROOT, ".env"))

import nyt_backfill

STATE = os.path.join(ROOT, "scripts", "nyt_backfill_state.json")
START_YEAR = 2023   # 2024-2026 already backfilled manually
# NYT only began attaching the structured book-title keyword (creative_works /
# "Title (Book)") around 2013. Before that, Article Search still returns the
# reviews (~1000/yr) but with no clean book-title field — nyt_backfill._book_title
# finds nothing, so ~93% are dropped and philosophy yield is ~0. Diagnosed
# 2026-07-17: the walk was already at 2006 (< floor), so this halts it gracefully.
FLOOR_YEAR = 2013

logging.basicConfig(
    filename=os.path.join(ROOT, "scripts", "nyt_backfill.log"),
    level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger("nyt_daily")


def _load():
    try:
        with open(STATE) as f:
            return int(json.load(f).get("next_year", START_YEAR))
    except Exception:
        return START_YEAR


def _save(year):
    with open(STATE, "w") as f:
        json.dump({"next_year": year}, f)


def feed():
    try:
        import nyt_feed
        st = nyt_feed.run(log=log.info)
        log.info(f"Times feed: {st['reviews']} reviews listed, {st['new']} new, "
                 f"{st['inserted']} inserted"
                 + (f", {st['failed_feeds']} feed(s) unreadable" if st["failed_feeds"] else ""))
    except Exception:
        log.exception("Times feed failed")


def sweep(key):
    try:
        import nyt_sweep
        if date.today() >= nyt_sweep.DEADLINE:
            return
        log.info(nyt_sweep.summary(nyt_sweep.run(key, log=log.info)))
    except Exception:
        log.exception("Times sweep failed")


def main():
    feed()
    key = os.environ.get("NYT_API_KEY")
    if not key:
        log.error("NYT_API_KEY not set — skipping the API jobs")
        return
    sweep(key)
    archive_walk(key)


def archive_walk(key):
    year = _load()
    if year < FLOOR_YEAR:
        return
    total = 0
    for begin, end in ((f"{year}0101", f"{year}0630"), (f"{year}0701", f"{year}1231")):
        try:
            st = nyt_backfill.run(key, begin_date=begin, end_date=end)
            n = st["inserted"] if isinstance(st["inserted"], int) else 0
            total += n
            log.info(f"{year} {begin}-{end}: gated {st['gate_checked']} "
                     f"pass {st['gate_pass']} inserted {n}")
        except Exception:
            log.exception(f"window {begin}-{end} failed")
    _save(year - 1)
    log.info(f"YEAR {year} done: {total} inserted total; next_year set to {year - 1}")


if __name__ == "__main__":
    main()
