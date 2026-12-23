# PhilReviews email delivery

## Installation

1. Between scheduled runs, back up the Fly subscriber database with its current WAL contents using SQLite backup. Keep the existing publishing catalog and the verified archives in `backups/published`. Apply the whole patch to the publishing Mac checkout, including the new `scripts/mail_delivery.py`, tests and Fly configuration. Leave the current Monday digest and weekly update schedules in place.
2. To test, set DB_PATH and SUBSCRIBERS_DB_PATH to disposable absolute paths. Use a populated catalog and an empty test subscriber database. Run `python3 -m unittest discover -s tests`. The focused tests in `tests/test_mail_delivery.py` use temporary databases, fake addresses and simulated providers. Clear both path overrides before operating on the real catalog.
3. Deploy the web application through the usual Fly process with the updated `fly.toml`. The first subscriber database connection creates the pending confirmation queue, rate counter and cleanup triggers. Existing verified subscriptions and alerts keep their tokens. No catalog rebuild is required for this release.
4. Verify /health and the corresponding local `backups/published/reviews-<release_id>.db.gz`. If the archive is missing, publish a fresh verified catalog before running the scheduled senders. The scripts fail closed if the live identity and archive disagree. They require space to decompress a temporary catalog.
5. Run `python3 scripts/send_digest.py --dry-run` to preview counts. The preview reads the verified recipient list from Fly and sends no mail. Let the next normal Monday job perform the first real digest. The first updated weekly job records its alert starting point before scraping. Subsequent alert previews use `python3 scripts/send_follow_alerts.py` with no arguments.

## What changes for readers

- A new signup or preference change requires a confirmation POST. Confirmed preferences remain active until then. A fresh request replaces the previous pending link for that subscription or alert and starts a new 14-day window. Old, unverified links retain their remaining lifetime. A reader can still unsubscribe using their original link while a preference change is pending.
- Each new book or author alert now requires its own confirmation, including for known addresses. Confirming one request no longer authorizes other pending alerts. Reopening a used link shows the confirmed page again and changes nothing.
- Failed and quota-deferred confirmation attempts show a retry message. With RETRY_CONFIRMATIONS enabled, requests to the web app trigger at most one background retry per minute. A failed request can receive two more attempts, after approximately ten minutes and then one hour. Timing depends on traffic. All attempts share the persistent cap of 40 per rolling day. Quota deferrals wait for capacity. After the third failure the reader can submit a new request.
- The first digest uses the preceding seven days of indexing. Later runs use the last completed review ID, so a skipped week carries forward. Issue dates determine the sections, including earlier issues and future issue dates. The initial window may overlap mail from the old sender because historical delivery receipts are unavailable. No historic alert backfill runs automatically. A digest lists every recent and future-dated issue, plus the newest 50 of the rest. Anything beyond that is only counted, so a bulk import cannot mail thousands of titles.
- Digest and follow deliveries have separate histories. Multiple matching follows list each review once in an alert email and retain all stop-alert links.

## Recovery

Keep `mail_delivery.db` next to the publishing Mac's `reviews.db` and include it in private backups. It records checkpoints, hashed recipient addresses, review IDs and acceptance timestamps. Keep one publishing host and preserve the catalog's monotonically increasing review IDs. Moving to a different Mac requires the delivery database too. Reconcile checkpoints before restoring an older catalog or changing review IDs.

If a job fails, inspect its log and `logs/alerts`. After addressing the cause, retry the affected job from the same checkout. These commands send real mail.

- `python3 scripts/send_digest.py` retries outstanding digest entries.
- `python3 scripts/send_follow_alerts.py --apply` retries outstanding alerts using the published archive. A date argument is reserved for an unsent local preview.
- The weekly update also retries outstanding alerts after its next successful sync, even with no net growth.

An empty verified recipient list completes a batch. An unavailable list or failed delivery leaves the checkpoint open. Each retry fetches current recipients and preferences and skips recorded successes. Success means the SMTP server accepted the message. Bounces and inbox placement are outside this check. A lost provider response or a crash between SMTP acceptance and the local commit can still cause a duplicate. Consult provider records if a run stopped in that interval.
