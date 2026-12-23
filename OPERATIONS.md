# PhilReviews operations

Run commands from the project root. The web app, publishing Mac and backup job have different needs. Apply this patch after the search-first homepage changes. Keep the current LaunchAgent schedules.

## A clean checkout

The web image uses Python 3.12 and only `requirements.txt`. For ingestion, release checks and tests, create a virtual environment with SQLite FTS5 support. Use Python 3.12 for new setups. The standard suite also runs under the existing Mac Python 3.9. Use separate environments to check both.

```sh
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements-tools.txt
python -m unittest discover -s tests
node tests/search_client.js
```

The Node check uses built-in modules. The Python tests use synthetic databases and local source fixtures. Install `requirements-ai.txt` for the additional Anthropic integration used by some ingestion jobs. Keep credentials outside version control. Check the interpreter used by launchd separately, since activating an environment in Terminal does not change scheduled jobs.

For a disposable web preview, run these commands in a separate shell. Use a fresh checkout without production secrets. The demo catalog is synthetic and too small to publish.

```sh
preview=$(mktemp -d)
export DB_PATH="$preview/reviews.db" SUBSCRIBERS_DB_PATH="$preview/subscribers.db"
export RETRY_CONFIRMATIONS=0
python -c 'from tests.catalog_fixture import populate; populate()'
python -m flask --app app run
```

Exit that shell before running any publishing commands. To check a complete catalog separately, run `python -m scripts.check_catalog /absolute/path/to/reviews.db` or pass a compressed archive. The check uses a temporary copy and the publication validator. It requires at least 200,000 reviews, checks SQLite and full-text integrity, counts and redirects, and checks the release identity on published archives. Allow enough space for an uncompressed catalog.

## Rollout and rollback

1. Between jobs, record the current code revision, web image, health count and release ID. Verify backups for the working catalog, last published release, weekly state, mail history and subscriptions. Keep private stores separate. The first four patches are assumed, including confirmation queues. See [database rollout](DATABASE_ROLLOUT.md) and [mail rollout](EMAIL_ROLLOUT.md).
2. Run the tests and check a full copy. The next non-preview weekly update or book rebuild upgrades the existing SQLite update trigger in place. It updates search entries only on changes to indexed data. This patch needs no forced catalog publication. For an older catalog missing tables, first confirm the path and backup. Run `python -c 'import db; db.init_db()'` and `python -m scripts.build_books` on a disposable copy before migrating the working copy. The initializer can create a database. Never use it to recover a missing mount.
3. Deploy the web code, templates, Dockerfile and assets together with the usual `fly deploy` from the project root. Verify `/health` against the recorded release. Test a normal visit, a saved search, Sources, the digest link and a book on mobile. A normal visit should request metadata, then make its first reviews API request only after an interaction. Test a saved URL with `#q=Rawls&group=book` separately.
4. Restart the local editorial app after updating its Python code. The scheduled publishing entry point is `python3 update.py`. It ingests, checks, rebuilds and publishes, and can send mail. The older `scripts/weekly_update.py` handles Crossref only. Do not run both. A pending editorial check or failed release requires investigation before the next publication.
5. For a code rollback, redeploy the recorded previous image and restore the previous publishing code between jobs. The narrower trigger remains compatible with the earlier schema. If data is also affected, pause publishing and mail, preserve both versions and the delivery ledger, and follow the recovery steps in DATABASE_ROLLOUT.md. A web rollback does not restore the volume.

## Mail and private logs

The preview commands `python scripts/send_digest.py --dry-run` and `python scripts/send_follow_alerts.py` can read live data. They do not send mail. Check the verified release archive and delivery ledger first. After a failure, resolve the cause, check uncertain SMTP outcomes and use the retry instructions in EMAIL_ROLLOUT.md. The actual send commands are `python scripts/send_digest.py` and `python scripts/send_follow_alerts.py --apply`. Do not delete or reset the ledger to force retries.

Gunicorn access logs now contain the Fly region, method, path, status, elapsed time and user agent. They leave out addresses, referrers and query strings. The app strips URL queries and fragments from CSP reports. Reports inactive for 30 days disappear from status and are pruned on the next report. Existing raw logs and old report files can still contain private links. Restrict access and review retention on the Mac, Fly and any forwarding services. These external policies are separate from this code. Local rotating application logs keep three previous files.

## Restoring the catalog

Use a **new** destination in an isolated directory on a local drive. Both recovery tools refuse existing files and SQLite sidecars. Verify the output and check the public pages locally. Never point the running site at a test restore or copy snapshot files over an open database.

```sh
drill=$(mktemp -d)
python -m scripts.check_catalog "$CATALOG_ARCHIVE" --restore-to "$drill/reviews.db"
```

The existing weekly backup also keeps the local `mail_delivery.db` when present. Compare its checkpoints to the catalog before resuming mail after any recovery. Keep review IDs stable.

## Separate subscription backups on the publishing Mac

The new step is off by default in a fresh checkout. On the publishing Mac it has been on since 23 December 2026: the key and the environment are in `~/.philreviews`, and the archives go to `PhilReviews-private-backups` beside the catalog backups on Google Drive. It requires a Python environment (3.9 or later) with `requirements-backup.txt`, an authenticated Fly CLI and an explicitly chosen private destination. First run the local recovery tests. They use fake addresses and a simulated Fly transport.

```sh
python -m pip install -r requirements-backup.txt
python -m unittest tests.private_backup_checks
```

Choose an owner-only local key path outside the repository and backup directory. Set `PHILREVIEWS_BACKUP_KEY` to that absolute path and `PHILREVIEWS_PRIVATE_DIR` to a dedicated protected archive directory. Generate the key once. Store a recovery copy independently of the archives. Loss of the key makes recovery impossible. The backup uses the cryptography package's Fernet implementation.

```sh
python -m scripts.private_backup --key "$PHILREVIEWS_BACKUP_KEY" keygen
```

The following command reads the production subscriber store through Fly SSH. Run it only when the chosen location and key management are ready. It takes a consistent in-memory SQLite backup, including follows, pending confirmations and committed WAL changes. The Mac checks a decrypted temporary copy and writes an encrypted archive. It retains the four newest timestamped archives in this dedicated directory. Verify a recovery before enabling the schedule.

```sh
python -m scripts.private_backup --key "$PHILREVIEWS_BACKUP_KEY" backup --app philreviews "$PHILREVIEWS_PRIVATE_DIR"
python -m scripts.private_backup --key "$PHILREVIEWS_BACKUP_KEY" restore "$PRIVATE_ARCHIVE" "$drill/subscribers.db"
```

Set `PRIVATE_ARCHIVE` to the chosen encrypted file before the restore. The restored file contains plaintext personal data. Use a private local directory, compare aggregate subscriber, follow and confirmation counts, and remove test copies when finished. For real recovery, suspend subscription writes and mail, preserve the current database and WAL, reconcile intervening unsubscribes and pending changes, then arrange a controlled replacement and restart. Verify counts and consent before resuming mail.

To opt in, give the existing backup LaunchAgent both path variables and `PHILREVIEWS_BACKUP_PYTHON` pointing to the backup environment's absolute Python executable. Ensure the job can find Fly and uses the intended app. Verify a scheduled run and monitor failures. Changing a shell profile alone does not configure launchd.
