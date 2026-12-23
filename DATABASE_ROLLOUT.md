# PhilReviews database rollout

This change covers the catalog, its derived tables and publication. The production subscriber database stays separate. Applying the patch changes local code. Coordinating the new web image and scheduled scripts is also necessary.

## First rollout

1. Choose a window between automated jobs. Confirm a recent, restorable backup of the publishing catalog and the catalog currently on Fly. Verify the separate subscription backup. The first new sync has no previous verified local release archive yet.
2. Apply to the checkout at revision `b7206e8`. Review `git diff` and include the new files, especially `scripts/install_catalog.py`. A failed patch check means the checkout needs reconciliation. Avoid applying a subset.
3. With a disposable catalog copy, set `DB_PATH` and `SUBSCRIBERS_DB_PATH` to absolute paths outside the working catalog. Run `python3 -m unittest discover -s tests`. Use a populated catalog for the existing integration tests. The isolated publication tests can also run via `python3 -m unittest discover -s tests -p test_deploy_swap.py`. Unset the test paths before operating on production.
4. Deploy the **web application first** through the normal Fly process. It can serve the existing database. Check that `/health` returns HTTP 200, the expected count and a `release_id` field. That field can be null until the first new snapshot. An old web image that omits it blocks new uploads. Do not initialize an empty catalog to fix a failed health check.
5. Restart the persistent local editorial app to pick up the new code. Let the next scheduled update run or use the existing sync entry point for a controlled first publication. Verify that the release ID and review count in the success log match the live health response. Check a book, a journal and a search. Review the local alert directory and confirm the compressed snapshot exists under `backups/published`.

## What to expect

- Opening an existing catalog never creates a missing main file. SQLite handles transient locks using a bounded timeout. A persistent failure stops the operation. Preserve the database and its sidecars together for diagnosis. Database creation and migrations now require an explicit `db.init_db()` on the intended path. Never run this on a missing production mount. The current populated catalog needs no new manual migration.
- The weekly job writes checkpoints atomically and holds an exclusive job lock. Failed or interrupted editorial checks leave `checks_pending_since`. Fix the error and rerun the weekly job. Other publishers wait for this state to be cleared by a successful check. A persistent lock file is normal. The OS releases the advisory lock on process exit.
- Crossref tracks a two-day overlap per journal. A failed page preserves the earlier start for that journal. Only full verified runs advance the weekly watchdog timestamp. The older weekly script now delegates to the unified Crossref-only command.
- Publication always rebuilds the local book index, then uses online backup to stage a standalone database. It checks SQLite integrity, FTS consistency, an Ethics search, book counts and redirects. A release below 200,000 reviews or more than 5% smaller than live requires an explicit exact-count approval through the Python `approved_count` argument of `sync_to_fly`. Use this only for a reviewed, intentional reduction. Empty catalogs always fail.
- Upload and installation assume a single Fly machine and persistent volume, as in the current setup. A nonempty WAL blocks installation. Investigate active writers and arrange a proper checkpoint with the writers stopped. Do not remove a nonempty WAL. A failed post-swap check means the live state is uncertain. Verify it before retrying. The job does not automatically roll back.
- Each confirmed release is archived locally, keeping the latest two. These copies supplement normal backups. Protect them like the original database. An archive failure generates an alert even if the new version is already live.

## Recovery

For an issue before the swap, the previous release should remain available. For an ambiguous result after the swap, compare the live ID with the job log and inspect the catalog before deciding to recover. Keep the current source database, weekly state, subscriber database and failed snapshot evidence intact.

To recover a previous publication, decompress a verified archive into a separate temporary directory. Check its SQLite integrity, contents and embedded release ID. With scheduled jobs paused, use the usual publisher with `DB_PATH` pointing at that **copy** and the release-aware web app still running. Publication rebuilds the index and issues a new ID. Verify the site, then reconcile the local source and checkpoints before resuming schedules. Recovery is a deliberate operator action. A prior code checkout alone does not revert database content.

### The live database is corrupt or missing

An ordinary sync refuses, because the site cannot say what it is serving. Once the local catalog is known to be good, run from the project folder with the usual environment loaded:

```
python3 -c "import deploy; print(deploy.sync_to_fly(replace_broken=True))"
```

The server inspects its own file first and refuses if it is sound. The damaged file is kept as `/data/broken-reviews.db` (one copy; delete it after diagnosis). The 200,000-review floor and all local checks still apply.
