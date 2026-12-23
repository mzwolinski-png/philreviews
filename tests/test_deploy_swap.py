"""Exercise staging, the actual installer and fallback decisions without Fly."""
from contextlib import closing
import gzip
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app
import db
import deploy
import review_app
from scripts import build_books, install_catalog

OLD = "1" * 32
NEW = "2" * 32


class LocalCatalog(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.file = self.root / "reviews.db"
        state = mock.patch.object(deploy, "WEEKLY_STATE", self.root / "weekly_state.json")
        state.start()
        self.addCleanup(state.stop)
        patch = mock.patch.multiple(db, DB_PATH=str(self.file),
                                    SUBSCRIBERS_DB_PATH=str(self.root / "subs.db"))
        patch.start()
        self.addCleanup(patch.stop)
        self.addCleanup(db.invalidate_caches)
        self.addCleanup(db.close_read_conn)
        db.invalidate_caches()
        db.init_db()
        db.insert_reviews([dict(book_title="Ethics", book_author_last_name="Smith",
                                review_link=f"test-{i}") for i in range(2)])

    def test_locked_catalog_is_never_replaced(self):
        with closing(sqlite3.connect(self.file)) as conn:
            conn.execute("PRAGMA journal_mode=DELETE")
            conn.execute("BEGIN EXCLUSIVE")
            inode = self.file.stat().st_ino
            with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                db._connect(timeout=0.02)
            self.assertEqual(self.file.stat().st_ino, inode)
            self.assertFalse(Path(str(self.file) + ".corrupt").exists())
            conn.rollback()
            self.assertEqual(conn.execute("SELECT count(*) FROM reviews").fetchone()[0], 2)

    def test_disk_io_error_preserves_main_and_sidecar_bytes(self):
        names = [self.file, Path(str(self.file) + "-wal"), Path(str(self.file) + "-shm")]
        for path in names[1:]:
            path.write_bytes(b"test")
        contents = [p.read_bytes() for p in names]
        with mock.patch("sqlite3.connect", side_effect=sqlite3.OperationalError("disk I/O error")):
            with self.assertRaises(sqlite3.OperationalError):
                db._connect()
        self.assertEqual([p.read_bytes() for p in names], contents)

    def test_missing_catalog_is_unhealthy_even_with_a_cached_count(self):
        self.assertEqual(db._get_total_count(), 2)
        self.file.rename(self.root / "offline.db")
        with self.assertLogs(app.app.logger, "ERROR"):
            self.assertEqual(app.app.test_client().get("/health").status_code, 503)
        with self.assertRaises(sqlite3.OperationalError):
            db._connect()
        self.assertFalse(self.file.exists())

    def test_empty_catalog_and_failed_build_stop_before_network(self):
        with mock.patch.object(deploy, "_live_identity") as live, \
             mock.patch.object(deploy, "notify_failure") as alert, \
             mock.patch.object(deploy, "_transfer") as upload, \
             self.assertLogs(deploy.log, "ERROR"):
            with mock.patch.object(build_books, "rebuild", side_effect=OSError("disk full")):
                self.assertFalse(deploy.sync_to_fly())
            with closing(db._connect()) as conn, conn:
                conn.execute("DELETE FROM reviews")
            self.assertFalse(deploy.sync_to_fly())
            self.assertEqual(alert.call_count, 2)
            live.assert_not_called()
            upload.assert_not_called()

    def test_fresh_wal_backup_is_readable_and_query_only(self):
        build_books.rebuild()
        with closing(sqlite3.connect(self.file)) as c:
            c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            backup = self.root / "restored.db"
            shutil.copyfile(self.file, backup)
        with mock.patch.object(db, "DB_PATH", str(backup)):
            self.assertEqual(db.catalog_status(), (2, None))
            with closing(db.open_catalog()) as c:
                with self.assertRaises(sqlite3.OperationalError):
                    c.execute("DELETE FROM reviews")

    def test_wal_commit_rejection_and_final_deletion(self):
        build_books.rebuild()
        with closing(db._connect()) as writer:
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("DELETE FROM reviews WHERE id=1")
            writer.commit()
            path = self.root / "snapshot.db"
            expected = deploy._snapshot(path)
            self.assertEqual(expected[0], 1)
            with mock.patch.object(db, "DB_PATH", str(path)):
                self.assertEqual(db.catalog_status(), expected)
                self.assertEqual(app.app.test_client().get("/health").json["release_id"], expected[1])
                with closing(db.open_catalog()) as c:
                    self.assertEqual(c.execute("PRAGMA journal_mode").fetchone()[0], "delete")
                    self.assertEqual(c.execute("SELECT review_count FROM books").fetchone()[0], 1)
            writer.execute("DELETE FROM reviews")
            writer.commit()
        self.assertEqual(build_books.rebuild()["books"], 0)

    def test_removed_title_does_not_retain_a_book_key(self):
        build_books.rebuild()
        with closing(db._connect()) as c, c:
            c.execute("UPDATE reviews SET book_title='' WHERE id=1")
        build_books.rebuild()
        with closing(db.open_catalog()) as c:
            self.assertIsNone(c.execute("SELECT book_key FROM reviews WHERE id=1").fetchone()[0])

    def test_damaged_counts_and_search_index_are_rejected(self):
        stats = build_books.rebuild()
        with closing(db._connect()) as c:
            c.execute("UPDATE books SET review_count=1")
            with self.assertRaises(ValueError):
                deploy._validate(c, stats)
            c.rollback()
            c.execute("INSERT INTO reviews_fts(reviews_fts) VALUES('delete-all')")
            with self.assertRaises((sqlite3.DatabaseError, ValueError)):
                deploy._validate(c, stats)

    def test_other_publishers_cannot_bypass_pending_checks(self):
        deploy.WEEKLY_STATE.write_text('{"checks_pending_since":"2026-12-01"}')
        with mock.patch.object(deploy, "_snapshot") as snapshot:
            with self.assertRaisesRegex(RuntimeError, "checks outstanding"):
                deploy._publish(self.root, 1, None)
            snapshot.assert_not_called()

    def test_edit_during_snapshot_invalidates_it_even_with_identical_count(self):
        def concurrent_change(source):
            with closing(db._connect()) as c, c:
                c.execute("UPDATE reviews SET book_title='Corrected' WHERE id=1")
        with self.assertRaisesRegex(RuntimeError, "changed during snapshot"):
            build_books.rebuild(snapshot=concurrent_change)

    def test_publications_are_serialized(self):
        with deploy._publication_lock():
            with self.assertRaises(TimeoutError):
                with deploy._publication_lock(timeout=0):
                    self.fail("two publishers entered")

    def test_retry_uses_the_same_validated_snapshot(self):
        with mock.patch.object(deploy, "_live_identity", return_value=(2, "legacy")), \
             mock.patch.object(deploy, "_transfer", side_effect=[OSError("offline"), None]) as send, \
             mock.patch.object(deploy, "_verify_live", return_value=True) as verify, \
             mock.patch.object(deploy.time, "sleep"), self.assertLogs(deploy.log, "ERROR"):
            self.assertTrue(deploy.sync_to_fly(approved_count=2))
        self.assertEqual(send.call_args_list[0], send.call_args_list[1])
        expected = send.call_args.args[1]
        verify.assert_called_once_with(expected)
        saved = next((self.root / "backups/published").glob("*.gz"))
        path = self.root / "restored.db"
        with gzip.open(saved) as f:
            path.write_bytes(f.read())
        self.assertEqual(install_catalog.identity(path), expected)


class Installer(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.live = self.root / "reviews.db"
        self.new = self.root / f"reviews-{NEW}.db"
        for path, release in [(self.live, OLD), (self.new, NEW)]:
            with closing(sqlite3.connect(path)) as c, c:
                c.executescript("CREATE TABLE reviews(id); INSERT INTO reviews VALUES(1);"
                                "CREATE TABLE catalog_release(release_id,review_count);")
                c.execute("INSERT INTO catalog_release VALUES(?,1)", (release,))

    def test_no_swap_on_wrong_count_release_or_changed_live_file(self):
        for new, old in [((2, NEW), (1, OLD)), ((1, NEW), (1, NEW))]:
            with self.assertRaises(ValueError):
                install_catalog.install(self.root, new, old)
            self.assertEqual(install_catalog.identity(self.live), (1, OLD))
        with closing(sqlite3.connect(self.new)) as c, c:
            c.execute("UPDATE catalog_release SET release_id=?", (OLD,))
        with self.assertRaises(ValueError):
            install_catalog.install(self.root, (1, NEW), (1, OLD))

    def test_nonempty_wal_blocks_replacement(self):
        wal = self.root / "reviews.db-wal"
        wal.write_bytes(b"preserve")
        with mock.patch.object(install_catalog, "identity", side_effect=[(1, NEW), (1, OLD)]):
            with self.assertRaises(RuntimeError):
                install_catalog.install(self.root, (1, NEW), (1, OLD))
        self.assertEqual(wal.read_bytes(), b"preserve")
        self.assertTrue(self.new.exists())

    def test_same_count_new_release_replaces_file_and_clears_empty_sidecars(self):
        files = [self.root / ("reviews.db-" + x) for x in ("wal", "shm")]
        for p in files:
            p.touch()
        install_catalog.install(self.root, (1, NEW), (1, OLD))
        self.assertFalse(any(p.exists() for p in files))
        self.assertEqual(install_catalog.identity(self.live), (1, NEW))


class ReplaceBroken(LocalCatalog):
    """2026-09-27: the live database was malformed. The usual checks ask the
    site what it is serving, so they would have refused to repair it."""
    def setUp(self):
        super().setUp()
        self.server = self.root / "server"
        self.server.mkdir()
        self.live = self.server / "reviews.db"

    def stage(self):
        path = self.root / "snapshot.db"
        path.unlink(missing_ok=True)
        expected = deploy._snapshot(path)
        shutil.copyfile(path, self.server / f"reviews-{expected[1]}.db")
        return expected

    def test_sound_catalog_is_refused(self):
        first = self.stage()
        os.replace(self.server / f"reviews-{first[1]}.db", self.live)
        with self.assertRaisesRegex(ValueError, "sound"):
            install_catalog.install(self.server, self.stage(), deploy.BROKEN)
        self.assertEqual(install_catalog.identity(self.live), first)

    def test_damaged_missing_or_empty_catalog_is_replaced(self):
        good = self.stage()
        whole = (self.server / f"reviews-{good[1]}.db").read_bytes()
        middle = whole[:8192] + b"\xff" * (len(whole) - 8192)
        for damage in (b"not a database" * 100, whole[:len(whole) // 2], middle, b"", None):
            expected = self.stage()
            self.live.unlink(missing_ok=True)
            if damage is not None:
                self.live.write_bytes(damage)
            wal = self.server / "reviews.db-wal"
            wal.write_bytes(b"old log")
            install_catalog.install(self.server, expected, deploy.BROKEN)
            self.assertEqual(install_catalog.identity(self.live), expected)
            self.assertFalse(wal.exists())
            kept = self.server / "broken-reviews.db"
            self.assertEqual(kept.read_bytes() if kept.exists() else None, damage)

    def test_a_locked_catalog_is_not_called_broken(self):
        self.live.touch()
        with mock.patch.object(install_catalog, "identity",
                               side_effect=sqlite3.OperationalError("database is locked")):
            with self.assertRaises(sqlite3.OperationalError):
                install_catalog.broken(self.live)

    def test_only_used_on_request_and_only_when_the_site_has_no_answer(self):
        down = deploy.requests.HTTPError("503")
        with mock.patch.object(deploy, "_live_identity", side_effect=down):
            with self.assertRaises(deploy.requests.HTTPError):
                deploy._live_or_broken(False)
            with self.assertLogs(deploy.log, "WARNING"):
                self.assertEqual(deploy._live_or_broken(True), deploy.BROKEN)
        with mock.patch.object(deploy, "_live_identity", return_value=(2, OLD)):
            self.assertEqual(deploy._live_or_broken(True), (2, OLD))

    def test_size_floor_still_applies(self):
        with self.assertRaises(ValueError):
            deploy._check_size(150000, deploy.BROKEN[0], None)


class LiveCheck(unittest.TestCase):
    def test_identity_includes_generation_even_when_count_is_unchanged(self):
        answer = mock.Mock()
        answer.json.return_value = {"status": "ok", "reviews": 1234, "release_id": OLD}
        with mock.patch("requests.get", return_value=answer), \
             mock.patch("urllib.request.urlopen", side_effect=OSError("certificate verify failed")), \
             mock.patch("time.sleep"):
            self.assertTrue(deploy._site_serves((1234, OLD), wait=0.1))
            with self.assertLogs(deploy.log, "WARNING"):
                self.assertFalse(deploy._site_serves((1234, NEW), wait=0.01))

    def test_before_first_rollout_legacy_web_code_blocks_upload(self):
        response = mock.Mock()
        response.json.return_value = {"status": "ok", "reviews": 1234}
        with mock.patch("requests.get", return_value=response):
            with self.assertRaises(ValueError):
                deploy._live_identity()

    def test_count_and_certificate_diagnostics(self):
        with mock.patch.object(deploy, "_live_identity", return_value=(1200, OLD)), \
             mock.patch("time.sleep"), self.assertLogs(deploy.log, "WARNING") as logs:
            self.assertFalse(deploy._site_serves((1234, NEW), wait=0.01))
        self.assertIn("1200", logs.output[-1])
        self.assertIn("1234", logs.output[-1])
        with mock.patch("requests.get", side_effect=OSError("certificate verify failed")), \
             mock.patch("time.sleep"), self.assertLogs(deploy.log, "WARNING") as logs:
            self.assertFalse(deploy._site_serves((1234, NEW), wait=0.01))
        self.assertIn("certificate verify failed", logs.output[-1])

    def test_recheck_after_restart_and_no_restart_when_healthy(self):
        compile(deploy._RELOAD_PY, "reload", "exec")
        for checks in ([True], [False, True], [False, False, False], [False, False, True]):
            with mock.patch.object(deploy, "_site_serves", side_effect=checks) as probe, \
                 mock.patch.object(deploy, "_console", return_value=mock.Mock(stdout="RELOADED\n")) as reload, \
                 mock.patch("subprocess.run") as restart:
                self.assertEqual(deploy._verify_live((1, NEW)), checks[-1])
                self.assertEqual(probe.call_count, len(checks))
                self.assertEqual(reload.called, len(checks) > 1)
                self.assertEqual(restart.called, len(checks) > 2)

    def test_transfer_keeps_gzip_off_volume_and_stops_on_unpack_failure(self):
        with mock.patch("subprocess.run") as send, \
             mock.patch.object(deploy, "_console", return_value=mock.Mock(stdout="disk full")) as console:
            with self.assertRaisesRegex(RuntimeError, "unpack"):
                deploy._transfer("archive.gz", (1, NEW), (1, OLD))
        self.assertIn("put archive.gz /tmp/", send.call_args.kwargs["input"])
        self.assertEqual(console.call_count, 3)
        # leftovers of a killed sync go first, whatever release they were
        self.assertIn("/data/reviews-*.db", console.call_args_list[0].args[0])
        self.assertIn("rm -f", console.call_args.args[0])

    def test_working_copies_of_a_killed_sync_are_cleared(self):
        with tempfile.TemporaryDirectory() as d:
            old, now = Path(d, "reviews.db.upload-old"), Path(d, "reviews.db.upload-now")
            lock = Path(d, "reviews.db.upload.lock")
            old.mkdir(), now.mkdir(), lock.touch()
            (old / "reviews.db").touch()
            deploy._clear_stale_uploads(now)
            self.assertEqual((old.exists(), now.exists(), lock.exists()), (False, True, True))

    def test_floor_and_exact_manual_override(self):
        for size in [0, 199999, 210000]:
            with self.assertRaises(ValueError):
                deploy._check_size(size, 240000, None)
        deploy._check_size(210000, 240000, 210000)
        with self.assertRaises(ValueError):
            deploy._check_size(0, 240000, 0)

    def test_editorial_process_exits_nonzero_on_failed_sync(self):
        with mock.patch.object(deploy, "sync_to_fly", return_value=False):
            with self.assertRaises(SystemExit) as exc:
                exec(review_app._SYNC, {})
        self.assertEqual(exc.exception.code, 1)
