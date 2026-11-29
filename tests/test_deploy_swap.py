"""The production swap must take the old database's -wal/-shm files with it.

2026-09-27: a deploy's schema migration left an uncheckpointed write in
/data/reviews.db-wal; sync_to_fly swapped the database file but kept the WAL,
SQLite replayed it into the new file on open, and production answered some
searches with "database disk image is malformed".
"""
import inspect
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import deploy  # noqa: E402


class SwapClearsWal(unittest.TestCase):
    def test_swap_removes_the_old_wal_and_shm(self):
        src = inspect.getsource(deploy)
        swap = src[src.index("rm -f /data/reviews.db-wal /data/reviews.db-shm"):]
        # and it happens before the new file is moved into place
        self.assertIn("mv -f /data/reviews_new.db /data/reviews.db", swap)


class SyncDoesNotTakeTheSiteDown(unittest.TestCase):
    """2026-10-22: `fly apps restart` after each sync refused connections for
    ~13 s, and Search Console counted the crawls that landed then as 5xx."""
    def test_no_restart_unless_the_live_check_fails(self):
        src = inspect.getsource(deploy._sync_once)
        swap = src.index("mv -f /data/reviews_new.db")
        check = src.index("if _site_serves():", swap)
        self.assertLess(check, src.index("_RELOAD_SCRIPT", swap))
        self.assertLess(src.index("_RELOAD_SCRIPT", swap), src.index('"apps", "restart"', swap))
        self.assertIn("os.kill(master, signal.SIGHUP)", deploy._RELOAD_PY)

    def test_reload_script_is_valid_python(self):
        compile(deploy._RELOAD_PY, "reload", "exec")


class UploadStaysOffTheVolume(unittest.TestCase):
    """2026-10-11: the compressed upload on /data left no room to unpack it."""
    def test_compressed_upload_goes_to_tmp(self):
        src = inspect.getsource(deploy)
        self.assertIn("/tmp/reviews_new.db.gz", src)
        self.assertNotIn("put {gz_path} /data/", src)

    def test_unpack_result_is_checked(self):
        src = inspect.getsource(deploy)
        self.assertIn("UNPACK_OK", src)
        self.assertIn("Could not unpack", src)


class LiveCheck(unittest.TestCase):
    """2026-11-29: every sync run by hand restarted the app. The check asked
    the site for its count through urllib, which on the python.org 3.15 build
    has no CA bundle, so it failed on the certificate, said nothing, and the
    sync took that for a site still on the old database."""
    def setUp(self):
        self.patches = [
            mock.patch.object(deploy.db, "invalidate_caches"),
            mock.patch.object(deploy.db, "_get_total_count", return_value=1234),
            mock.patch.object(deploy.time, "sleep"),
            # the 3.15 failure, whichever interpreter runs the tests
            mock.patch("urllib.request.urlopen",
                       side_effect=OSError("certificate verify failed")),
        ]
        for p in self.patches:
            p.start()

    def tearDown(self):
        for p in self.patches:
            p.stop()

    def test_the_check_does_not_depend_on_the_system_certificates(self):
        answer = mock.Mock(**{"json.return_value": {"reviews": 1234}})
        with mock.patch("requests.get", return_value=answer):
            self.assertTrue(deploy._site_serves(wait=0.2))

    def test_a_stale_site_is_reported_with_both_counts(self):
        answer = mock.Mock(**{"json.return_value": {"reviews": 1200}})
        with mock.patch("requests.get", return_value=answer), \
                self.assertLogs(deploy.log, "WARNING") as logs:
            self.assertFalse(deploy._site_serves(wait=0.2))
        self.assertIn("1200", logs.output[-1])
        self.assertIn("1234", logs.output[-1])

    def test_a_check_that_cannot_reach_the_site_says_why(self):
        with mock.patch("requests.get", side_effect=OSError("certificate verify failed")), \
                self.assertLogs(deploy.log, "WARNING") as logs:
            self.assertFalse(deploy._site_serves(wait=0.2))
        self.assertIn("certificate verify failed", logs.output[-1])


if __name__ == "__main__":
    unittest.main()
