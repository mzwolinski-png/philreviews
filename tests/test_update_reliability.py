"""No mail, live sources, SSH or access to the actual weekly state."""
from contextlib import ExitStack
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(1, os.path.join(sys.path[0], "scripts"))
import crossref_scraper
import db
import update


class Checkpoints(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.enter_context(mock.patch.object(update, "STATE_FILE", str(root / "state.json")))
        stack.enter_context(mock.patch.object(db, "DB_PATH", str(root / "test.db")))
        db.init_db()
        db.insert_review(dict(book_title="Ethics", review_link="test"))
        stack.enter_context(mock.patch("time.sleep"))
        self.mail = stack.enter_context(mock.patch.object(update, "send_run_summary"))
        self.sync = stack.enter_context(mock.patch.object(update, "sync_to_fly", return_value=True))
        self.get = stack.enter_context(mock.patch("requests.get"))
        stack.enter_context(mock.patch.object(update, "_get_subscriber_count", return_value=0))
        stack.enter_context(mock.patch("submissions.collect", return_value=0))
        stack.enter_context(mock.patch("generate_weekly_report.generate_report"))
        stack.enter_context(mock.patch("integrity_check.flag_suspect_recent",
                                       return_value={"suspects": []}))
        stack.enter_context(mock.patch("philosophia_symposia.run",
                                       return_value=dict(inserted=0, updated=0, symposia=0)))
        stack.enter_context(mock.patch.object(crossref_scraper.CrossrefReviewScraper,
                                               "JOURNALS", {"A": {}, "B": {}}))
        self.initial = {"last_run": "2026-11-01T08:00:00",
                        "crossref_from": {"A": "2026-10-28", "B": "2026-10-29"}}
        update.save_state(self.initial)

    def run_job(self, flag):
        with mock.patch.object(sys, "argv", ["update.py", flag]):
            update.main()

    @staticmethod
    def page(items=None, cursor=None):
        result = mock.Mock()
        result.json.return_value = {"message": {"items": items or [], "next-cursor": cursor}}
        return result

    def test_page_two_failure_selective_run_then_recovery(self):
        self.get.side_effect = [self.page([{"title": ["Partial result"]}], "page2"),
                                OSError("offline"), self.page()]
        self.run_job("--crossref")
        state = update.load_state()
        self.assertIn("A", self.mail.call_args.args[1]["errors"][0])
        self.assertEqual(state["crossref_from"]["A"], "2026-10-28")
        self.assertNotEqual(state["crossref_from"]["B"], "2026-10-29")
        self.assertEqual(state["last_run"], self.initial["last_run"])
        with mock.patch.object(update, "run_ndpr", return_value={"new": 0}):
            self.run_job("--ndpr")
        self.assertEqual(update.load_state(), state)
        self.get.reset_mock()
        self.get.side_effect = [self.page(), self.page()]
        self.run_job("--crossref")
        self.assertIn("from-index-date:2026-10-28",
                      self.get.call_args_list[0].kwargs["params"]["filter"])
        self.assertNotEqual(update.load_state()["crossref_from"]["A"], "2026-10-28")

    def test_failed_publication_keeps_state_and_returns_failure(self):
        self.get.side_effect = [self.page(), self.page()]
        self.sync.return_value = False
        with self.assertRaises(SystemExit) as exc:
            self.run_job("--crossref")
        self.assertEqual(exc.exception.code, 1)
        self.assertEqual(update.load_state(), self.initial)
        self.assertTrue(self.mail.call_args.args[1]["errors"])

    def test_follow_backlog_waits_for_success_and_retries_on_quiet_run(self):
        update.mail_delivery.prepare_follows()
        db.insert_review(dict(book_title="Ethics II", review_link="second"))
        with db._connect() as conn:
            conn.execute("DELETE FROM reviews WHERE id=1")
        with mock.patch.object(update, "run_ndpr", return_value={"new": 0}), \
                mock.patch("send_follow_alerts.send_follow_alerts") as send, \
                mock.patch.object(update, "notify_failure") as warn:
            self.sync.return_value = False
            with self.assertRaises(SystemExit):
                self.run_job("--ndpr")
            send.assert_not_called()
            self.sync.return_value = True
            send.side_effect = [RuntimeError("temporary failure"), {"emails_sent": 1}]
            with self.assertRaises(SystemExit):
                self.run_job("--ndpr")
            self.assertEqual(warn.call_args.args[0], "follow_alerts")
            self.run_job("--ndpr")
            self.assertEqual(send.call_count, 2)

    def test_dry_run_does_not_advance_or_publish(self):
        self.get.side_effect = [self.page(), self.page()]
        with mock.patch.object(sys, "argv", ["update.py", "--crossref", "--dry-run"]):
            update.main()
        self.assertEqual(update.load_state(), self.initial)
        self.sync.assert_not_called()
        self.mail.assert_not_called()
