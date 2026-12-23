"""Offline tests. Use throwaway catalogs, a fake Fly response and fake senders."""
from contextlib import closing, ExitStack
import gzip
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest import mock

import app
import db
import deploy
import notify
from scripts import mail_delivery as mail, send_digest as digest, send_follow_alerts as alerts

A = "reader@example.org"
B = "another@example.org"


class Local(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.patch = stack.enter_context
        self.root = Path(self.patch(tempfile.TemporaryDirectory()))
        self.patch(mock.patch.multiple(db, DB_PATH=str(self.root / "reviews.db"),
                                       SUBSCRIBERS_DB_PATH=str(self.root / "subs.db")))
        self.patch(mock.patch("smtplib.SMTP_SSL", side_effect=AssertionError("SMTP")))
        self.patch(mock.patch("subprocess.run", side_effect=AssertionError("subprocess")))
        self.patch(mock.patch("requests.get", side_effect=AssertionError("HTTP")))
        self.addCleanup(db.invalidate_caches)
        self.addCleanup(db.close_read_conn)
        db.invalidate_caches()
        db.init_db()


class Transport(unittest.TestCase):
    def test_smtp_refusal_and_failure_after_acceptance(self):
        with mock.patch.object(notify, "GMAIL_APP_PASSWORD", "fake"), \
                mock.patch.object(notify.smtplib, "SMTP_SSL") as smtp:
            session = smtp.return_value
            send = session.__enter__.return_value.send_message
            send.return_value = {A: (550, "rejected")}
            self.assertFalse(notify.send_email("Test", "Body", to=A))
            send.return_value = {}
            session.__exit__.side_effect = OSError("quit failed")
            self.assertTrue(notify.send_email("Test", "Body", to=A))


class Confirmations(Local):
    def setUp(self):
        super().setUp()
        self.patch(mock.patch.dict(app.app.config, TESTING=True))
        self.patch(mock.patch.object(app, "_looks_automated", return_value=""))
        self.patch(mock.patch.object(app._rate_limiter, "allow", return_value=True))
        self.subscribe = self.patch(mock.patch("notify.send_verification_email", return_value=True))
        self.follow = self.patch(mock.patch("notify.send_follow_verification_email", return_value=True))
        self.client = app.app.test_client()

    def signup(self, field="ethics", status=200):
        response = self.client.post("/subscribe", data=dict(email=A, subfields=field))
        self.assertEqual(response.status_code, status)
        if status == 200:
            return self.subscribe.call_args.args[1]
        self.assertNotIn("Check your email", response.get_data(as_text=True))

    def request_alert(self, value="Justice", status=200):
        res = self.client.post("/follow", data=dict(email=A, type="book", value=value))
        self.assertEqual(res.status_code, status)
        return self.follow.call_args.args[1]

    def sql(self, statement):
        with closing(db._sub_connect()) as conn, conn:
            return conn.execute(statement).fetchall()

    def test_active_preferences_and_unsubscribe_survive_changes(self):
        token = self.signup()
        self.assertEqual(self.client.get("/verify", query_string={"token": token}).status_code, 200)
        self.assertFalse(db.get_verified_subscribers())
        self.assertEqual(self.client.post("/verify", data={"token": token}).status_code, 200)
        self.sql("UPDATE subscribers SET created_at=datetime('now','-30 days')")
        pending = self.signup("science")
        self.assertEqual(self.sql("SELECT subfields, verified FROM subscribers"), [("ethics", 1)])
        self.assertFalse(db.verify_subscriber(token))
        self.assertTrue(db.verify_subscriber(pending))
        self.assertFalse(db.verify_subscriber(pending))
        self.assertEqual(self.sql("SELECT subfields, token FROM subscribers"), [("science", token)])
        next_token = self.signup("history")
        self.assertTrue(db.unsubscribe(token))
        self.assertFalse(db.verify_subscriber(next_token))
        self.assertFalse(self.sql("SELECT * FROM confirmations"))

    def test_expiry_and_resend_only_confirm_requested_alert(self):
        first = self.request_alert()
        other = self.request_alert("Republic")
        second = self.request_alert()
        self.assertNotEqual(first, second)
        self.assertFalse(db.verify_follow(first))
        self.assertTrue(db.verify_follow(second))
        self.assertFalse(db.verify_follow(second))
        self.assertEqual([f["follow_value"] for f in db.get_verified_follows()], ["Justice"])
        self.sql("UPDATE confirmations SET issued_at=datetime('now','-15 days')")
        self.assertFalse(db.verify_follow(other))
        self.assertFalse(db.pending_token_exists(other, "follow"))
        self.assertTrue(db.verify_follow(self.request_alert("Republic")))
        self.assertTrue(db.unfollow(second))

    def test_a_used_link_still_says_confirmed(self):
        token = self.signup()
        pages = [("/verify", token, "subscriber")]
        self.client.post("/verify", data={"token": token})
        change = self.signup("science")
        self.client.post("/verify", data={"token": change})
        pages.append(("/verify", change, "subscriber"))
        alert = self.request_alert()
        self.assertEqual(self.client.get("/follow/verify?token=" + alert).status_code, 200)
        self.assertFalse(db.already_confirmed(alert, "follow"))
        self.client.post("/follow/verify", data={"token": alert})
        pages.append(("/follow/verify", alert, "follow"))
        for url, used, kind in pages:
            for res in (self.client.post(url, data={"token": used}),
                        self.client.get(url, query_string={"token": used})):
                self.assertEqual(res.status_code, 200)
                self.assertIn("confirmed!", res.get_data(as_text=True))
        # Reopening the first link does not bring the old preferences back.
        self.assertEqual(self.sql("SELECT subfields FROM subscribers"), [("science",)])
        self.assertFalse(app._send_confirmation())
        self.assertTrue(db.unsubscribe(token))
        for used in (token, change):
            self.assertEqual(self.client.post("/verify", data={"token": used}).status_code, 404)

    def test_legacy_links_and_expired_changes(self):
        self.sql("INSERT INTO subscribers(email,token) VALUES('reader@example.org','legacy')")
        self.sql("INSERT INTO follows(email,follow_type,follow_value,norm_value,token) "
                 "VALUES('reader@example.org','book','Test','test','old-alert')")
        self.assertTrue(db.verify_subscriber("legacy"))
        self.assertTrue(db.verify_follow("old-alert"))
        token = self.signup()
        self.sql("UPDATE confirmations SET issued_at=datetime('now','-15 days')")
        self.assertFalse(db.verify_subscriber(token))
        self.assertTrue(db.unsubscribe("legacy"))
        self.assertTrue(db.unfollow("old-alert"))

    def test_skipped_and_failed_confirmations_are_retried(self):
        self.assertTrue(db.verify_subscriber(self.signup()))
        self.subscribe.return_value = False
        self.signup("science", 503)
        failed = self.subscribe.call_args.args[1]
        self.assertEqual(self.sql("SELECT status FROM confirmations"), [("failed",)])
        self.assertEqual(db.get_verified_subscribers()[0]["subfields"], "ethics")
        self.subscribe.return_value = True
        self.assertFalse(app._send_confirmation())
        self.sql("UPDATE confirmations SET retry_at=datetime('now','-2 minutes')")
        self.assertTrue(app._send_confirmation())
        self.subscribe.assert_called_with(A, failed)
        self.assertFalse(app._send_confirmation())
        self.assertTrue(db.verify_subscriber(failed))
        with mock.patch.object(app, "_VERIFY_SEND_CAP_PER_DAY", 0):
            self.signup("history", 503)
        self.assertEqual(self.sql("SELECT status, attempts FROM confirmations"), [("deferred", 0)])

    def test_follow_failure_retries_are_bounded(self):
        self.follow.return_value = False
        token = self.request_alert(status=503)
        for _ in range(4):
            self.sql("UPDATE confirmations SET retry_at=datetime('now','-2 minutes')")
            self.assertFalse(app._send_confirmation())
        self.assertEqual(self.follow.call_count, 3)
        self.assertEqual({c.args[1] for c in self.follow.call_args_list}, {token})


class Mailings(Local):
    def setUp(self):
        super().setUp()
        self.live = self.patch(mock.patch.object(deploy, "_live_identity"))
        self.recipients = self.patch(mock.patch.object(digest, "_get_subscribers_from_fly",
            return_value=[dict(email=e, token=e[0], subfields="all") for e in (A, B)]))
        self.follows = self.patch(mock.patch.object(alerts, "_get_follows_from_fly", return_value=[
            dict(email=e, token=e[0], follow_type="book", follow_value="Justice", norm_value="justice")
            for e in (A, B)]))
        self.email = self.patch(mock.patch.object(digest, "send_email", return_value=True))
        self.alert = self.patch(mock.patch.object(alerts, "send_follow_alert", return_value=True))
        self.add("Ancient", "1990-01-01")
        with closing(db._connect()) as c, c:
            c.execute("UPDATE reviews SET created_at=datetime('now','-60 days')")
        mail.prepare_follows()

    def add(self, title="Justice", issue="1998-10-00"):
        db.insert_review(dict(book_title=title, publication_date=issue,
                              publication_source="Ethics", book_author_last_name="Jones",
                              subfield_secondary="ethics", review_link=f"https://example.org/{title}"))

    def publish(self):
        path = self.root / "release.db"
        self.live.return_value = deploy._snapshot(path)
        archive = self.root / "backups" / "published" / f"reviews-{self.live.return_value[1]}.db.gz"
        archive.parent.mkdir(parents=True, exist_ok=True)
        with path.open("rb") as src, gzip.open(archive, "wb") as dst:
            shutil.copyfileobj(src, dst)

    def test_only_published_additions_with_issue_sections(self):
        self.add()
        self.add("Future", "9999-01-01")
        self.publish()
        self.add("Unpublished")
        self.recipients.return_value[1]["subfields"] = "science"
        self.recipients.return_value[0]["subfields"] = "ethics"
        self.assertEqual(digest.run_digest(), 1)
        msg = self.email.call_args
        for body in (msg.args[1], msg.kwargs["html_body"]):
            self.assertIn("earlier issues", body.lower())
            self.assertIn("future issue dates", body.lower())
            self.assertIn("1998-10", body)
            self.assertNotIn("1998-10-00", body)
            self.assertNotIn("Unpublished", body)
            self.assertNotIn("Ancient", body)
        self.assertEqual(digest.run_digest(), 0)
        self.email.assert_called_once()

    def test_bulk_import_is_counted_not_listed(self):
        for n in range(digest.MAX_OLDER + 7):
            self.add(f"Old{n:03}", f"19{n + 10}-01-01")
        self.add("Fresh", digest.date.today().isoformat())
        self.publish()
        self.assertEqual(digest.run_digest(), 2)
        msg = self.email.call_args
        self.assertIn("58 newly indexed", msg.args[0])
        for body in (msg.args[1], msg.kwargs["html_body"]):
            self.assertIn("58 newly indexed", body)
            self.assertIn("7 older reviews", body)
            self.assertIn("Fresh", body)
            self.assertIn("Old056", body)
            self.assertNotIn("Old006", body)
        self.assertEqual(digest.run_digest(), 0)

    def test_digest_partial_failure_then_new_batch_and_retry(self):
        self.add()
        self.publish()
        self.email.side_effect = [True, False, True, True]
        with self.assertRaises(RuntimeError):
            digest.run_digest()
        self.add("Later")
        self.publish()
        self.assertEqual(digest.run_digest(), 2)
        self.assertEqual(digest.run_digest(), 0)
        a, b = self.email.call_args_list[2:]
        self.assertEqual((a.kwargs["to"], b.kwargs["to"]), (A, B))
        self.assertNotIn("Justice", a.args[1])
        self.assertIn("Later", a.args[1])
        self.assertIn("Justice", b.args[1])
        self.assertIn("Later", b.args[1])

    def test_first_digest_failure_before_fetch_keeps_window(self):
        self.add()
        self.publish()
        with mock.patch.object(deploy, "_live_identity", side_effect=OSError("offline")):
            with self.assertRaises(OSError):
                digest.run_digest()
        with mail.batch("digest") as batch:
            self.assertIsNone(batch.lower)
            batch.conn.execute("UPDATE bootstrap SET since='2001-01-01'")
            batch.conn.commit()
        self.assertEqual(digest.run_digest(), 2)
        self.assertIn("Ancient", self.email.call_args.args[1])

    def test_missing_week_and_unsubscribed_recipient(self):
        self.add()
        self.publish()
        self.email.side_effect = [True, False, True]
        with self.assertRaises(RuntimeError):
            digest.run_digest()
        self.recipients.return_value.pop()
        self.add("Late")
        with closing(db._connect()) as conn, conn:
            conn.execute("UPDATE reviews SET created_at=datetime('now','-19 days')")
        self.publish()
        self.assertEqual(digest.run_digest(), 1)
        self.assertEqual(self.email.call_args.kwargs["to"], A)
        self.assertIn("Late", self.email.call_args.args[1])
        self.assertNotIn("Justice", self.email.call_args.args[1])

    def test_failed_fetch_is_distinct_from_zero(self):
        self.add()
        self.publish()
        self.follows.return_value = None
        with self.assertRaises(RuntimeError):
            alerts.send_follow_alerts()
        self.follows.return_value = []
        self.assertEqual(alerts.send_follow_alerts()["matches"], 0)
        self.alert.assert_not_called()
        with mail.batch("follow") as state:
            self.assertEqual(state.lower, 2)

    def test_count_neutral_replacement_partial_retry_and_overlapping_alerts(self):
        self.add()
        with closing(db._connect()) as c, c:
            c.execute("DELETE FROM reviews WHERE id=1")
        self.publish()
        self.follows.return_value.append(dict(email=A, token="author", follow_type="author",
                                               follow_value="Jones", norm_value="jones"))
        self.alert.side_effect = [True, False, True]
        with self.assertRaises(RuntimeError):
            alerts.send_follow_alerts()
        matches = self.alert.call_args_list[0].args[1]
        self.assertEqual(len(matches), 2)
        self.assertEqual(sum(len(m["reviews"]) for m in matches), 1)
        self.assertEqual(alerts.send_follow_alerts()["emails_sent"], 1)
        self.assertEqual(self.alert.call_args.args[0], B)
        self.assertEqual(alerts.send_follow_alerts()["matches"], 0)

    def test_missing_archive_blocks_sends_and_dry_run_is_read_only(self):
        self.add()
        self.publish()
        real = self.live.return_value
        self.live.return_value = (real[0], "other")
        with self.assertRaises(FileNotFoundError):
            digest.run_digest()
        self.live.return_value = real
        digest.run_digest(dry_run=True)
        self.assertEqual(alerts.send_follow_alerts(dry_run=True)["matches"], 2)
        self.email.assert_not_called()
        self.alert.assert_not_called()
        with mail.batch("digest") as state:
            self.assertIsNone(state.lower)
        self.assertEqual(digest.run_digest(), 2)

    def test_fetch_timeout_bad_response_and_empty_list(self):
        with mock.patch.object(mail.time, "sleep"), mock.patch.object(mail.subprocess, "run") as run:
            run.side_effect = [OSError(), mock.Mock(stdout="partial"), mock.Mock(stdout="banner\n[]")]
            self.assertEqual(mail.fetch_verified("follow"), [])
            run.side_effect = OSError()
            with self.assertRaises(RuntimeError):
                mail.fetch_verified("digest")

    def test_overlapping_processes_cannot_claim_same_batch(self):
        with mail.batch("digest"):
            with self.assertRaises(BlockingIOError):
                with mail.batch("digest"):
                    self.fail("second sender admitted")
