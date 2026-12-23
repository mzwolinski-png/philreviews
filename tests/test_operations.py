"""Startup, logging and index maintenance on an isolated catalog."""
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import unittest
from unittest.mock import patch

from bs4 import BeautifulSoup
from gunicorn.glogging import Logger

import app
import db
from tests.catalog_fixture import use_catalog as setUpModule


class Operations(unittest.TestCase):
    def setUp(self):
        self.client = app.app.test_client()

    def test_initial_data_matches_api_even_with_symposia_and_citations(self):
        page = BeautifulSoup(self.client.get("/").data, "html.parser")
        data = json.loads(page.find(id="initial-page").string)
        self.assertEqual(data, self.client.get("/api/reviews").get_json())
        self.assertTrue(any(row["citation"] for row in data["reviews"]))
        self.assertEqual([len(row["peers"]) for row in data["reviews"]
                          if row["type"] == "symposium"], [2, 2, 2])
        self.assertEqual(len(page.select("#review-tbody tr")), data["total"])

    def test_gunicorn_omits_query_address_and_referrer(self):
        docker = (Path(__file__).resolve().parents[1] / "Dockerfile").read_text()
        cmd = json.loads(docker.split("\nCMD ")[1])
        fmt = cmd[cmd.index("--access-logformat") + 1]
        env = dict(PATH_INFO="/verify", REQUEST_METHOD="GET", QUERY_STRING="token=private",
                   RAW_URI="/verify?token=private", SERVER_PROTOCOL="HTTP/1.1",
                   REMOTE_ADDR="private", HTTP_USER_AGENT="GPTBot/1.2", HTTP_REFERER="private")
        from datetime import timedelta
        from types import SimpleNamespace
        response = SimpleNamespace(status="200 OK", sent=100, headers=[])
        logger = object.__new__(Logger)
        atoms = logger.atoms(response, [], env, timedelta(seconds=1))
        line = fmt % logger.atoms_wrapper_class(atoms)
        self.assertIn("GET /verify 200", line)
        self.assertIn("GPTBot/1.2", line)
        self.assertNotIn("private", line)

    def test_report_query_tokens_never_reach_log_storage_or_status(self):
        report = {"document-uri": "https://philreviews.org/verify?token=private",
                  "blocked-uri": "https://cdn.example/app.js?private#more",
                  "violated-directive": "script-src private"}
        with patch.object(app.app.logger, "handle") as handle:
            self.assertEqual(self.client.post("/csp-report", json=report).status_code, 204)
            self.assertNotIn("private", str(handle.call_args_list))
        with closing(sqlite3.connect(app.CSP_DB_PATH)) as conn, conn:
            row = conn.execute("SELECT * FROM csp_violations").fetchone()
            self.assertNotIn("private", str(row))
            # Existing reports from an older version are also redacted on read.
            conn.execute("UPDATE csp_violations SET sample_document=?", (report["document-uri"],))
        self.assertNotIn(b"private", self.client.get("/csp-status").data)

    def test_trigger_upgrade_is_idempotent_and_skips_unindexed_edits(self):
        with closing(db._connect()) as conn:
            conn.execute("BEGIN")
            conn.execute("DROP TRIGGER reviews_au")
            conn.execute("CREATE TRIGGER reviews_au AFTER UPDATE ON reviews BEGIN SELECT 1; END")
            db.ensure_fts_update_trigger(conn)
            version = conn.execute("PRAGMA schema_version").fetchone()
            db.ensure_fts_update_trigger(conn)
            self.assertEqual(version, conn.execute("PRAGMA schema_version").fetchone())
            before = conn.total_changes
            conn.execute("UPDATE reviews SET language='fr', book_key=NULL WHERE id=1")
            conn.execute("UPDATE reviews SET book_title=book_title WHERE id=1")
            self.assertEqual(conn.total_changes - before, 2)
            conn.execute("UPDATE reviews SET reviewer_last_name='Testreader' WHERE id=1")
            self.assertEqual(conn.execute("SELECT rowid FROM reviews_fts WHERE "
                                          "reviews_fts MATCH 'Testreader'").fetchall(), [(1,)])
            conn.execute("UPDATE reviews SET reviewer_last_name=NULL WHERE id=1")
            conn.execute("UPDATE reviews SET id=99 WHERE id=1")
            conn.execute("INSERT INTO reviews_fts(reviews_fts,rank) VALUES('integrity-check',1)")
            conn.rollback()
