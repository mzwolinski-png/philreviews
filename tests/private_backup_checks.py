"""Opt-in recovery drills with synthetic data and no network or production keys."""
from contextlib import closing
import shlex
import subprocess
import sys
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest import mock

import db
from cryptography.fernet import Fernet, InvalidToken
from scripts import private_backup as backup


class Recovery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.key = self.root / "synthetic.key"
        backup.write_new(self.key, Fernet.generate_key())
        self.directory = self.root / "archives"
        self.live = self.root / "test.db"
        self.conn = sqlite3.connect(self.live)
        self.addCleanup(self.conn.close)
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(db._SUBSCRIBERS_SCHEMA)
        self.conn.execute("INSERT INTO subscribers(email,token,verified) VALUES "
                          "('test@example.invalid','private-token',1)")
        self.conn.execute("INSERT INTO follows(email,follow_type,follow_value,norm_value,token) "
                          "VALUES ('test@example.invalid','book','Title','title','other-token')")
        self.conn.execute("INSERT INTO confirmations(kind,target,token) VALUES ('follow',1,'pending')")
        self.conn.commit()
        # Exercise the exact online snapshot code against a local WAL database.
        # Use the same quoting as the Fly command, with a local path only.
        with mock.patch.object(backup.subprocess, "run") as run:
            run.return_value.stdout = b"PR-SNAPSHOT eA=="
            backup.fetch_snapshot("test")
        command = shlex.split(run.call_args.args[0][-1])
        self.assertEqual(command[:2], ["python3", "-c"])
        source = command[2].replace("file:/data/subscribers.db", self.live.as_uri())
        self.assertNotIn("/data/subscribers.db", source)
        if not hasattr(sqlite3.Connection, "serialize"):
            # The web image runs 3.12. On the Mac's 3.9, use a file for the same step.
            copy = str(self.root / "server-copy.db")
            source = source.replace("':memory:'", repr(copy)).replace(
                "snapshot.serialize()", f"(snapshot.close(), open({copy!r},'rb').read())[1]")
        output = subprocess.check_output([sys.executable, "-c", source])
        result = mock.Mock(stdout=b"Connecting...\n" + output)
        patch = mock.patch.object(backup.subprocess, "run", return_value=result)
        self.fly = patch.start()
        self.addCleanup(patch.stop)

    def save(self):
        return backup.backup("test", self.key, self.directory)

    def test_encrypted_roundtrip_including_wal_and_pending_alerts(self):
        archive = self.save()
        self.assertNotIn(b"test@example.invalid", archive.read_bytes())
        self.assertNotIn(str(self.key), str(self.fly.call_args))
        dest = self.root / "restore.db"
        backup.restore(archive, self.key, dest)
        self.assertEqual(dest.stat().st_mode & 0o777, 0o600)
        with closing(sqlite3.connect(dest)) as copy:
            for table in ("subscribers", "follows", "confirmations", "confirmation_attempts"):
                query = f"SELECT * FROM {table}"
                self.assertEqual(copy.execute(query).fetchall(), self.conn.execute(query).fetchall())
        with self.assertRaises(FileExistsError):
            backup.restore(archive, self.key, self.live)
        with self.assertRaises(FileExistsError):
            backup.restore(archive, self.key, dest)

    def test_tampering_and_wrong_key_fail_closed(self):
        archive = self.save()
        other = self.root / "wrong"
        backup.write_new(other, Fernet.generate_key())
        dest = self.root / "restore.db"
        with self.assertRaises(InvalidToken):
            backup.restore(archive, other, dest)
        archive.write_bytes(archive.read_bytes()[:-12])
        with self.assertRaises(InvalidToken):
            backup.restore(archive, self.key, dest)
        self.assertFalse(dest.exists())

    def test_keep_four_good_copies_and_never_prune_after_failure(self):
        copies = [self.save() for _ in range(5)]
        self.assertEqual(sorted(self.directory.iterdir()), copies[-4:])
        self.fly.return_value.stdout = b"PR-SNAPSHOT eA==\n"
        with self.assertRaises((sqlite3.DatabaseError, ValueError)):
            self.save()
        self.assertEqual(sorted(self.directory.iterdir()), copies[-4:])
        with self.assertRaises(ValueError):
            backup.backup("test", self.key, self.root)
        self.key.chmod(0o644)
        with self.assertRaises(ValueError):
            self.save()
