"""Opt-in encrypted backup of the separate Fly subscription database.

Run on the publishing machine. The private key never goes to Fly. Only the
encrypted archive goes to the backup directory. Never print captured output.
"""
import argparse
import base64
from contextlib import closing
from datetime import datetime, timezone
import os
import re
from pathlib import Path
import sqlite3
import stat
import subprocess
import tempfile

from cryptography.fernet import Fernet


# Run with the Python 3.12 already in the web image. Online backup includes WAL
# commits. Serialize the snapshot in memory without writing files on the volume.
_REMOTE = """import base64, sqlite3
source = sqlite3.connect('file:/data/subscribers.db?mode=ro', uri=True)
snapshot = sqlite3.connect(':memory:')
source.backup(snapshot)
print('PR-SNAPSHOT ' + base64.b64encode(snapshot.serialize()).decode('ascii'))
"""


def fetch_snapshot(app):
    # Fixed script only. No local paths, encryption keys or subscriber data in argv.
    command = 'python3 -c "' + ";".join(_REMOTE.splitlines()) + '"'
    result = subprocess.run(["fly", "ssh", "console", "-a", app, "-C", command],
                            capture_output=True, timeout=180, check=True)
    lines = [line[12:] for line in result.stdout.splitlines() if line.startswith(b"PR-SNAPSHOT ")]
    if len(lines) != 1:
        raise RuntimeError("Expected one Fly database snapshot")
    return base64.b64decode(lines[0], validate=True)


def write_new(path, data):
    """Use exclusive creation even on synced folders without hard links."""
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as tmp:
        try:
            tmp.write(data)
            tmp.flush()
            os.fsync(tmp.fileno())
        except BaseException:
            path.unlink(missing_ok=True)
            raise


def cipher(key):
    info = key.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_uid != os.getuid():
        raise ValueError("Use an owner-only regular key file (mode 0600)")
    return Fernet(key.read_bytes().strip())


def validate(data):
    # Writing to a private temp directory also supports snapshots originally
    # created in WAL mode, which older SQLite cannot open read-only. Only a complete, readable database may be restored.
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "check.db"
        path.write_bytes(data)
        with closing(sqlite3.connect(path)) as conn:
            if conn.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise ValueError("Invalid SQLite snapshot")
            for table, fields in (("subscribers", "email,token,verified,subfields"),
                                  ("follows", "email,token,verified,follow_type,norm_value"),
                                  ("confirmations", "token,kind,target,status"),
                                  ("confirmation_attempts", "attempted_at")):
                conn.execute(f"SELECT {fields} FROM {table} LIMIT 0")


def backup(app, key, directory):
    if key.resolve().is_relative_to(directory.resolve()):
        raise ValueError("Keep the key outside the backup directory")
    fernet = cipher(key)
    data = fetch_snapshot(app)
    encrypted = fernet.encrypt(data)
    validate(fernet.decrypt(encrypted))
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    output = directory / f"subscriptions-{stamp}.fernet"
    write_new(output, encrypted)
    if fernet.decrypt(output.read_bytes()) != data:
        raise ValueError("Archive verification failed")
    # Never prune on a failed backup or touch another backup set.
    copies = sorted(p for p in directory.glob("subscriptions-*.fernet")
                    if re.fullmatch(r"subscriptions-[0-9]{8}T[0-9]{12}Z[.]fernet", p.name)
                    and p.is_file() and not p.is_symlink())
    for old in copies[:-4]:
        if old != output:
            old.unlink()
    return output


def restore(archive, key, output):
    data = cipher(key).decrypt(archive.read_bytes())
    validate(data)
    if any(Path(str(output) + suffix).exists() for suffix in ("-shm", "-wal", "-journal")):
        raise FileExistsError("Destination has SQLite sidecars")
    write_new(output, data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--key", required=True, type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("keygen")
    save = commands.add_parser("backup")
    save.add_argument("--app", required=True)
    save.add_argument("directory", type=Path)
    load = commands.add_parser("restore")
    load.add_argument("archive", type=Path)
    load.add_argument("destination", type=Path)
    args = parser.parse_args()
    if args.command == "keygen":
        write_new(args.key, Fernet.generate_key())
    elif args.command == "backup":
        backup(args.app, args.key, args.directory)
    else:
        restore(args.archive, args.key, args.destination)
    print("Subscription", args.command, "complete")


if __name__ == "__main__":
    main()
