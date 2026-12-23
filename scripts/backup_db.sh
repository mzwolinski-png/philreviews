#!/bin/bash
# Weekly backup of PhilReviews database to Google Drive
# Keeps the 4 most recent backups (~260 MB total at most)

set -euo pipefail
umask 077

# A backup that quietly stops is worse than none: say so by email.
cd "$(dirname "$0")/.."
warn() {
    /usr/bin/python3 -W ignore -c 'from notify import send_email
send_email("[PhilReviews] Weekly backup failed", "Check logs/backup_stderr.log on the Mac, then run: bash scripts/backup_db.sh")' || true
}
trap warn ERR

DB_PATH="/Users/mzwolinski/PhilReview/reviews.db"
BACKUP_DIR="/Users/mzwolinski/My Drive/My Documents/PhilReviews-backups"
TIMESTAMP=$(date +%Y-%m-%d)
BACKUP_FILE="$BACKUP_DIR/reviews-$TIMESTAMP.db.gz"
KEEP=4

mkdir -p "$BACKUP_DIR"

# Compress a snapshot (safe even if DB is being written to, thanks to WAL mode)
sqlite3 "$DB_PATH" ".backup '$BACKUP_DIR/reviews-$TIMESTAMP.db'"
gzip -f "$BACKUP_DIR/reviews-$TIMESTAMP.db"

echo "Backup created: $BACKUP_FILE ($(du -h "$BACKUP_FILE" | cut -f1))"

# The record of which digests and alerts have gone out (hashed addresses only).
# Without it, a restored or new machine could mail people twice.
MAIL_DB="$(dirname "$DB_PATH")/mail_delivery.db"
if [ -f "$MAIL_DB" ]; then
    sqlite3 "$MAIL_DB" ".backup '$BACKUP_DIR/mail_delivery.db'"
    echo "Mail history backed up"
fi

# Prune old backups, keeping the most recent $KEEP. NOTE: BACKUP_DIR contains
# spaces ("My Drive/My Documents"), so the old `xargs rm -f` split every path on
# whitespace and silently deleted nothing — backups accumulated for months. Use
# a whitespace-safe read loop instead, and log each removal.
set +e
ls -t "$BACKUP_DIR"/reviews-*.db.gz 2>/dev/null | tail -n +$((KEEP + 1)) | while IFS= read -r f; do
    rm -f "$f" && echo "Pruned old backup: $(basename "$f")"
done
set -e

echo "Backups in $BACKUP_DIR:"
ls -lh "$BACKUP_DIR"/reviews-*.db.gz 2>/dev/null

# Optional, separate subscription archive. Never copy a local subscribers.db.
if [[ -n "${PHILREVIEWS_BACKUP_KEY:-}" || -n "${PHILREVIEWS_PRIVATE_DIR:-}" ]]; then
    : "${PHILREVIEWS_BACKUP_KEY:?Set the owner-only backup key path}"
    : "${PHILREVIEWS_PRIVATE_DIR:?Set a dedicated backup directory}"
    "${PHILREVIEWS_BACKUP_PYTHON:-python3}" scripts/private_backup.py \
        --key "$PHILREVIEWS_BACKUP_KEY" backup --app "${FLY_APP:-philreviews}" \
        "$PHILREVIEWS_PRIVATE_DIR"
fi
