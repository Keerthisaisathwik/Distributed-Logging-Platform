#!/bin/sh
# Snapshot the primary into BACKUP_DIR, verify it, keep the newest KEEP files.
set -eu
. "${SCRIPT_DIR:-/opt/scripts}/lib.sh"
BACKUP_DIR=${BACKUP_DIR:-/backups}
KEEP=${KEEP:-28}

source=$(backup_source) || { echo "No primary agreed by Sentinel"; exit 1; }
file="${BACKUP_DIR}/redis-$(date -u +%Y%m%dT%H%M%SZ).rdb"
REDISCLI_AUTH="$BACKUP_PASSWORD" redis-cli --no-auth-warning --user backup -h "$source" --rdb "${file}.tmp"
redis-check-rdb "${file}.tmp" >/dev/null
mv "${file}.tmp" "$file"
echo "Saved ${file} ($(wc -c < "$file") bytes)"
find "$BACKUP_DIR" -name 'redis-*.rdb' | sort -r | tail -n +$((KEEP + 1)) | xargs -r rm -f
