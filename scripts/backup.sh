#!/usr/bin/env bash
# Copy CLOSED raw day files (not today's, still being appended to) off the box, then
# verify the copies by checksum. Run daily by systemd/kalshi-backup.timer.
#
# Usage: scripts/backup.sh <rsync-target>     e.g. user@backup-host:/srv/kalshi-raw/
#        (or set BACKUP_TARGET in the environment)
set -euo pipefail

cd "$(dirname "$0")/.."
TARGET="${1:-${BACKUP_TARGET:-}}"
if [[ -z "$TARGET" ]]; then
    echo "usage: $0 <rsync-target>  (or set BACKUP_TARGET)" >&2
    exit 2
fi

TODAY="$(date -u +%Y-%m-%d)"
LIST="$(mktemp)"
trap 'rm -f "$LIST"' EXIT

# Paths relative to data/, excluding today's segments (<day>.<recv_ns>.ndjson.gz), which may be open.
(cd data && find raw -name '*.ndjson.gz' ! -name "${TODAY}.*" | sort) > "$LIST"
if [[ ! -s "$LIST" ]]; then
    echo "nothing to back up yet"
    exit 0
fi

# Closed day files never change, so never overwrite what's already at the target.
rsync -a --ignore-existing --files-from="$LIST" data/ "$TARGET"

# Verify: a checksum dry run must report no differences.
DIFF="$(rsync -a --checksum --dry-run --itemize-changes --files-from="$LIST" data/ "$TARGET")"
if [[ -n "$DIFF" ]]; then
    echo "backup verification FAILED - these files differ at the target:" >&2
    echo "$DIFF" >&2
    exit 1
fi
echo "backed up and verified $(wc -l < "$LIST") file(s) to $TARGET"
