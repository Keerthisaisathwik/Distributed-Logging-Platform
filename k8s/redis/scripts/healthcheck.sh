#!/bin/sh
# Usage: healthcheck.sh redis-live | redis-ready | sentinel
set -u
. "${SCRIPT_DIR:-/opt/scripts}/lib.sh"
host=${LOCAL_HOST:-127.0.0.1}
case "$1" in
  redis-live)
    rcli probe "$PROBE_PASSWORD" -h "$host" PING | grep -Eq 'PONG|LOADING|BUSY' ;;
  redis-ready)
    info=$(rcli probe "$PROBE_PASSWORD" -h "$host" INFO replication) || exit 1
    printf '%s' "$info" | grep -Eq '^(role:master|master_link_status:up)' ;;
  sentinel)
    rcli app "$DISCOVERY_PASSWORD" -h "$host" -p 26379 PING | grep -q PONG ;;
  *) exit 2 ;;
esac
