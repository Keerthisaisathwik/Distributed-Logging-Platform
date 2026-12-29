#!/bin/sh
# Planned failover that keeps every acknowledged write.
# Runs inside the current primary's pod: pause writes, let replicas catch up,
# fail over, then demote this node before writes resume.
set -u
. "${SCRIPT_DIR:-/opt/scripts}/lib.sh"
LOCAL=${LOCAL_HOST:-127.0.0.1}
SELF="${POD_NAME}.${DOMAIN}"

log() { echo "failover: $*"; }
adm() { rcli admin "$ADMIN_PASSWORD" -h "$LOCAL" "$@"; }
repl() { adm INFO replication | tr -d '\r'; }

# True when every online replica has reached the primary's offset.
caught_up() {
  repl | awk -F'[:=,]' '
    /^master_repl_offset:/ { m = $2 }
    /^slave[0-9]+:/ && /state=online/ { n++; for (i = 1; i < NF; i++) if ($i == "offset") o[n] = $(i + 1) }
    END { if (!n) exit 1; for (i = 1; i <= n; i++) if (o[i] + 0 < m + 0) exit 1 }'
}

repl | grep -q '^role:master' || { log "${SELF} is not the primary; nothing to do"; exit 0; }
repl | grep -q 'state=online' || { log "no online replica; not failing over"; exit 1; }

adm CLIENT PAUSE 30000 WRITE | grep -q OK || { log "could not pause writes"; exit 1; }
trap 'adm CLIENT UNPAUSE >/dev/null' EXIT

n=0
until caught_up; do
  n=$((n + 1))
  [ "$n" -ge 20 ] && { log "replicas did not catch up; aborted, writes resume"; exit 1; }
  sleep 0.2
done

started=""
for attempt in 1 2 3; do
  for i in 0 1 2; do
    reply=$(rcli admin "$ADMIN_PASSWORD" -h "redis-sentinel-${i}.${SENTINEL_DOMAIN}" -p 26379 \
      SENTINEL failover "$MASTER_NAME") || continue
    case "$reply" in OK*|INPROG*) started=yes; break ;; esac
  done
  [ -n "$started" ] && break
  log "Sentinel did not accept (attempt ${attempt}): ${reply:-no reply}"
  sleep 1
done
[ -n "$started" ] || { log "no Sentinel started a failover; writes resume"; exit 1; }

# Promotion may still happen from here on, so never unpause early on failure.
trap - EXIT
n=0
while [ "$n" -lt 100 ]; do
  for i in 0 1 2; do
    peer="redis-${i}.${DOMAIN}"
    [ "$peer" = "$SELF" ] && continue
    if rcli probe "$PROBE_PASSWORD" -h "$peer" INFO replication | grep -q '^role:master'; then
      adm REPLICAOF "$peer" 6379 >/dev/null
      adm CLIENT KILL TYPE normal >/dev/null   # clients reconnect and rediscover
      adm CLIENT UNPAUSE >/dev/null
      log "${peer} is now primary"
      exit 0
    fi
  done
  n=$((n + 1)); sleep 0.2
done
log "no replica was promoted in time; writes stay paused until the pause expires"
exit 1
