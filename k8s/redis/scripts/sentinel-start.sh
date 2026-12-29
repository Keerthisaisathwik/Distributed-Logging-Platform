#!/bin/sh
set -eu
umask 077
trap 'exit 0' TERM INT

SCRIPT_DIR=${SCRIPT_DIR:-/opt/scripts}
CONF_DIR=${CONF_DIR:-/opt/config}
DATA_DIR=${DATA_DIR:-/data}
. "${SCRIPT_DIR}/lib.sh"
SELF="${POD_NAME}.${SENTINEL_DOMAIN}"
CONF="${DATA_DIR}/sentinel.conf"

resolves() { getent hosts "$1" >/dev/null 2>&1; }

find_master_among_redis() {
  for i in 0 1 2; do
    h="redis-${i}.${DOMAIN}"
    info=$(rcli probe "$PROBE_PASSWORD" -h "$h" INFO replication) || continue
    if printf '%s' "$info" | grep -q '^role:master' &&
       ! printf '%s' "$info" | grep -q '^connected_slaves:0'; then
      printf '%s\n' "$h"; return 0
    fi
  done
  return 1
}

# Keep what Sentinel learned before a restart: master, epochs and peers.
MONITOR=""
if [ -f "$CONF" ]; then
  MONITOR=$(grep "^sentinel monitor ${MASTER_NAME} " "$CONF" || true)
fi
if [ -z "$MONITOR" ]; then
  # State lost: learn the primary from a source of truth, never from a default.
  until MASTER=$(ask_sentinels) || MASTER=$(find_master_among_redis) || MASTER=$(seed_host); do
    echo "No state, no running primary and no SEED. Refusing to guess: run scripts/recover.sh"
    sleep 5
  done
  MONITOR="sentinel monitor ${MASTER_NAME} ${MASTER} 6379 2"
fi
master_host=$(printf '%s' "$MONITOR" | awk '{print $4}')
until resolves "$master_host"; do echo "Waiting for DNS: ${master_host}"; sleep 2; done

STATE="${DATA_DIR}/sentinel.state"
: > "$STATE"
if [ -f "$CONF" ]; then
  grep -E '^sentinel (config-epoch|leader-epoch|current-epoch|known-replica|known-sentinel) ' "$CONF" |
  while read -r _ kind a b c; do
    case "$kind" in
      # Sentinel refuses to start on an unresolvable peer; it rediscovers it anyway.
      known-replica|known-sentinel) resolves "$b" || continue ;;
    esac
    echo "sentinel ${kind} ${a} ${b:-} ${c:-}" | sed 's/ *$//'
  done > "$STATE"
fi

{
  cat "${CONF_DIR}/sentinel.conf"
  echo ""
  echo "dir ${DATA_DIR}"
  echo "sentinel myid $(printf '%s' "$SELF" | sha1sum | cut -c1-40)"
  echo "sentinel announce-ip ${SELF}"
  echo "sentinel announce-port 26379"
  echo "$MONITOR"
  echo "sentinel down-after-milliseconds ${MASTER_NAME} 5000"
  echo "sentinel failover-timeout ${MASTER_NAME} 60000"
  echo "sentinel parallel-syncs ${MASTER_NAME} 1"
  echo "sentinel auth-user ${MASTER_NAME} sentinel"
  echo "sentinel auth-pass ${MASTER_NAME} ${SENTINEL_PASSWORD}"
  echo "sentinel sentinel-user peer"
  echo "sentinel sentinel-pass ${SENTINEL_PASSWORD}"
  echo "user default off"
  echo "user admin on #$(sha "$ADMIN_PASSWORD") ~* &* +@all"
  echo "user peer on #$(sha "$SENTINEL_PASSWORD") &* -@all +auth +hello +ping +publish +client|setname +sentinel|is-master-down-by-addr"
  # Used by applications for master discovery only (read-only).
  echo "user app on #$(sha "$DISCOVERY_PASSWORD") &* -@all +auth +hello +ping +role +info +client|setname +client|setinfo +client|id +subscribe +psubscribe +unsubscribe +punsubscribe +sentinel|get-master-addr-by-name +sentinel|master +sentinel|replicas +sentinel|slaves +sentinel|sentinels"
  cat "$STATE"
} > "${CONF}.new"
mv "${CONF}.new" "$CONF"
rm -f "$STATE"

exec redis-sentinel "$CONF"
