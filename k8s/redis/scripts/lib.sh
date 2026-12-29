#!/bin/sh
# Shared helpers. Sourced by the in-pod scripts.
DOMAIN="redis-headless.${POD_NAMESPACE}.svc.cluster.local"
SENTINEL_DOMAIN="redis-sentinel-headless.${POD_NAMESPACE}.svc.cluster.local"
STATE_DIR=${STATE_DIR:-/opt/state}
MASTER_NAME=mymaster

sha() { printf '%s' "$1" | sha256sum | cut -d' ' -f1; }

# rcli <user> <password> <redis-cli args...>
rcli() {
  _user=$1; _pass=$2; shift 2
  REDISCLI_AUTH="$_pass" timeout 3 redis-cli --no-auth-warning --user "$_user" "$@" 2>/dev/null
}

# Primary hostname that at least 2 of 3 Sentinels agree on. One stale or
# freshly reset Sentinel must never decide this on its own.
ask_sentinels() {
  _m=$(for _i in 0 1 2; do
      rcli app "$DISCOVERY_PASSWORD" -h "redis-sentinel-${_i}.${SENTINEL_DOMAIN}" -p 26379 \
        SENTINEL get-master-addr-by-name "$MASTER_NAME" | head -n 1
    done | grep "\.${DOMAIN}\$" | sort | uniq -c | awk '$1 >= 2 {print $2; exit}')
  [ -n "$_m" ] && printf '%s\n' "$_m"
}

# The pod an operator (or the first install) explicitly chose as primary, if any.
seed_host() {
  _s=$(cat "${STATE_DIR}/SEED" 2>/dev/null) || return 1
  case "$_s" in
    redis-[0-2]) printf '%s.%s\n' "$_s" "$DOMAIN" ;;
    *) return 1 ;;
  esac
}

# Where to snapshot from: a replica in sync, so the primary is not loaded and
# Sentinel does not record the backup client as a replica. Primary as fallback.
backup_source() {
  _primary=$(ask_sentinels) || return 1
  for _i in 0 1 2; do
    _h="redis-${_i}.${DOMAIN}"
    [ "$_h" = "$_primary" ] && continue
    if rcli backup "$BACKUP_PASSWORD" -h "$_h" INFO replication | grep -q '^master_link_status:up'; then
      printf '%s\n' "$_h"; return 0
    fi
  done
  printf '%s\n' "$_primary"
}
