#!/bin/sh
set -eu
umask 077
trap 'exit 0' TERM INT

SCRIPT_DIR=${SCRIPT_DIR:-/opt/scripts}
CONF_DIR=${CONF_DIR:-/opt/config}
RUN_DIR=${RUN_DIR:-/run/redis}
DATA_DIR=${DATA_DIR:-/data}
. "${SCRIPT_DIR}/lib.sh"
SELF="${POD_NAME}.${DOMAIN}"
MARKER="${DATA_DIR}/.initialised"

# The marker means "this volume has held a complete copy of this cluster's data".
CLUSTER_ID=$(cat "${STATE_DIR}/CLUSTER_ID")
[ -n "$CLUSTER_ID" ] || { echo "FATAL: ${STATE_DIR}/CLUSTER_ID is empty"; exit 1; }
if [ -f "$MARKER" ]; then
  owner=$(cat "$MARKER")
  if [ "$owner" != "$CLUSTER_ID" ]; then
    echo "FATAL: this volume belongs to cluster ${owner}, not ${CLUSTER_ID}. See README, Recovery."
    sleep 30; exit 1
  fi
fi

# Platform users, plus "app" for the services of this environment.
{
  echo "user default off"
  echo "user admin on #$(sha "$ADMIN_PASSWORD") ~* &* +@all"
  echo "user replication on #$(sha "$REPLICATION_PASSWORD") -@all +psync +replconf +ping"
  echo "user sentinel on #$(sha "$SENTINEL_PASSWORD") &__sentinel__:* -@all +multi +exec +ping +info +role +publish +subscribe +slaveof +replicaof +config|rewrite +client|setname +client|kill +script|kill"
  echo "user backup on #$(sha "$BACKUP_PASSWORD") -@all +ping +info +replconf +sync +psync"
  echo "user probe on #$(sha "$PROBE_PASSWORD") -@all +ping +info +role"
  echo "user app on #$(sha "$APP_PASSWORD") ~* &* +@all -@admin -@dangerous +info +role -script|flush -function|flush"
} > "${RUN_DIR}/users.acl"

# Decide our role. Sentinel majority first, then an explicit SEED. Never guess.
while :; do
  if MASTER=$(ask_sentinels); then
    [ "$MASTER" != "$SELF" ] && break
    # An empty or half-synced volume must not become primary: it would wipe the replicas.
    [ -f "$MARKER" ] && break
    [ "$(seed_host || true)" = "$SELF" ] && break
    echo "Unverified volume, refusing to be primary; waiting for failover"
  elif MASTER=$(seed_host); then
    break
  else
    echo "No primary agreed by 2 Sentinels and no SEED set; waiting"
  fi
  sleep 2
done

cp "${CONF_DIR}/redis.conf" "${RUN_DIR}/redis.conf"
chmod 600 "${RUN_DIR}/redis.conf"
{
  echo ""
  echo "dir ${DATA_DIR}"
  echo "aclfile ${RUN_DIR}/users.acl"
  echo "replica-announce-ip ${SELF}"
  echo "replica-announce-port 6379"
  echo "masteruser replication"
  echo "masterauth ${REPLICATION_PASSWORD}"
  if [ "$MASTER" != "$SELF" ]; then
    echo "replicaof ${MASTER} 6379"
    # Priority 0 = Sentinel will not promote it until the first sync completes.
    if [ ! -f "$MARKER" ]; then echo "replica-priority 0"; fi
  fi
} >> "${RUN_DIR}/redis.conf"

# Write the marker only once the data is really here.
(
  while :; do
    info=$(rcli admin "$ADMIN_PASSWORD" -h "${LOCAL_HOST:-127.0.0.1}" INFO replication) || info=""
    if printf '%s' "$info" | grep -Eq '^(role:master|master_link_status:up)'; then
      echo "$CLUSTER_ID" > "${MARKER}.tmp" && mv "${MARKER}.tmp" "$MARKER"
      rcli admin "$ADMIN_PASSWORD" -h "${LOCAL_HOST:-127.0.0.1}" CONFIG SET replica-priority 100 >/dev/null
      break
    fi
    sleep 1
  done
) &

echo "Starting ${SELF}; master is ${MASTER}"
exec redis-server "${RUN_DIR}/redis.conf"
