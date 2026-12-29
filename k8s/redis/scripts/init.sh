#!/bin/sh
# Creates this environment's credentials and cluster identity, once.
# Safe to re-run: existing values are never changed.
set -eu
NS=$POD_NAMESPACE

k() { kubectl -n "$NS" "$@"; }
exists() { [ -n "$(k get "$1" "$2" --ignore-not-found -o name)" ]; }
random() { head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
secret_value() { k get secret redis-auth -o "jsonpath={.data.$1}" | base64 -d; }

if ! exists secret redis-auth; then
  for key in ADMIN REPLICATION SENTINEL PROBE DISCOVERY BACKUP APP; do
    printf '%s_PASSWORD=%s\n' "$key" "$(random)"
  done | k create secret generic redis-auth --from-env-file=/dev/stdin
fi

# The only Secret your applications need.
if ! exists secret redis-credentials; then
  discovery=$(secret_value DISCOVERY_PASSWORD)
  app=$(secret_value APP_PASSWORD)
  k create secret generic redis-credentials --from-env-file=/dev/stdin <<ENV
REDIS_SENTINEL_NODES=redis-sentinel.${NS}.svc.cluster.local:26379
REDIS_SENTINEL_MASTER=mymaster
REDIS_SENTINEL_USERNAME=app
REDIS_SENTINEL_PASSWORD=${discovery}
REDIS_USERNAME=app
REDIS_PASSWORD=${app}
ENV
fi

# SEED=redis-0 lets a brand new cluster elect its first primary. Volumes left
# over from an older cluster carry a different CLUSTER_ID and are rejected.
if ! exists configmap redis-state; then
  k create configmap redis-state --from-literal=CLUSTER_ID="$(random)" --from-literal=SEED=redis-0
fi

# Clear SEED once all pods are ready: from then on only Sentinel picks the primary.
if [ -n "$(k get configmap redis-state -o 'jsonpath={.data.SEED}')" ]; then
  k wait statefulset/redis --for=jsonpath='{.status.readyReplicas}'=3 --timeout=840s
  k patch configmap redis-state --type merge -p '{"data":{"SEED":""}}'
fi
echo "Redis is initialised in ${NS}"
