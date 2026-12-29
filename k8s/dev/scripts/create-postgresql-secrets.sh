#!/bin/bash

set -euo pipefail

NAMESPACE="${1:-default}"

POSTGRESQL_USERNAME="postgresql_user"
POSTGRESQL_PASSWORD="$(openssl rand -hex 24)"
SECRET_NAME="pg-app-credentials"

# Reuse existing credentials
if kubectl get secret "$SECRET_NAME" -n "$NAMESPACE" >/dev/null 2>&1; then
    echo "✅ Existing PostgreSQL credentials Secret found — reusing it"
    exit 0
fi

echo "Kubernetes namespace: $NAMESPACE"
echo "PostgreSQL username: $POSTGRESQL_USERNAME"

kubectl create secret generic "$SECRET_NAME" \
  -n "$NAMESPACE" \
  --type=kubernetes.io/basic-auth \
  --from-literal=username="$POSTGRESQL_USERNAME" \
  --from-literal=password="$POSTGRESQL_PASSWORD" \
  --dry-run=client -o yaml | kubectl apply -f -

unset POSTGRESQL_USERNAME POSTGRESQL_PASSWORD

echo "✅ PostgreSQL credentials Secret created"