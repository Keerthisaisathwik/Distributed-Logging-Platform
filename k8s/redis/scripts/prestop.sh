#!/bin/sh
# Hand over before shutdown if this pod is the primary. Output goes to `kubectl logs`.
sh "${SCRIPT_DIR:-/opt/scripts}/failover.sh" >> "${LOG_TARGET:-/proc/1/fd/1}" 2>&1 || true
