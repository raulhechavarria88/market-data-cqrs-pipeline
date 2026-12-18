#!/bin/sh
# Turns on FULL compatibility for every schema in the registry: a new version must be readable
# by old consumers and must read old events. Safe to run again.
set -eu
REGISTRY="${REGISTRY_URL:-http://schema-registry:8080/apis/registry/v3}"

until curl -sf "$REGISTRY/system/info" > /dev/null; do
  echo "waiting for $REGISTRY"
  sleep 2
done

status=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$REGISTRY/admin/rules" \
  -H 'Content-Type: application/json' -d '{"ruleType":"COMPATIBILITY","config":"FULL"}')
case "$status" in
  204) echo "global compatibility rule set to FULL" ;;
  409) echo "global compatibility rule already set" ;;
  *) echo "could not set the compatibility rule (HTTP $status)" >&2; exit 1 ;;
esac
