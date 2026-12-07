#!/usr/bin/env bash
# Seeds the local stack through the ops portal API: tenant `demo`, a
# TENANT_ADMIN key for the customer portal, table `orders`, a few entities.
# Idempotent: re-running mints a fresh key and reuses the rest.
#
#   PORTAL=http://127.0.0.1:8090 OPS_TOKEN=dev-ops-token deploy/local/seed.sh
set -euo pipefail

PORTAL=${PORTAL:-http://127.0.0.1:8090}
OPS_TOKEN=${OPS_TOKEN:-${CT_PORTAL_OPS_TOKEN:-dev-ops-token}}
TENANT=${TENANT:-demo}
EDGE=${EDGE:-http://127.0.0.1:8080}
OUT=${OUT:-data/demo-tenant.env}

ops() { # method path [json]
  local args=(-sS -X "$1" "$PORTAL/api/ops$2" -H "authorization: Bearer $OPS_TOKEN" -w '\n%{http_code}')
  if [[ $# -ge 3 ]]; then args+=(-H 'content-type: application/json' --data-raw "$3"); fi
  curl "${args[@]}"
}
check() { # response-with-status allowed-codes...
  local body code
  body=$(sed '$d' <<<"$1")
  code=$(tail -n1 <<<"$1")
  shift
  for c in "$@"; do [[ $code == "$c" ]] && { printf '%s' "$body"; return 0; }; done
  echo "unexpected HTTP $code: $body" >&2
  return 1
}

echo "==> tenant $TENANT"
# JSON goes through variables: bash 3.2 (macOS) brace-expands {a,b} inside "$(...)".
body=$(printf '{"tenant_id":"%s","quotas":{"max_tables":20,"max_wcu":5000,"max_rcu":20000}}' "$TENANT")
check "$(ops POST /tenants "$body")" 201 409 >/dev/null

echo "==> TENANT_ADMIN key"
body='{"role":"TENANT_ADMIN","description":"portal sign-in (seed)"}'
KEY=$(check "$(ops POST "/tenants/$TENANT/keys" "$body")" 201 | jq -r .api_key)

echo "==> table orders (HA, 4 shards)"
body='{"table_name":"orders","durability_mode":"HA_MULTI_AZ","shard_count":4}'
check "$(ops POST "/tenants/$TENANT/tables" "$body")" 201 409 >/dev/null

echo "==> waiting for orders to be ACTIVE"
st=UNKNOWN
for _ in $(seq 1 60); do
  st=$(check "$(ops GET "/tenants/$TENANT/tables/orders/shards")" 200 | jq -r .table.status)
  [[ $st == ACTIVE ]] && break
  sleep 1
done
[[ $st == ACTIVE ]] || { echo "orders is $st" >&2; exit 1; }

echo "==> sample entities through the edge"
put() {
  local code=000
  for _ in $(seq 1 20); do
    code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT \
      "$EDGE/v1/tables/orders/partitions/$1/entities/$2?mode=upsert" \
      -H "host: $TENANT.ct.localhost" -H "x-api-key: $KEY" -d "$3") || code=000
    [[ $code == 2* ]] && return 0
    sleep 1 # the proxy picks up new keys and shard maps within a second or two
  done
  echo "  could not write $1/$2 (HTTP $code)" >&2
}
put customer-1 order-8a92 '{"properties":{"items":12,"total":4200,"status":"paid"}}'
put customer-1 order-8a94 '{"properties":{"items":3,"total":410,"status":"shipped"}}'
put customer-2 order-8a93 '{"properties":{"items":1,"total":89,"status":"paid"}}'
put customer-3 profile '{"properties":{"name":"Carol","plan":"enterprise","vip":true}}'

mkdir -p "$(dirname "$OUT")"
printf 'TENANT=%s\nCT_API_KEY=%s\n' "$TENANT" "$KEY" >"$OUT"
cat <<MSG

  Customer portal  $PORTAL/cheaptable/
      tenant id    $TENANT
      API key      $KEY
  Ops portal       $PORTAL/ops/
      ops token    $OPS_TOKEN

  (saved to $OUT)
MSG
