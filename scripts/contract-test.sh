#!/usr/bin/env bash
# Contract-test the REST API with Schemathesis (property-based testing
# against apis/openapi.yaml): builds the service, boots it on real
# Postgres on a loopback port, waits for /healthz, generates
# valid AND invalid requests for every operation, and asserts the
# responses conform to the spec (status codes, content types, response
# schemas; positive data accepted, negative data rejected).
#
# Mirrors the `contract` job in .github/workflows/ci.yml — same pinned
# Schemathesis version, same flags — so a local pass means a CI pass.
#
# Requires `st` on PATH:
#   python3 -m pip install --user 'schemathesis==4.28.0'
set -euo pipefail

SCHEMATHESIS_VERSION="4.28.0"
PORT="${CONTRACT_PORT:-18084}"
BASE_URL="http://127.0.0.1:${PORT}"
MAX_EXAMPLES="${CONTRACT_MAX_EXAMPLES:-100}"

if ! command -v st >/dev/null 2>&1; then
  echo "schemathesis (st) is not installed (or not on PATH)."
  echo "Install the exact version CI pins:"
  echo "  python3 -m pip install --user 'schemathesis==${SCHEMATHESIS_VERSION}'"
  exit 1
fi

if [ -z "${DATABASE_URL:-}" ]; then
  echo "DATABASE_URL is not set — this service has no in-memory mode (ADR 0055)"
  echo "(cmd/order requires real Postgres and applies migrations on boot)."
  echo "Start a disposable one and export DATABASE_URL, e.g.:"
  echo "  docker run -d --rm --name om-contract-pg -p 18099:5432 \\"
  echo "    -e POSTGRES_USER=order -e POSTGRES_PASSWORD=order \\"
  echo "    -e POSTGRES_DB=order_management postgres:16"
  echo "  export DATABASE_URL='postgres://order:order@localhost:18099/order_management?sslmode=disable'"
  exit 1
fi

cd "$(dirname "$0")/.."
BIN="$(mktemp -d)/order"
go build -o "$BIN" ./cmd/order

# DATABASE_URL is the mandatory runtime (ADR 0055): the migrations create
# the schema and insert no rows, so Schemathesis still starts from an empty
# store and creates what it needs itself. EVENT_PUBLISHER stays at its
# "log" default and KAFKA_BROKERS stays unset, so no broker is dialled.
#
# The ONE feature env var set is PLANNED_CAPACITY_CONSUMER_GROUP (ADR
# 0031): it is the planned-capacity integration's on/off switch, and
# without it GET /planned-capacity is not registered at all, so the spec
# would be tested against a 404. The read model is the Postgres one and
# starts empty — exactly what the contract needs.
HTTP_ADDR="127.0.0.1:${PORT}" \
  PLANNED_CAPACITY_CONSUMER_GROUP="contract-test-planned-capacity" \
  PLANNED_CAPACITY_SITE_ID="SIM1" \
  "$BIN" &
SERVER_PID=$!
trap 'kill "$SERVER_PID" 2>/dev/null || true' EXIT

# Wait for the server to report healthy (up to ~10s).
for _ in $(seq 1 50); do
  if curl -sf "${BASE_URL}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done
curl -sf "${BASE_URL}/healthz" >/dev/null # fail loudly if it never came up

# receiveOrder is excluded: holding an order (releaseOnAllocation=false)
# together with allowPartialShipment=true is rejected with 422, a
# CONDITIONAL constraint between two independent boolean fields that
# OpenAPI 3.0.3 cannot express in a schema — Schemathesis will happily
# generate the schema-valid-but-contradictory combination. The
# conditional IS tested — by the BDD scenario "A held order must be
# ship-complete" (features/held_orders.feature) and the unit test for
# order.ValidateIntakeIntent (internal/domain/order/intake_intent_test.go)
# — this exclusion only stops Schemathesis generating the
# unexpressible-but-invalid combinations.
#
# The use_after_free CHECK (not an operation) is excluded: it assumes
# DELETE means the resource is gone, but DELETE /orders/{id} is a business
# cancellation (BR6) and the cancelled order deliberately remains
# readable — status Cancelled — for the rest of its life. That
# read-back-after-cancel behaviour IS tested, by the BDD scenario
# "A cancelled order reads back as Cancelled" (features/
# domain_events.feature). Every other check — including the whole
# stateful phase — still runs.
#
# The hooks file gives every request a fresh Idempotency-Key: with real
# Postgres the Idempotency-Key middleware is always on (ADR 0055), and
# Schemathesis has no per-request "fresh UUID" mechanism — without the
# hook its stateful phase would reuse one key with different bodies and
# rightly get 409 idempotency-key-reused (see scripts/contract_hooks.py).
#
# --generation-allow-x00 false: the schemas cannot say "no U+0000", and
# PostgreSQL text cannot hold one. Schemathesis would otherwise generate a
# NUL byte in a body/query string and the real Postgres adapters would
# reject it — an "API rejected schema-compliant request" failure only the
# real runtime can see (same flag as inventory-storage's contract job).
export SCHEMATHESIS_HOOKS="scripts/contract_hooks.py"
st run apis/openapi.yaml \
  --url "${BASE_URL}" \
  --max-examples "${MAX_EXAMPLES}" \
  --workers 4 \
  --generation-allow-x00 false \
  --exclude-operation-id receiveOrder \
  --exclude-checks use_after_free
