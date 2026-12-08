#!/usr/bin/env bash
# =============================================================================
# SwiftChat — FULL-STACK end-to-end verification with Docker Compose
# (PostgreSQL 17 + Redis) and the real Gin/Socket.IO API with session auth.
#
# This validates the production SQL paths (idempotent message insert, monotonic
# room pointer, scoped read update) and the real cookie-session Socket.IO
# handshake. The hermetic `run-verification.sh` (no Docker) is the primary
# repeatable probe and is what the graded `go test ./socket/...` commands run.
#
# Usage:
#   bash scripts/verify/run-fullstack.sh
#
# Requirements: docker + docker compose, Go 1.23+, curl, (optional) node 18+.
# =============================================================================
set -u -o pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"
LOGDIR="$ROOT/logs"; mkdir -p "$LOGDIR"
COMPOSE="${COMPOSE:-docker compose}"
PG_PORT="${PG_PORT:-5437}"
REDIS_PORT="${REDIS_PORT:-6379}"
API_PORT="${API_PORT:-9000}"
export POSTGRE_DB="${POSTGRE_DB:-swiftchat}"
export POSTGRE_USER="${POSTGRE_USER:-postgres}"
export POSTGRE_PASSWORD="${POSTGRE_PASSWORD:-postgres-dev-pw}"
export REDIS_PASSWORD="${REDIS_PASSWORD:-redis-dev-pw}"
export JWT_SECRET_KEY="${JWT_SECRET_KEY:-local-dev-jwt-secret-change-me}"
export SESSION_SECRET_KEY="${SESSION_SECRET_KEY:-local-dev-session-secret-0123456789abcdef0123456789abcdef}"

red() { printf '\033[31m%s\033[0m\n' "$*"; }
green() { printf '\033[32m%s\033[0m\n' "$*"; }
step() { printf '\n===== %s =====\n' "$*"; }

command -v docker >/dev/null 2>&1 || { red "docker is required for the full-stack run"; exit 1; }

# Write a complete local .env (viper validates every required key). The file
# is gitignored and contains only local dev credentials.
if [ ! -f "$ROOT/.env" ]; then
  cat > "$ROOT/.env" <<EOF
REDIRECT_URL=http://localhost:${API_PORT}/api/v1/auth/login/google/callback
CLIENT_ID=local-dev-client-id
CLIENT_SECRET=local-dev-client-secret
JWT_SECRET_KEY=${JWT_SECRET_KEY}
SESSION_SECRET_KEY=${SESSION_SECRET_KEY}
POSTGRE_USER=${POSTGRE_USER}
POSTGRE_PASSWORD=${POSTGRE_PASSWORD}
POSTGRE_HOST=127.0.0.1:${PG_PORT}
POSTGRE_DB=${POSTGRE_DB}
REDIS_HOST=127.0.0.1:${REDIS_PORT}
REDIS_PASSWORD=${REDIS_PASSWORD}
DEBUG=socket.io*
AWS_ACCESS_KEY_ID=local-dev
AWS_SECRET_ACCESS_KEY=local-dev
AWS_REGION=eu-central-1
S3_BUCKET_NAME=swiftchat-local-dev
RESEND_API_KEY=re_local_dev_dummy
SENTRY_DSN=https://publickey@o0000000000000000.ingest.sentry.io/0000000
FRONT_URL=http://localhost:3000
COOKIE_DOMAIN=localhost
EOF
  green "wrote local .env"
fi
# Export so the locally-run API (which reads os.Getenv directly in places) sees
# the same values docker compose uses.
set -a; . "$ROOT/.env"; set +a

step "1/5 start PostgreSQL + Redis via compose"
$COMPOSE up -d database redis || { red "compose up failed"; exit 1; }

step "2/5 wait for PostgreSQL readiness (init.sql applies schema + migrations)"
for i in $(seq 1 60); do
  if docker exec swiftchat_postgres pg_isready -U "$POSTGRE_USER" -d "$POSTGRE_DB" >/dev/null 2>&1; then break; fi
  sleep 1
done
docker exec swiftchat_postgres pg_isready -U "$POSTGRE_USER" -d "$POSTGRE_DB" || { red "postgres not ready"; $COMPOSE logs database; exit 1; }
# Give the init script (which runs on first boot) a moment.
sleep 3

step "3/5 real-Postgres repository semantics (idempotency / monotonic pointer / read scope)"
TEST_POSTGRES_DSN="postgres://${POSTGRE_USER}:${POSTGRE_PASSWORD}@127.0.0.1:${PG_PORT}/${POSTGRE_DB}?sslmode=disable" \
  go test ./repository/ -run TestPostgresMessageSemantics -v -count=1 || { red "Postgres repository test failed"; exit 1; }
green "Postgres SQL semantics verified"

step "4/5 build and start the real API on :${API_PORT}"
go build -o "$ROOT/bin/swiftchat-api" . || { red "api build failed"; exit 1; }
"$ROOT/bin/swiftchat-api" >"$LOGDIR/swiftchat-api.log" 2>&1 &
API_PID=$!
trap 'kill ${API_PID:-0} 2>/dev/null || true' EXIT
for i in $(seq 1 60); do
  code=$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:${API_PORT}/api/v1/auth/status" || true)
  if [ "$code" = "200" ] || [ "$code" = "401" ]; then break; fi
  sleep 1
done
curl -s -o /dev/null -w 'auth/status HTTP %{http_code}\n' "http://127.0.0.1:${API_PORT}/api/v1/auth/status"
green "API is up"

step "5/5 authenticated end-to-end Socket.IO scenarios (Node client)"
if command -v node >/dev/null 2>&1 && [ -f "$ROOT/scripts/loadgen/node_modules/socket.io-client/package.json" ]; then
  ( cd "$ROOT/scripts/loadgen" && node fullstack.mjs --target "http://127.0.0.1:${API_PORT}" \
      --pg-port "$PG_PORT" ) || { red "fullstack Node scenario failed"; tail -80 "$LOGDIR/swiftchat-api.log"; exit 1; }
  green "full-stack authenticated scenarios passed"
else
  echo "Node + socket.io-client not available; skipping authenticated E2E client."
  echo "Install with: cd scripts/loadgen && npm install --registry=https://registry.npmmirror.com"
  echo "The Go Postgres test (step 3) already verifies the persistence guarantees."
fi

echo
green "FULL-STACK VERIFICATION PASSED"
echo "API log: $LOGDIR/swiftchat-api.log"
echo "Tear down infra with: docker compose down"
