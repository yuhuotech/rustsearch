#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd -P)"
COMPAT_DIR="$ROOT_DIR/tests/es_compat"
CLIENTS_DIR="$COMPAT_DIR/clients"

RS_BIN="${RS_BIN:-$ROOT_DIR/target/release/rustsearch}"
if [ ! -x "$RS_BIN" ]; then
  echo "==> Building rustsearch release binary..."
  (cd "$ROOT_DIR" && cargo build --release --bin rustsearch)
fi

pick_free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()'
}

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/rs_es_compat.XXXXXX")"
OPEN_PORT="${RS_OPEN_PORT:-$(pick_free_port)}"
OPEN_TP_PORT="${RS_OPEN_TP_PORT:-$(pick_free_port)}"
SEC_PORT="${RS_SEC_PORT:-$(pick_free_port)}"
SEC_TP_PORT="${RS_SEC_TP_PORT:-$(pick_free_port)}"

OPEN_PID=""
SEC_PID=""

cleanup() {
  [ -n "$OPEN_PID" ] && kill "$OPEN_PID" 2>/dev/null || true
  [ -n "$SEC_PID" ] && kill "$SEC_PID" 2>/dev/null || true
  wait "$OPEN_PID" 2>/dev/null || true
  wait "$SEC_PID" 2>/dev/null || true
  rm -rf "$WORK_DIR"
}
trap cleanup EXIT

wait_ready() {
  local url="$1"
  local log_file="$2"
  local auth="${3:-}"
  for _ in $(seq 1 60); do
    if [ -n "$auth" ]; then
      if curl -sf -H "Authorization: $auth" "$url/_ping" >/dev/null 2>&1; then
        return 0
      fi
    else
      if curl -sf "$url/_ping" >/dev/null 2>&1; then
        return 0
      fi
    fi
    sleep 0.25
  done
  echo "[ERROR] RustSearch did not become ready at $url"
  echo "--- server log ($log_file) ---"
  cat "$log_file" 2>/dev/null || true
  return 1
}

echo "========================================================================"
echo "  1. Starting RustSearch (Open + Cold-Tier) on 127.0.0.1:$OPEN_PORT"
echo "========================================================================"
"$RS_BIN" \
  --node-id 1 --node-name compat-open \
  --host 0.0.0.0 --port "$OPEN_PORT" --transport-port "$OPEN_TP_PORT" \
  --data-dir "$WORK_DIR/open-data" \
  --cold-store "fs://$WORK_DIR/cold-store" \
  >"$WORK_DIR/open.log" 2>&1 &
OPEN_PID=$!
wait_ready "http://127.0.0.1:$OPEN_PORT" "$WORK_DIR/open.log"

export RS_TEST_URL="http://127.0.0.1:$OPEN_PORT"
export RS_TEST_AUTH=""
export RS_SNAP_DIR="$WORK_DIR/snaps-open"
export RS_COLD_ENABLED=1

echo "==> [Suite 0/8] Full ES 8.x Protocol Matrix (All 140 Routes + Cold Tier)"
python3 "$COMPAT_DIR/test_es8_compat.py"

echo "==> [Suite 1/8] Python Official elasticsearch 8.x Client"
PY_VENV="$CLIENTS_DIR/python/.venv"
if [ ! -x "$PY_VENV/bin/python" ]; then
  python3 -m venv "$PY_VENV"
  "$PY_VENV/bin/pip" install -q -r "$CLIENTS_DIR/python/requirements.txt"
fi
"$PY_VENV/bin/python" "$CLIENTS_DIR/python/test_client.py"

echo "==> [Suite 2/8] Node.js Official @elastic/elasticsearch 8.x Client"
if [ ! -d "$CLIENTS_DIR/nodejs/node_modules/@elastic/elasticsearch" ]; then
  (cd "$CLIENTS_DIR/nodejs" && npm install --no-audit --no-fund --silent)
fi
node "$CLIENTS_DIR/nodejs/test_client.mjs"

echo "==> [Suite 3/8] Go Official go-elasticsearch/v8 (Standard + Typed) Client"
(cd "$CLIENTS_DIR/golang" && go mod tidy && go run .)

echo "==> [Suite 4/8] Java Official elasticsearch-java 8.x Strongly-Typed Client"
(cd "$CLIENTS_DIR/java" && mvn -q compile exec:java)

echo "==> [Suite 5/8] Rust Official elasticsearch 8.x Client"
(cd "$CLIENTS_DIR/rust" && cargo run --quiet)

echo "==> [Suite 6/8] Native C & C++17 (libcurl) Clients"
mkdir -p "$CLIENTS_DIR/cpp/build"
cc -O2 -Wall -Wextra "$CLIENTS_DIR/cpp/c_client.c" -lcurl -o "$CLIENTS_DIR/cpp/build/c_client"
c++ -std=c++17 -O2 -Wall -Wextra "$CLIENTS_DIR/cpp/cpp_client.cpp" -lcurl -o "$CLIENTS_DIR/cpp/build/cpp_client"
"$CLIENTS_DIR/cpp/build/c_client"
"$CLIENTS_DIR/cpp/build/cpp_client"

echo "==> [Suite 7/8] PHP Official elasticsearch/elasticsearch 8.x Client"
if command -v php >/dev/null 2>&1 && command -v composer >/dev/null 2>&1; then
  if [ ! -d "$CLIENTS_DIR/php/vendor" ]; then
    (cd "$CLIENTS_DIR/php" && composer install --no-interaction --quiet)
  fi
  php "$CLIENTS_DIR/php/test_client.php"
elif command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  if [ ! -d "$CLIENTS_DIR/php/vendor" ]; then
    docker run --rm -v "$CLIENTS_DIR/php:/app" -w /app composer:2 install --no-interaction --ignore-platform-reqs --quiet
  fi
  docker run --rm \
    --add-host=host.docker.internal:host-gateway \
    -v "$CLIENTS_DIR/php:/app" -w /app \
    -e "RS_TEST_URL=http://host.docker.internal:$OPEN_PORT" \
    -e "RS_TEST_AUTH=" \
    php:8.3-cli php /app/test_client.php
else
  echo "[ERROR] Neither local php/composer nor running Docker available for PHP SDK test."
  exit 1
fi

echo "========================================================================"
echo "  2. Starting RustSearch (RBAC Security + DLS/FLS) on 127.0.0.1:$SEC_PORT"
echo "========================================================================"
"$RS_BIN" \
  --node-id 2 --node-name compat-secure \
  --host 127.0.0.1 --port "$SEC_PORT" --transport-port "$SEC_TP_PORT" \
  --data-dir "$WORK_DIR/sec-data" \
  --security-enabled --bootstrap-password "CompatAdminPass!2026" \
  >"$WORK_DIR/sec.log" 2>&1 &
SEC_PID=$!

ADMIN_AUTH="Basic $(printf 'elastic:CompatAdminPass!2026' | base64)"
wait_ready "http://127.0.0.1:$SEC_PORT" "$WORK_DIR/sec.log" "$ADMIN_AUTH"

export RS_TEST_URL="http://127.0.0.1:$SEC_PORT"
export RS_TEST_AUTH="$ADMIN_AUTH"
export RS_SNAP_DIR="$WORK_DIR/snaps-sec"
export RS_COLD_ENABLED=0

echo "==> [Suite 8/8] Authenticated Full Protocol Matrix (RBAC + API Key + DLS/FLS + Audit)"
python3 "$COMPAT_DIR/test_es8_compat.py"
echo "==> [Auth Cross-Check] Python + Node.js + Go Official Clients under Basic Auth"
"$PY_VENV/bin/python" "$CLIENTS_DIR/python/test_client.py"
node "$CLIENTS_DIR/nodejs/test_client.mjs"
(cd "$CLIENTS_DIR/golang" && go run .)

echo "========================================================================"
echo "  ALL 7 LANGUAGE CLIENTS + FULL ES 8.x PROTOCOL MATRIX PASSED!"
echo "========================================================================"
