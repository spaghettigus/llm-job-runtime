#!/usr/bin/env bash
set -euo pipefail

# Runs a command with DATABASE_URL pointing at a fresh PostgreSQL database.
# If DATABASE_URL is already set (for example in CI), runs the command as-is.
# Otherwise starts a disposable local PostgreSQL instance using PG_BIN or PATH.

if [ -n "${DATABASE_URL:-}" ]; then
  exec "$@"
fi

if [ -n "${PG_BIN:-}" ]; then
  export PATH="${PG_BIN}:${PATH}"
fi

for cmd in initdb pg_ctl createdb pg_isready python3; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "missing required binary '$cmd': set DATABASE_URL, set PG_BIN, or put PostgreSQL and python3 on PATH" >&2
    exit 1
  fi
done

pgdata="$(mktemp -d "${TMPDIR:-/tmp}/llm-job-runtime-pg.XXXXXX")"
port="$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"

cleanup() {
  pg_ctl -D "$pgdata" -m immediate stop >/dev/null 2>&1 || true
  rm -rf "$pgdata"
}
trap cleanup EXIT

initdb -D "$pgdata" -U postgres --auth=trust -E UTF8 --locale=C >/dev/null 2>&1
if ! pg_ctl -D "$pgdata" -l "$pgdata/postgres.log" \
  -o "-p ${port} -k ${pgdata} -c listen_addresses=127.0.0.1 -c max_connections=200" \
  start >/dev/null; then
  cat "$pgdata/postgres.log" >&2 || true
  exit 1
fi

ready=0
for _ in $(seq 1 50); do
  if pg_isready -h 127.0.0.1 -p "$port" -U postgres >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.1
done
if [ "$ready" -ne 1 ]; then
  echo "PostgreSQL did not become ready on port ${port}" >&2
  cat "$pgdata/postgres.log" >&2 || true
  exit 1
fi

createdb -h 127.0.0.1 -p "$port" -U postgres llm_job_runtime
export DATABASE_URL="postgres://postgres@127.0.0.1:${port}/llm_job_runtime"

"$@"
