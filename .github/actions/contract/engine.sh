#!/usr/bin/env bash
# Runs the engine the contract action tests against, in Docker, with the
# Postgres it needs:
#
#   engine.sh start <image>   start Postgres and the engine, wait until healthy
#   engine.sh restart         restart the engine, wait until healthy
#   engine.sh logs            print the engine's log
#   engine.sh stop            remove both containers
#
# The engine listens on localhost:50051 (host network) with durable task
# failures on and short heartbeat timeouts, as verify/README.md asks, so the
# scenarios about dead workers time out a silent task in seconds.
set -euo pipefail

ENGINE=orcher-contract-engine
DATABASE=orcher-contract-postgres
# Not 5432, which the calling job may use for a database of its own.
DATABASE_PORT=55432

wait_healthy() {
  for _ in $(seq 1 90); do
    if docker exec "$ENGINE" orcher-entrypoint healthcheck >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  docker logs "$ENGINE" 2>&1 | tail -60 >&2
  echo "::error::the engine did not become healthy" >&2
  return 1
}

case "${1:-}" in
  start)
    image="${2:?engine.sh start <image>}"
    docker run -d --name "$DATABASE" -p "$DATABASE_PORT:5432" \
      -e POSTGRES_USER=orcher -e POSTGRES_PASSWORD=orcher -e POSTGRES_DB=orcher \
      postgres:17-alpine >/dev/null
    for _ in $(seq 1 60); do
      docker exec "$DATABASE" pg_isready -U orcher >/dev/null 2>&1 && break
      sleep 1
    done
    docker run -d --name "$ENGINE" --network host \
      -e DATABASE_URL="postgresql://orcher:orcher@localhost:$DATABASE_PORT/orcher" \
      -e ORCHER_INSECURE=true \
      -e ORCHER_ALLOWED_HOSTS=localhost,127.0.0.1 \
      -e ORCHER_DURABLE_TASK_FAILURE=true \
      -e ORCHER_DEFAULT_HEARTBEAT_TIMEOUT_SECS=3 \
      -e ORCHER_TIMEOUT_WATCHER_POLL_INTERVAL_SECS=1 \
      -e ORCHER_TIMEOUT_WATCHER_GRACE_SECS=1 \
      "$image" >/dev/null
    wait_healthy
    ;;
  restart)
    docker restart "$ENGINE" >/dev/null
    wait_healthy
    ;;
  logs)
    docker logs "$ENGINE" 2>&1 || true
    ;;
  stop)
    docker rm -f "$ENGINE" "$DATABASE" >/dev/null 2>&1 || true
    ;;
  *)
    echo "usage: engine.sh start <image> | restart | logs | stop" >&2
    exit 2
    ;;
esac
