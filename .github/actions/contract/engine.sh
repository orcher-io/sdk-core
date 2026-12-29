#!/usr/bin/env bash
# Runs the engine the contract action tests against, in Docker, with the
# Postgres it needs:
#
#   engine.sh start <image>   start Postgres and the engine, wait until healthy
#   engine.sh restart         restart the engine, wait until healthy
#   engine.sh logs            print the engine's log
#   engine.sh stop            remove both containers
#   engine.sh url             print the address the engine serves
#
# The engine runs on the host network with durable task failures on and short
# heartbeat timeouts, as verify/README.md asks, so the scenarios about dead
# workers time out a silent task in seconds.
#
# Its ports are fixed, for the restart scenario, and below 32768: Linux gives
# ports from 32768 up to outgoing connections, so a fixed port there can be
# held by one of the runner's own. Postgres gets a port Docker picks, which
# is never taken.
set -euo pipefail

ENGINE=orcher-contract-engine
DATABASE=orcher-contract-postgres
ENGINE_PORT=25051
ENGINE_HTTP_PORT=25080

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
    docker run -d --name "$DATABASE" -p "127.0.0.1::5432" \
      -e POSTGRES_USER=orcher -e POSTGRES_PASSWORD=orcher -e POSTGRES_DB=orcher \
      postgres:17-alpine >/dev/null
    for _ in $(seq 1 60); do
      docker exec "$DATABASE" pg_isready -U orcher >/dev/null 2>&1 && break
      sleep 1
    done
    database_port="$(docker port "$DATABASE" 5432/tcp | head -n 1 | sed 's/.*://')"
    docker run -d --name "$ENGINE" --network host \
      -e DATABASE_URL="postgresql://orcher:orcher@127.0.0.1:$database_port/orcher" \
      -e GRPC_BIND_ADDR="127.0.0.1:$ENGINE_PORT" \
      -e HTTP_BIND_ADDR="127.0.0.1:$ENGINE_HTTP_PORT" \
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
  url)
    echo "http://localhost:$ENGINE_PORT"
    ;;
  stop)
    docker rm -f "$ENGINE" "$DATABASE" >/dev/null 2>&1 || true
    ;;
  *)
    echo "usage: engine.sh start <image> | restart | logs | stop | url" >&2
    exit 2
    ;;
esac
