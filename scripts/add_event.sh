#!/usr/bin/env bash
set -u

export MSYS_NO_PATHCONV=1
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT" || exit 1

if ! command -v docker >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
  echo "Docker is not running. Start Docker Desktop, then start the project stack."
  exit 1
fi

check_healthy() {
  local container="$1"
  local running health
  running=$(docker inspect --format '{{.State.Running}}' "$container" 2>/dev/null) || {
    echo "The project stack is not up: container '$container' is missing."
    return 1
  }
  health=$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}missing{{end}}' "$container" 2>/dev/null)
  if [[ "$running" != "true" || "$health" != "healthy" ]]; then
    echo "The project stack is not ready: '$container' is running=$running, health=$health."
    return 1
  fi
}

for container in kafka gsr-kafka-init nifi spark; do
  check_healthy "$container" || {
    echo "Start the stack with: bash start_all.sh --keep"
    exit 1
  }
done

if ! docker compose --profile tools build tools; then
  echo "Could not build the Docker event-entry tool."
  exit 1
fi

exec docker compose --profile tools run --rm tools python '/opt/scripts/hand_input.py' "$@"
