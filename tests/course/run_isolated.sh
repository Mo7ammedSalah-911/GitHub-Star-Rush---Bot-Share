#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"

export KAFKA_HOST_PORT=19092
export KAFKA_UI_HOST_PORT=18081
export NIFI_HOST_PORT=18080
export SPARK_UI_HOST_PORT=14040
export THRIFT_HOST_PORT=11000
export SUPERSET_HOST_PORT=18088

if [[ $# -eq 0 ]]; then
  set -- bash /opt/repo/tests/course/run_all.sh
elif [[ "$1" == "--only" || "$1" == "--no-reset" ]]; then
  set -- bash /opt/repo/tests/course/run_all.sh "$@"
fi

compose=(
  docker compose
  --file docker-compose.yml \
  --file docker-compose.test.yml \
  --project-name github-star-rush-tests \
  --profile test
)

"${compose[@]}" build tests-course

ready=1
for service in kafka kafka-init nifi spark nifi-deployer; do
  container=$("${compose[@]}" ps --all --quiet "$service")
  container=${container//$'\r'/}
  if [[ -z "$container" ]] ||
    [[ "$(docker inspect --format '{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$container")" != "running|healthy" ]]; then
    ready=0
    break
  fi
done
if [[ "$ready" -eq 0 ]]; then
  "${compose[@]}" up --detach --wait kafka nifi spark nifi-deployer
fi

"${compose[@]}" run --no-deps --rm tests-course "$@"
