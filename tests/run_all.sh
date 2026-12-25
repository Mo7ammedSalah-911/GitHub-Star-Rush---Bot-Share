#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

docker context show

export KAFKA_HOST_PORT=19092
export KAFKA_UI_HOST_PORT=18081
export NIFI_HOST_PORT=18080
export SPARK_UI_HOST_PORT=14040
export THRIFT_HOST_PORT=11000
export SUPERSET_HOST_PORT=18088

compose=(
  docker compose
  --file docker-compose.yml
  --file docker-compose.test.yml
  --project-name github-star-rush-tests
  --profile test
)

"${compose[@]}" build tests-unit
"${compose[@]}" run --rm tests-unit
"${BASH:-bash}" tests/course/run_isolated.sh
