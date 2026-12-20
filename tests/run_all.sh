#!/usr/bin/env bash
set -euo pipefail
export MSYS_NO_PATHCONV=1

docker compose --profile test build tests-unit tests-course
docker compose --profile test run --rm tests-unit
docker compose --profile test run --rm tests-course
