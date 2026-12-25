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

# NiFi reads files from /data/input and deletes them, and writes into
# /data/recorded and /data/nifi_out/*, all as the container's nifi user. On Linux,
# a missing bind-mount folder is created by Docker as root:root, and GetFile then
# halts with "Directory '/data/input' does not have sufficient permissions". Create
# the folders first and make them writable, the way start_all.sh does for the main
# stack.
mkdir -p .test-data/input .test-data/recorded .test-data/nifi_out/kept \
  .test-data/nifi_out/dropped .test-data/checkpoints .test-data/output \
  .test-data/flow-export
chmod 777 .test-data .test-data/input .test-data/recorded .test-data/nifi_out/kept \
  .test-data/nifi_out/dropped .test-data/checkpoints .test-data/output \
  .test-data/flow-export 2>/dev/null ||
  echo "Could not update .test-data folder permissions; if it was created by Docker as root, remove it and rerun."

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
