#!/bin/sh
# reset.sh - wipes EVERYTHING (containers, volumes, checkpoints) for a clean start.
set -e

# Git Bash / MSYS on Windows rewrites paths like /c into C:\ . Turn that off.
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

docker compose down -v

# Delete the generated files (keep .gitkeep). We use a container because on Linux
# these files can belong to root.
docker run --rm \
  -v "$(pwd)/checkpoints:/work/checkpoints" \
  -v "$(pwd)/data/output:/work/output" \
  -v "$(pwd)/data/input:/work/input" \
  -v "$(pwd)/data/nifi_out:/work/nifi_out" \
  -v "$(pwd)/data/kafka_out:/work/kafka_out" \
  alpine sh -c "find /work/checkpoints /work/output /work/input /work/nifi_out /work/kafka_out -mindepth 1 ! -name .gitkeep -delete"

echo "Clean. Start again with:  docker compose up -d --build"