#!/usr/bin/env bash
# Watch the live Spark console report in a second terminal.
export MSYS_NO_PATHCONV=1
docker compose logs -f --tail=0 spark
