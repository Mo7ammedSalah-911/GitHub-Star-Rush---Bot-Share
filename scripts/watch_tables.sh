#!/usr/bin/env bash
# Watch the live Spark console report in a second terminal.
docker compose logs -f --tail=0 spark
