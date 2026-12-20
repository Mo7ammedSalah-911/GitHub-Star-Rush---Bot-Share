# Docker test suite

The host needs Docker Compose and Bash only. Test dependencies, Python, PySpark, and Java are provided by the test images.

## Run the stack and test suites

```bash
# Start the stack while preserving existing data and wait for healthy services
bash start_all.sh --keep --no-logs

# Build both test images
docker compose --profile test build tests-unit tests-course

# Run all non-course tests, including Spark edge/window and Thrift tests
docker compose --profile test run --rm tests-unit

# Run all six automated course tests
docker compose --profile test run --rm tests-course

# Run one course test by number
docker compose --profile test run --rm tests-course bash tests/course/run_all.sh --only 5

# Run the Docker-only unit + course sequence
bash tests/run_all.sh

# Test the Docker-backed manual event launcher
bash scripts/add_event.sh --quick
```

`.env.example` contains non-secret demo settings. `start_all.sh` creates `.env` from it when needed. Startup preserves existing state by default; `--clean` is destructive, lists its targets, and requires typing `YES`. For exact fixture testing, keep `LIVE_SOURCE=off`; the supplied example uses this mode.

Each course test has an automatic final health gate. Before its pytest process exits (and before
`run_all.sh` starts the next test), it waits for Kafka topics, NiFi, and Spark Thrift `SELECT 1`.

## Expected fixture values

The 23-record `tests/fixtures/sample_events.json` yields:

| Read | Kept | Dropped | Duplicates | Not relevant | Stars | Bots | Humans | Bot share |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 23 | 18 | 5 | 2 | 3 | 8 | 3 | 15 | 16.7% |

Expected counts are computed by `scripts/expected_counts.py`, not hard-coded as the only oracle. Test inputs receive unique IDs and current timestamps so repeated runs do not collide with NiFi's duplicate cache or Spark's watermark.

## Course test evidence

Each course test saves timestamped API responses, topic messages, counts, or logs under `docs/evidence/<test-name>/`. The tests print the relevant screenshot target:

| Test | Automated proof | Screenshot still needed |
|---|---|---|
| Source | One saved file was read, 23 FlowFiles were split, provenance was recorded | NiFi canvas queues and provenance |
| Filter | 8 stars, 10 activities, 3 unmatched, 2 duplicates; known edge records route correctly | NiFi relationship counters |
| Kafka | 18 kept and 5 dropped messages, exact message keys, matching PutFile IDs, partition offsets | Kafka UI/consumer output |
| End-to-end | Kafka counts, Thrift views, CSV snapshots, and Spark console agree | Spark report and Superset dashboard |
| Restart | Spark resumes from checkpoint; NiFi restart repeats IDs after clearing its in-memory dedupe cache | Checkpoint offsets and NiFi/Spark restart |
| Back-pressure | Queue reaches five, upstream pauses, then messages drain without loss; threshold restored | Red queue and drained state in NiFi |

## Manual fallback source

```bash
docker compose exec nifi sh -c 'ls -l /data/recorded'
docker compose --profile test run --rm tests-course python /opt/repo/scripts/expected_counts.py /opt/repo/tests/fixtures/sample_events.json
```

To use live GitHub events, change `LIVE_SOURCE=on` in the local `.env` and restart the stack. Do not put credentials in `.env.example`.
