# Final Verification Report

**Status: NOT FULLY VERIFIED.** The Docker unit suite and two consecutive course
runs passed, and the Docker-backed quick-event sender now succeeds. However, the
latest Spark process has repeatedly failed to obtain Kafka partition positions.
Although Thrift `SELECT 1` is reachable, its global views are empty after restart,
so the requested Thrift/dashboard count check did not pass.

## Root-cause evidence

### Kafka storage and controller

- The original Kafka data directory and Compose mount did not match: Kafka wrote
  under `/tmp/kafka-logs`, while the named volume was mounted at
  `/var/lib/kafka/data`. Recreating the old container therefore discarded its
  writable-layer broker data. The old records from that layer were not
  recoverable.
- Compose now uses `/var/lib/kafka/data` for both `KAFKA_LOG_DIRS` and the
  existing `github-star-rush_kafka-data` volume. The volume was not removed or
  recreated. Its `meta.properties` retained cluster ID
  `5L6g3nShT-eMCtK--X86sw`.
- The current KRaft identity/listeners are consistent (`node.id=1`,
  `1@kafka:9093`, internal `kafka:29092`, external `localhost:9092`). Kafka is
  healthy, has restart count 0, and is not OOM-killed.
- Historical Kafka broker logs contain KRaft heartbeat request timeouts, but a
  final query found no controller/heartbeat timeout matches in the preceding
  10 minutes. This does not explain the separate Spark-to-Kafka offset timeout.

### Spark and Thrift

- Spark logs contain the concrete failure
  `Timeout of 60000ms expired before the position for partition github-stars-1
  could be determined`; another retry showed the same failure for
  `github-stars-0`.
- Spark wraps this in a `StreamingQueryException` / `STREAM_FAILED` while
  executing the `foreachBatch` callback. The container has restarted three
  times in the latest observed state. No `OffsetOutOfRange`, checkpoint
  mismatch, or OOM evidence was found. The lower-level reason Kafka partition
  position requests time out remains unproven.
- After restart, Thrift accepted `SELECT 1`, but
  `global_temp.bot_share` and `global_temp.event_mix` contained no rows and
  returned zero totals. The CSV output recorded the quick event, but that is not
  a substitute for the requested Thrift/dashboard verification.

### Event sender and Kafka checker

- The first `add_event.sh --quick` invocation sent
  `hand-20261220194625-ee1d1370` and then exited nonzero because
  `partitions_for_topic()` was called with an unsupported `timeout_ms`
  argument. That message was already in Kafka and was not rolled back.
- The helper now uses the supported `kafka-python 2.2.15` API. A second
  `add_event.sh --quick` exited successfully and sent
  `hand-20261220195214-19f42f1b`. It was read back from `github-stars`,
  partition 1, offset 473.
- `check_kafka.sh` and `export_kafka.sh` previously bootstrapped from
  `localhost:9092` while running inside the Kafka container. The consumer
  reported `Bootstrap broker localhost:9092 ... disconnected` and timed out.
  They now use the internal listener, `kafka:29092`; the requested
  `bash scripts/check_kafka.sh github-stars 1` then printed one record.

## Data preservation and loss

| Area | Finding |
|---|---|
| Old Kafka writable-layer records | Lost when the old Kafka container was recreated; no recovery source was found. |
| Named Kafka volume | Preserved; no volume removal, prune, or destructive reset was run. |
| `data/recorded` | 161 files remain, so no fallback re-recording was run. |
| Tracked files under `data/recorded`, `data/output`, `docs/evidence` | No tracked deletions were reported; `git restore` was not needed. |
| Protected archives | `checkpoints/archive-kafka-recreated-20261220` (3,816 files) and `data/output/archive-kafka-recreated-20261220` (7 files) remain untouched and ignored. |
| Current output | `bot_share.csv` contains the 19:52 window with one event; `event_mix.csv` was refreshed. Thrift views did not retain rows after the Spark restart. |

## Changes made

| Files | Purpose |
|---|---|
| `docker-compose.yml`, `.env`, `.env.example`, `start_all.sh`, `.gitignore`, `.dockerignore` | Correct Kafka KRaft/storage settings and health dependencies; keep data by default and require explicit confirmation for `--clean`; ignore protected archives. |
| `scripts/add_event.sh`, `scripts/add_event.ps1`, `scripts/hand_input.py`, `scripts/Dockerfile.tools` | Run event entry inside Docker, preserve schema validation/direct-to-Kafka behavior, and fix post-send topic counting. |
| `scripts/check_kafka.sh`, `scripts/export_kafka.sh`, `scripts/watch_tables.sh`, `scripts/expected_counts.py` | Use Docker-safe command paths and the internal Kafka listener where tools execute inside the broker container. |
| `spark/app/stream_job.py`, `spark/README.md`, `nifi/deploy_flow.py`, `nifi/flow-export/github_star_rush_flow.json`, `superset/create_dashboard.py`, `superset/entrypoint.sh`, `superset/superset_config.py` | Pipeline, flow, and dashboard integration updates. |
| `tests/Dockerfile.unit`, `tests/Dockerfile.course`, `tests/course/*.py`, `tests/run_all.sh`, and `tests/test_*.py` | Docker test setup, course health gates, repeatable event-time fixtures, and focused regression coverage. |
| `README.md`, `README_RUN.md`, `RUN_COMMANDS.md`, `docs/ARCHITECTURE.md`, `docs/TESTING.md`, `docs/evidence/final-check/REPORT.md`, `docs/evidence/final-check/TEST_REVIEW.md` | Document safe startup, Docker event entry, test workflow, and evidence-based status. |
| `.gitattributes`, `.github/*`, `requirements-test.txt`, `scripts/check_host_clean.sh`, `tests/TEST_GAP_REPORT.md`, `tests/cleanup_log.md`, `tests/cleanup_plan.md`, `tests/fixtures/filter_cases.json`, `data/recorded/github_events_20261220_*.json`, `docs/evidence/**` | Test/repository support, recorded responses, and generated verification evidence. |

## Verification results

| Suite/check | Result | Run |
|---|---|---|
| Docker unit suite | **PASS — 29 passed, 0 skipped** | Latest run, after the topic-count regression test was added |
| Docker course suite | **PASS — all 6 `[OK]`** | Consecutive run 1, after the event-time test fix |
| Docker course suite | **PASS — all 6 `[OK]`** | Consecutive run 2, immediately after run 1 without a reset |
| `bash scripts/add_event.sh --quick` | Partial: Kafka send succeeded, then the old post-send API call raised `TypeError` | Initial smoke attempt; event remains in Kafka |
| `bash scripts/add_event.sh --quick` | **PASS — exit 0**, one `WatchEvent` | After the API fix; key `hand-20261220195214-19f42f1b` |
| `bash scripts/check_kafka.sh github-stars 1` | **PASS — one record printed** | After switching the container-side bootstrap to `kafka:29092` |
| Exact event read | **PASS** — key/value matched at partition 1, offset 473 | Read-only Kafka consumer check |
| Thrift view count | **FAIL / incomplete** — `SELECT 1` worked, but the views returned zero/no rows after Spark restart | Latest event verification |
| Ten-minute Kafka controller-timeout check | **PASS at snapshot** — no matching messages found | Latest log query; Spark offset timeouts still occurred |

## Runtime and remaining decisions

- Latest `docker stats --no-stream` used about 3.2 GiB across the visible
  services: Kafka 384 MiB, Spark 1.05 GiB, NiFi 1.29 GiB, Kafka UI 310 MiB,
  Superset 148 MiB, plus small helper containers. Docker was assigned 5.68 GiB;
  an earlier observed peak was about 4.2 GiB. A 6 GiB Docker/WSL limit is a
  practical minimum; 8 GiB would provide safer headroom if available. No
  `.wslconfig` was edited.
- Kafka, NiFi, and Superset were healthy with restart count 0 and OOM false.
  Spark was Docker-healthy with OOM false but had restart count 3, and its
  streaming query was failing. A passing container healthcheck is therefore
  not sufficient evidence that the streaming views are populated.
- The one-shot `superset-setup` login `401` reported earlier remains
  unresolved; the Superset service itself was healthy.
- No decision to recreate the Kafka volume is currently required. Keep the
  existing volume and archives. The pipeline must remain marked **NOT FULLY
  VERIFIED** until Kafka offset retrieval is stable and the event is visible
  through the Thrift/dashboard view.
