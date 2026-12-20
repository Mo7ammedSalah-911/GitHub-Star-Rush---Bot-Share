# Automated course tests

Run these tests inside the `tests-course` Docker service. The service uses the Compose network endpoints (`nifi`, `kafka`, `spark`, and `superset`), and records timestamped evidence under `docs/evidence/<test-name>/`. It gives each fixture run unique event IDs and current timestamps so tests can run alone or in sequence.

Build and run:

```bash
docker compose --profile test build tests-course
docker compose --profile test run --rm tests-course
```

Run a single test:

```bash
docker compose --profile test run --rm tests-course bash tests/course/run_all.sh --only N
```

The runner removes stale course-generated JSON files from `data/input` before each test by default; `--no-reset` preserves them. Kafka topics and Spark checkpoints remain live: tests use unique event IDs and starting offset snapshots to isolate their own records without discarding stream state.

## 1. Source test

- **Proves:** NiFi reads one saved file, splits exactly 23 events, and records provenance.
- **Command:** `docker compose --profile test run --rm tests-course bash tests/course/run_all.sh --only 1`
- **Expected output:** `[OK] fallback source emitted one file and SplitJson emitted 23 events`
- **Evidence:** `input.json`, source/split status JSON, source connection counts, provenance response.
- **Screenshot:** NiFi canvas queue counts between `1b. Read saved file (fallback)` and `2. Split events`.
- **Report paragraph:** “The source check submitted the 23-record fixture through NiFi's saved-file processor, confirmed that one FlowFile was read and 23 event FlowFiles were split, and saved the processor and provenance responses.”

## 2. Filter test

- **Proves:** NiFi routes sample relationships as 8 stars, 10 activities, 3 unmatched, and 2 duplicates; additional cases verify `MemberEvent`, empty repository, duplicate ID, and `[bot]`.
- **Command:** `docker compose --profile test run --rm tests-course bash tests/course/run_all.sh --only 2`
- **Expected output:** `[OK] sample routes 8 stars, 10 activities, 3 unmatched, and 2 duplicates; fixture cases match`
- **Evidence:** Sample kept/dropped topic messages and per-route counts for the edge cases.
- **Screenshot:** NiFi relationship counts on `4. Skip duplicate events` and `6. Filter events`.
- **Report paragraph:** “The filter test confirmed the fixture's 8 star, 10 activity, 3 unmatched, and 2 duplicate routes from its isolated Kafka records, and verified the expected destinations for six rule cases.”

## 3. Kafka test

- **Proves:** NiFi publishes the expected message counts and keys; Kafka event IDs match NiFi PutFile outputs.
- **Command:** `docker compose --profile test run --rm tests-course bash tests/course/run_all.sh --only 3`
- **Expected output:** `[OK] Kafka delivered 18 kept and 5 dropped messages with matching PutFile IDs`
- **Evidence:** Per-topic message JSON and per-partition end offsets.
- **Screenshot:** Kafka UI topics or console consumer output.
- **Report paragraph:** “The Kafka test observed 18 kept and 5 dropped messages, verified the schemas and privacy-safe keys, checked the 3/1 topic partitions, and matched Kafka IDs to NiFi's saved messages.”

## 4. End-to-end test

- **Proves:** Counts agree across Kafka, Thrift views, CSV snapshots, and the Spark console.
- **Command:** `docker compose --profile test run --rm tests-course bash tests/course/run_all.sh --only 4`
- **Expected output:** 18 kept, 5 dropped, 8 stars, 3 bots, 15 humans, 16.7% bot share; the latest-window leaderboard CSV matches the Spark `star_rush` view.
- **Evidence:** Before/after Thrift values and Spark console log.
- **Screenshot:** Spark console report and `SUPERSET_URL/superset/dashboard/github-star-rush/`.
- **Report paragraph:** “The end-to-end test calculated its expected values from the fixture, then checked the per-run deltas in Thrift views, CSV snapshots, Kafka counts, and the Spark report.”

## 5. Restart test

- **Proves:** Spark restarts with its existing checkpoint; restarting NiFi clears its in-memory duplicate cache and allows the same IDs to be published again.
- **Command:** `docker compose --profile test run --rm tests-course bash tests/course/run_all.sh --only 5`
- **Expected output:** `[OK] Spark resumed checkpoints; NiFi restart produced the expected repeated IDs`
- **Evidence:** Checkpoint offset snapshots, topic counts, repeated IDs, and explanation.
- **Screenshot:** Spark checkpoint state and the NiFi/Spark containers after restart.
- **Report paragraph:** “The restart test verified that Spark did not republish checkpointed input, then restarted NiFi and confirmed that its in-memory duplicate cache reset caused the same event IDs to be emitted again (at-least-once delivery).”

## 6. Back-pressure test

- **Proves:** A five-FlowFile back-pressure threshold pauses upstream production while the Kafka publisher is stopped; resuming drains all events without loss.
- **Command:** `docker compose --profile test run --rm tests-course bash tests/course/run_all.sh --only 6`
- **Expected output:** `[OK] back-pressure held at five FlowFiles, drained, and all 18 kept events arrived`
- **Evidence:** Threshold, stopped processor, queued/back-pressured, drained, and restored status.
- **Screenshot:** Red/full connection at the threshold, upstream pause, and queue drain.
- **Report paragraph:** “The back-pressure test stopped the Kafka publisher to update its NiFi connection, set the threshold to five before submitting the fixture, observed the soft threshold and upstream pause, then restarted publishing and verified all 18 kept events arrived; the original threshold was restored in `finally`.”
