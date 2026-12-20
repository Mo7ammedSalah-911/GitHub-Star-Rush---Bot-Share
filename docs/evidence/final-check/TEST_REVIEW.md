# Test Review

**Verdict: NOT FULLY VERIFIED.** The Docker unit suite passed and two
consecutive full course runs passed all six checks. The latest quick-send flow
also succeeds and its event can be read from Kafka. However, Spark's streaming
query has continued to fail on Kafka partition-position timeouts, and its
Thrift views were empty after restart.

## Results

| Test/check | Result | Evidence |
|---|---|---|
| Docker unit suite | **PASS** | Latest run: 29 passed, 0 skipped; includes the `topic_message_count()` API regression test. |
| Course suite run 1 | **PASS** | All six course tests reported `[OK]` after the event-time fixture fix. |
| Course suite run 2 | **PASS** | All six reported `[OK]` immediately after run 1, without a topic/checkpoint reset. |
| Quick event, initial attempt | Partial | `hand-20261220194625-ee1d1370` was published, then the old unsupported `timeout_ms` argument caused a `TypeError`. |
| Quick event, fixed script | **PASS** | `add_event.sh --quick` exited 0 and reported one `WatchEvent`, key `hand-20261220195214-19f42f1b`. |
| Kafka record readback | **PASS** | Exact event value read from `github-stars`, partition 1, offset 473. |
| `check_kafka.sh github-stars 1` | **PASS** | After correcting the internal bootstrap address, the script printed one record and the topic offsets. |
| Thrift `SELECT 1` | **PASS** | Connected through the configured `auth=noSasl` URI. |
| Thrift event/view totals | **FAIL / incomplete** | `global_temp.bot_share` and `global_temp.event_mix` had no rows and returned zero after Spark restarted. |
| Kafka controller timeout check | **PASS at snapshot** | No matching controller/heartbeat timeouts in the preceding 10 minutes. |
| Spark stream stability | **FAIL** | Logs show 60-second Kafka partition-position timeouts followed by `StreamingQueryException` / `STREAM_FAILED`; Spark restart count reached 3. |

## Review notes

- The earlier full-suite test 4 failure was addressed by keeping synthetic
  fixture events inside fresh event-time windows; its count assertions were
  not weakened. The course suite's finalizer checks Kafka topics, NiFi, and
  Thrift `SELECT 1` after each course test.
- The two consecutive course passes predate the final manual event smoke test.
  The latest 29-test unit run includes the post-send Kafka API fix. The
  course suite was not rerun after this small sender/checker change.
- Kafka offset tables and the exact message readback confirm that the manual
  event reached Kafka. The output CSV also recorded its 19:52 window, but the
  current Thrift views did not expose it after restart; do not treat the CSV
  result as satisfying the view-count requirement.
- The concrete Spark failure is a Kafka consumer timeout while determining
  the position of `github-stars-0` or `github-stars-1`. There was no
  `OffsetOutOfRange`, checkpoint-metadata mismatch, or OOM evidence in the
  inspected logs. The underlying trigger for those broker/client timeouts has
  not been proven.
- The exact `check_kafka.sh` smoke check initially timed out because it
  bootstrapped from `localhost:9092` inside the Kafka container. It passes
  after using the internal `kafka:29092` listener.
- Keep the overall verdict **NOT FULLY VERIFIED** until the streaming queries
  stay alive, views repopulate after restart, and a new event's Thrift or
  dashboard count is confirmed. The Superset setup `401` also remains open.
