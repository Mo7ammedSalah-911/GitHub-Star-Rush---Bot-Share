from collections import Counter
import os

from common import (
    ROOT,
    ensure_fallback_mode,
    kafka_count,
    kafka_partition_offsets,
    restart_container,
    save_evidence,
    send_fixture,
    wait_for_nifi,
    wait_for_spark,
    wait_for_fixture_counts,
    wait_until,
    print_ok,
)


def checkpoint_offsets():
    root = ROOT / "checkpoints"
    result = {}
    for path in root.rglob("offsets/*"):
        if path.is_file():
            result[str(path.relative_to(root))] = path.read_text(encoding="utf-8", errors="replace")
    return result


def test_spark_checkpoint_and_nifi_restart_delivery():
    kept_topic = os.getenv("KAFKA_TOPIC", "github-stars")
    dropped_topic = os.getenv("KAFKA_DROPPED_TOPIC", "github-dropped")
    wait_for_nifi()
    wait_for_spark()
    ensure_fallback_mode()
    prefix, before, _, events = send_fixture("restart")
    original_messages = wait_for_fixture_counts(before, prefix, 18, 5)
    offsets_before = checkpoint_offsets()
    kept_before_restart = kafka_count(kept_topic)
    dropped_before_restart = kafka_count(dropped_topic)

    restart_container("spark")
    wait_for_spark()
    wait_until(
        "Spark checkpoint recovery",
        lambda: kafka_count(kept_topic) == kept_before_restart
        and kafka_count(dropped_topic) == dropped_before_restart
        and bool(checkpoint_offsets()),
        timeout=180,
    )
    offsets_after_spark = checkpoint_offsets()

    restart_container("nifi")
    wait_for_nifi()
    ensure_fallback_mode()
    repeated_before = {
        "kept": kafka_count(kept_topic),
        "dropped": kafka_count(dropped_topic),
        "kept_offsets": kafka_partition_offsets(kept_topic),
        "dropped_offsets": kafka_partition_offsets(dropped_topic),
        "source_out": 0,
        "split_out": 0,
    }
    from common import write_input_events
    write_input_events(events, prefix + "-repeat")
    repeated_messages = wait_for_fixture_counts(repeated_before, prefix, 18, 5)

    selected = original_messages["kept"] + repeated_messages["kept"]
    repetitions = Counter(message["event_id"] for message in selected)
    assert len(selected) == 36
    assert len(repetitions) == 18
    assert set(repetitions.values()) == {2}
    assert offsets_before
    assert offsets_after_spark
    explanation = (
        f"Kafka kept count before Spark restart: {kept_before_restart}; after Spark restart: "
        f"{kept_before_restart}. NiFi restart caused {len(selected)} kept messages for "
        f"{len(repetitions)} event IDs; each ID was delivered twice. The in-memory NiFi "
        "DetectDuplicate cache was cleared by restart, so this is at-least-once delivery. "
        "Spark checkpoint offsets were retained."
    )
    save_evidence("restart", "offsets-before.json", offsets_before)
    save_evidence("restart", "offsets-after-spark.json", offsets_after_spark)
    save_evidence("restart", "counts.json", {
        "kept_before_restart": kept_before_restart,
        "kept_after_spark_restart": kafka_count(kept_topic) - 18,
        "duplicate_event_ids": len(repetitions),
        "repeated_kept_messages": len(selected),
    })
    save_evidence("restart", "explanation.txt", explanation)
    print_ok("Spark resumed checkpoints; NiFi restart produced the expected repeated IDs")
