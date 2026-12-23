import json
import os
import sys

from common import (
    ROOT,
    ensure_fallback_mode,
    kafka_partition_offsets,
    read_output_messages,
    save_evidence,
    send_fixture,
    wait_for_nifi,
    wait_for_fixture_counts,
    print_ok,
)

sys.path.insert(0, str(ROOT / "scripts"))
from expected_counts import apply_nifi_rules


def test_kafka_messages_match_nifi_outputs():
    wait_for_nifi()
    ensure_fallback_mode()
    prefix, before, _, events = send_fixture("kafka")
    expected_kept, expected_dropped = apply_nifi_rules(events)
    fixture_messages = wait_for_fixture_counts(
        before,
        prefix,
        len(expected_kept),
        len(expected_dropped),
    )

    kept = fixture_messages["kept"]
    dropped = fixture_messages["dropped"]
    assert len(kept) == len(expected_kept) == 18
    assert len(dropped) == len(expected_dropped) == 5
    kept_topic = os.getenv("KAFKA_TOPIC", "github-stars")
    dropped_topic = os.getenv("KAFKA_DROPPED_TOPIC", "github-dropped")
    assert len(kafka_partition_offsets(kept_topic)) == 3
    assert len(kafka_partition_offsets(dropped_topic)) == 1
    for message in kept:
        assert set(message) == {"event_id","event_type","repo","is_bot","is_star","created_at"}
        assert "actor" not in message and "login" not in json.dumps(message)
    for message in dropped:
        assert set(message) == {"event_id","event_type","reason","created_at"}
        assert message["reason"] in {"duplicate", "not_relevant"}

    saved_kept = [message for message in read_output_messages("kept") if message["event_id"].startswith(prefix)]
    saved_dropped = [message for message in read_output_messages("dropped") if message["event_id"].startswith(prefix)]
    assert {message["event_id"] for message in kept} == {message["event_id"] for message in saved_kept}
    assert {message["event_id"] for message in dropped} == {message["event_id"] for message in saved_dropped}
    save_evidence("kafka", "github-stars.json", kept)
    save_evidence("kafka", "github-dropped.json", dropped)
    save_evidence("kafka", "end-offsets.json", {
        kept_topic: kafka_partition_offsets(kept_topic),
        dropped_topic: kafka_partition_offsets(dropped_topic),
    })
    print_ok("Kafka delivered 18 kept and 5 dropped messages with matching PutFile IDs")
    print("SCREENSHOT: Kafka UI topics and consumer output")
