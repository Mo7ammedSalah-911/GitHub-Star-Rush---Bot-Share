import json
import os
import sys
import uuid

from common import (
    ROOT,
    ensure_fallback_mode,
    kafka_count,
    kafka_partition_offsets,
    read_output_messages,
    save_evidence,
    send_events,
    send_fixture,
    wait_for_nifi,
    wait_for_kafka,
    wait_for_fixture_counts,
    print_ok,
)

sys.path.insert(0, str(ROOT / "scripts"))
from expected_counts import apply_nifi_rules


def test_filter_routes_fixture_and_rule_cases():
    wait_for_nifi()
    wait_for_kafka()
    ensure_fallback_mode()
    kept_topic = os.getenv("KAFKA_TOPIC", "github-stars")
    dropped_topic = os.getenv("KAFKA_DROPPED_TOPIC", "github-dropped")

    sample_prefix, sample_before, _, sample = send_fixture("filter-sample")
    expected_sample_kept, expected_sample_dropped = apply_nifi_rules(sample)
    sample_messages = wait_for_fixture_counts(
        sample_before,
        sample_prefix,
        len(expected_sample_kept),
        len(expected_sample_dropped),
    )
    sample_kept_messages = sample_messages["kept"]
    sample_dropped_messages = sample_messages["dropped"]
    assert {message["event_id"] for message in sample_kept_messages} == {
        message["event_id"] for message in expected_sample_kept
    }
    assert {message["event_id"] for message in sample_dropped_messages} == {
        message["event_id"] for message in expected_sample_dropped
    }
    sample_counts = {
        "star": sum(message["event_type"] == "WatchEvent" for message in sample_kept_messages),
        "activity": sum(message["event_type"] != "WatchEvent" for message in sample_kept_messages),
        "unmatched": sum(message["reason"] == "not_relevant" for message in sample_dropped_messages),
        "duplicate": sum(message["reason"] == "duplicate" for message in sample_dropped_messages),
    }
    assert sample_counts == {"star": 8, "activity": 10, "unmatched": 3, "duplicate": 2}

    cases = json.loads((ROOT / "tests" / "fixtures" / "filter_cases.json").read_text())
    cases_events = [
        {key: value for key, value in case.items() if key not in {"name", "expected"}}
        for case in cases
    ]
    prefix = f"filter-cases-{uuid.uuid4().hex[:8]}"
    before_cases = {"kept": kafka_count(kept_topic), "dropped": kafka_count(dropped_topic)}
    before_cases["kept_offsets"] = kafka_partition_offsets(kept_topic)
    before_cases["dropped_offsets"] = kafka_partition_offsets(dropped_topic)
    _, prepared = send_events(cases_events, prefix)
    case_messages = wait_for_fixture_counts(before_cases, prefix, 3, 3)

    selected_kept = case_messages["kept"]
    selected_dropped = case_messages["dropped"]
    expected_ids = {event["id"] for event in prepared}
    assert len(selected_kept) == 3
    assert len(selected_dropped) == 3
    assert {message["event_id"] for message in selected_kept} == {
        f"{prefix}-f1", f"{prefix}-f2", f"{prefix}-f5"
    }
    assert next(item for item in selected_kept if item["event_id"] == f"{prefix}-f2")["is_bot"] is True
    assert {message["reason"] for message in selected_dropped} == {"duplicate", "not_relevant"}
    assert {message["event_id"] for message in selected_kept + selected_dropped} <= expected_ids

    saved_kept = [message for message in read_output_messages("kept") if message["event_id"].startswith(prefix)]
    saved_dropped = [message for message in read_output_messages("dropped") if message["event_id"].startswith(prefix)]
    assert {message["event_id"] for message in saved_kept} == {f"{prefix}-f1", f"{prefix}-f2", f"{prefix}-f5"}
    assert {message["event_id"] for message in saved_dropped} == {f"{prefix}-f1", f"{prefix}-f3", f"{prefix}-f4"}
    save_evidence("filter", "cases.json", cases)
    save_evidence("filter", "kept.json", selected_kept)
    save_evidence("filter", "dropped.json", selected_dropped)
    save_evidence("filter", "sample-routing.json", {
        "counts": sample_counts,
        "prefix": sample_prefix,
    })
    print_ok("sample routes 8 stars, 10 activities, 3 unmatched, and 2 duplicates; fixture cases match")
