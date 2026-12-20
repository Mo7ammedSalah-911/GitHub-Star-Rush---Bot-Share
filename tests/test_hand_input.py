"""Tests for the direct-to-Kafka hand-input helpers."""

import contextlib
import io
import json
import os
import sys
import types
from collections import namedtuple
from unittest.mock import patch

here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "scripts"))

import hand_input


# Check repository, timestamp, and event-id validation.
def test_validators():
    assert hand_input.validate_repo("owner/repo") is None
    assert hand_input.validate_repo("owner/repo/extra")
    assert hand_input.validate_time("2026-12-14T17:30:00Z") is None
    assert hand_input.validate_time("2026-02-30T17:30:00Z")
    assert hand_input.validate_date("2026-12-14") is None
    assert hand_input.validate_date("2026-02-30")
    assert hand_input.validate_date("2026-12-14T17:30:00Z")
    assert hand_input.timestamp_for_date(
        "2026-12-11",
        "2026-12-14T18:40:20Z",
    ) == "2026-12-11T18:40:20Z"
    assert hand_input.validate_event_id("evt-001", set()) is None
    assert hand_input.validate_event_id("evt 001", set())
    assert hand_input.validate_event_id("evt|001", set())
    assert hand_input.validate_event_id("evt-001", {"evt-001"})
    assert hand_input.derive_is_star("WatchEvent") is True
    assert hand_input.derive_is_star("PushEvent") is False
    print("[OK] validators and derived star flag")


# Check that each message exactly matches its Spark schema and has real booleans.
def test_message_shapes():
    kept = hand_input.build_kept_message(
        "evt-001",
        "WatchEvent",
        "owner/repo",
        True,
        "2026-12-14T17:30:00Z",
    )
    dropped = hand_input.build_dropped_message(
        "evt-002",
        "MemberEvent",
        "not_relevant",
        "2026-12-14T17:30:00Z",
    )
    assert set(kept) == {
        "event_id",
        "event_type",
        "repo",
        "is_bot",
        "is_star",
        "created_at",
    }
    assert isinstance(kept["is_bot"], bool)
    assert isinstance(kept["is_star"], bool)
    assert set(dropped) == {"event_id", "event_type", "reason", "created_at"}
    round_trip = json.loads(json.dumps(kept))
    assert round_trip == kept
    assert isinstance(round_trip["is_bot"], bool)
    assert isinstance(round_trip["is_star"], bool)
    print("[OK] kept/dropped message fields and boolean JSON types")


# Check the date-only prompt builds a Spark timestamp with the current UTC time.
def test_created_at_date_prompt():
    old_color_enabled = hand_input.COLOR_ENABLED
    try:
        hand_input.COLOR_ENABLED = False
        output = io.StringIO()
        with patch("builtins.input", side_effect=["2026-02-30", "2026-12-11"]):
            with contextlib.redirect_stdout(output):
                created_at = hand_input.ask_created_at(6, 6)
        assert created_at.startswith("2026-12-11T")
        assert hand_input.validate_time(created_at) is None
        assert "Expected: yyyy-MM-dd" in output.getvalue()
    finally:
        hand_input.COLOR_ENABLED = old_color_enabled
    print("[OK] date-only prompt builds the required UTC timestamp")


# Check fixed visible card widths both with and without ANSI color codes.
def test_card_width():
    old_color_enabled = hand_input.COLOR_ENABLED
    try:
        hand_input.COLOR_ENABLED = True
        card = hand_input.render_card(
            3,
            "repo",
            "The repository that received the event.",
            "owner/name",
            "facebook/react   torvalds/linux",
            "demo-org/rocket-ui",
            quick_picks=[hand_input.paint("1) demo-org/rocket-ui", "dim")],
        )
        widths = {len(hand_input.strip_ansi(line)) for line in card}
        assert widths == {hand_input.CARD_WIDTH}
        assert any("\x1b[" in line for line in card)
        hand_input.COLOR_ENABLED = False
        plain_card = hand_input.render_card(
            3,
            "repo",
            "The repository that received the event.",
            "owner/name",
            "facebook/react   torvalds/linux",
            "demo-org/rocket-ui",
        )
        assert {
            len(hand_input.strip_ansi(line)) for line in plain_card
        } == {hand_input.CARD_WIDTH}
    finally:
        hand_input.COLOR_ENABLED = old_color_enabled
    print("[OK] question card borders stay aligned with and without ANSI")


# Check the session summary table alignment when colors are enabled.
def test_summary_width():
    old_color_enabled = hand_input.COLOR_ENABLED
    try:
        hand_input.COLOR_ENABLED = True
        output = io.StringIO()
        settings = {
            "kept_topic": "github-stars",
            "dropped_topic": "github-dropped",
        }
        with contextlib.redirect_stdout(output):
            hand_input.print_summary([], settings)
        table_lines = [
            line
            for line in output.getvalue().splitlines()
            if line.startswith(("┌", "├", "└", "│"))
        ]
        assert len({len(hand_input.strip_ansi(line)) for line in table_lines}) == 1
        assert any("\x1b[" in line for line in table_lines)
    finally:
        hand_input.COLOR_ENABLED = old_color_enabled
    print("[OK] session summary table borders stay aligned with ANSI")


def test_add_event_launchers_use_docker_tools_profile():
    scripts = os.path.join(here, "..", "scripts")
    with open(os.path.join(scripts, "add_event.sh"), encoding="utf-8") as handle:
        bash_launcher = handle.read()
    with open(os.path.join(scripts, "add_event.ps1"), encoding="utf-8") as handle:
        powershell_launcher = handle.read()

    assert "MSYS_NO_PATHCONV=1" in bash_launcher
    assert "docker compose --profile tools run --rm tools python '/opt/scripts/hand_input.py'" in bash_launcher
    assert "python3 scripts/hand_input.py" not in bash_launcher
    assert "docker compose --profile tools run --rm tools python" in powershell_launcher
    assert "'/opt/scripts/hand_input.py'" in powershell_launcher
    assert 'python "$PSScriptRoot\\hand_input.py"' not in powershell_launcher


def test_topic_message_count_uses_supported_kafka_python_api():
    topic_partition = namedtuple("TopicPartition", "topic partition")
    closed = []

    class KafkaError(Exception):
        pass

    class FakeConsumer:
        def __init__(self, **kwargs):
            assert kwargs["request_timeout_ms"] == 5000

        def partitions_for_topic(self, topic):
            assert topic == "github-stars"
            return {0, 2}

        def end_offsets(self, partitions):
            return {
                partition: offset
                for partition, offset in zip(partitions, (3, 4))
            }

        def close(self):
            closed.append(True)

    kafka_module = types.ModuleType("kafka")
    kafka_module.__path__ = []
    kafka_module.KafkaConsumer = FakeConsumer
    kafka_module.TopicPartition = topic_partition
    errors_module = types.ModuleType("kafka.errors")
    errors_module.KafkaError = KafkaError

    with patch.dict(
        sys.modules,
        {"kafka": kafka_module, "kafka.errors": errors_module},
    ):
        assert hand_input.topic_message_count("github-stars", "kafka:29092") == 7

    assert closed == [True]


# Run the focused assertions.
def main():
    test_validators()
    test_message_shapes()
    test_created_at_date_prompt()
    test_card_width()
    test_summary_width()
    test_add_event_launchers_use_docker_tools_profile()
    test_topic_message_count_uses_supported_kafka_python_api()


if __name__ == "__main__":
    main()
