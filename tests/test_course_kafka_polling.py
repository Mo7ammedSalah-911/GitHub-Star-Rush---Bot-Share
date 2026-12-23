import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests" / "course"))

import common


def test_fixture_waiter_dumps_messages_only_after_expected_offsets_arrive(monkeypatch):
    offset_snapshots = iter(
        [
            {"github-stars": {0: 0}},
            {"github-dropped": {0: 0}},
            {"github-stars": {0: 1}},
            {"github-dropped": {0: 1}},
        ]
    )
    monkeypatch.setattr(
        common,
        "kafka_partition_offsets",
        lambda topic: next(offset_snapshots)[topic],
    )
    dump_calls = []

    def kafka_dump(topic, start_offsets, end_offsets=None):
        dump_calls.append((topic, start_offsets, end_offsets))
        message = {
            "github-stars": {"event_id": "fixture-kept"},
            "github-dropped": {"event_id": "fixture-dropped"},
        }[topic]
        return [json.dumps(message)]

    monkeypatch.setattr(common, "kafka_dump", kafka_dump)

    def immediate_wait(description, check, timeout, interval):
        for _ in range(2):
            result = check()
            if result:
                return result
        raise TimeoutError(description)

    monkeypatch.setattr(common, "wait_until", immediate_wait)
    result = common.wait_for_fixture_counts(
        {
            "kept_offsets": {0: 0},
            "dropped_offsets": {0: 0},
        },
        "fixture",
        kept_count=1,
        dropped_count=1,
    )

    assert [message["event_id"] for message in result["kept"]] == ["fixture-kept"]
    assert [message["event_id"] for message in result["dropped"]] == ["fixture-dropped"]
    assert len(dump_calls) == 2
    assert dump_calls[0][2] == {0: 1}
    assert dump_calls[1][2] == {0: 1}


def test_course_test_guard_rejects_live_stack(monkeypatch):
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "github-star-rush")
    monkeypatch.setenv("GSR_TEST_ISOLATED", "1")
    monkeypatch.setenv("GSR_TEST_CONTAINER_PREFIX", "gsr-tests-")
    monkeypatch.setenv("KAFKA_TOPIC", "github-stars")
    monkeypatch.setenv("KAFKA_DROPPED_TOPIC", "github-dropped")

    with pytest.raises(RuntimeError, match="require the isolated test stack"):
        common.ensure_isolated_test_stack()


def test_processor_state_update_is_idempotent_when_already_running(monkeypatch):
    component = {"id": "processor-id", "state": "RUNNING"}
    revision = {"version": 4}
    monkeypatch.setattr(common, "find_processor", lambda _name: (component, revision))
    monkeypatch.setattr(
        common,
        "nifi_put",
        lambda *_args, **_kwargs: pytest.fail("unchanged state must not be posted"),
    )

    result = common.set_processor_state("source", "RUNNING")

    assert result == {"component": component, "revision": revision}
