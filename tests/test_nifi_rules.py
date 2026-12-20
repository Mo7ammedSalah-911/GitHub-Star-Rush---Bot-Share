import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from expected_counts import ALLOWED_TYPES, apply_nifi_rules


def test_known_fixture_counts():
    events = json.loads((ROOT / "tests" / "fixtures" / "sample_events.json").read_text())
    kept, dropped = apply_nifi_rules(events)
    bots = [e for e in kept if e["is_bot"]]
    stars = [e for e in kept if e["is_star"]]
    assert len(events) == 23
    assert len(kept) == 18
    assert len(dropped) == 5
    assert len([d for d in dropped if d["reason"] == "duplicate"]) == 2
    assert len([d for d in dropped if d["reason"] == "not_relevant"]) == 3
    assert len(stars) == 8
    assert len(bots) == 3
    assert round(100 * len(bots) / len(kept), 1) == 16.7


def test_allow_list_and_edge_cases():
    expected = {"WatchEvent","PushEvent","PullRequestEvent","IssuesEvent",
                "IssueCommentEvent","ForkEvent","CreateEvent","PullRequestReviewEvent"}
    assert set(ALLOWED_TYPES) == expected
    kept, dropped = apply_nifi_rules([
        {"id":"1","type":"WatchEvent","repo":{"name":"a/b"},"actor":{"login":"User"},"created_at":"2026-01-01T00:00:00Z"},
        {"id":"2","type":"PushEvent","repo":{"name":"a/b"},"actor":{"login":"USER[BOT]"},"created_at":"2026-01-01T00:00:01Z"},
        {"id":"3","type":"PushEvent","repo":{"name":"a/b"},"actor":{"login":"x[bot]middle"},"created_at":"2026-01-01T00:00:02Z"},
        {"id":"4","type":"PushEvent","repo":{"name":"a/b"},"actor":{"login":""},"created_at":"2026-01-01T00:00:03Z"},
        {"id":"5","type":"PushEvent","repo":{},"actor":{"login":"user"},"created_at":"2026-01-01T00:00:04Z"},
        {"id":"1","type":"WatchEvent","repo":{"name":"a/b"},"actor":{"login":"user"},"created_at":"2026-01-01T00:00:05Z"},
    ])
    assert len(kept) == 4
    assert kept[1]["is_bot"] is False
    assert kept[2]["is_bot"] is False
    assert kept[3]["is_bot"] is False
    assert [d["reason"] for d in dropped] == ["not_relevant", "duplicate"]
    assert set(kept[0]) == {"event_id","event_type","repo","is_bot","is_star","created_at"}
    assert set(dropped[0]) == {"event_id","event_type","reason","created_at"}
    assert all("login" not in json.dumps(e) for e in kept + dropped)


def test_bot_suffix_is_case_sensitive():
    kept, _ = apply_nifi_rules([
        {"id":"lower","type":"PushEvent","repo":{"name":"a/b"},"actor":{"login":"helper[bot]"}},
        {"id":"upper","type":"PushEvent","repo":{"name":"a/b"},"actor":{"login":"helper[BOT]"}},
    ])
    assert [event["is_bot"] for event in kept] == [True, False]
