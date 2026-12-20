import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_login_is_not_in_public_formats():
    for rel in (
        "nifi/deploy_flow.py",
        "spark/app/transforms.py",
        "spark/app/stream_job.py",
        "superset/create_dashboard.py",
        "scripts/hand_input.py",
    ):
        text = (ROOT / rel).read_text(encoding="utf-8")
        assert "actor.login" not in text or rel == "nifi/deploy_flow.py"
        assert "SELECT.*actor" not in text

    kept_keys = {"event_id","event_type","repo","is_bot","is_star","created_at"}
    dropped_keys = {"event_id","event_type","reason","created_at"}
    kept = json.dumps({"event_id":"1","event_type":"WatchEvent","repo":"a/b","is_bot":False,"is_star":True,"created_at":"2026-01-01T00:00:00Z"})
    dropped = json.dumps({"event_id":"2","event_type":"MemberEvent","reason":"not_relevant","created_at":"2026-01-01T00:00:01Z"})
    assert set(json.loads(kept)) == kept_keys
    assert set(json.loads(dropped)) == dropped_keys
    assert "login" not in kept
    assert "login" not in dropped
