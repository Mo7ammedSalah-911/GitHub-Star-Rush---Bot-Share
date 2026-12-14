"""Tests for the simple input validator."""

import os
import sys

here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(here, "..", "scripts"))

from send_input import validate_event, validate_events


good = {
    "id": "1",
    "type": "WatchEvent",
    "repo": {"name": "demo/repo"},
    "actor": {"login": "demo"},
    "created_at": "2026-12-14T14:44:44Z",
}

bad = {
    "id": "",
    "type": "WatchEvent",
    "repo": {},
    "actor": {},
    "created_at": "",
}

assert validate_event(good) == []
assert validate_event(bad)
assert validate_events([good]) == []
assert validate_events([good, good]) == []
assert validate_events([]) == []
assert validate_events({"id": "1"}) == ["the JSON root must be a list of events"]
print("[OK] send_input validator tests")
