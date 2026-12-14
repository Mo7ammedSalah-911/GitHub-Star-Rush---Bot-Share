#!/usr/bin/env python3
"""Send saved or hand-made GitHub events into data/input."""

import argparse
import json
import shutil
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
INPUT_DIR = ROOT / "data" / "input"


def validate_event(event):
    """Check that one event has every required field."""
    if not isinstance(event, dict):
        return ["event must be a JSON object"]
    errors = []
    for field in ("id", "type", "created_at"):
        if event.get(field) in (None, ""):
            errors.append("missing " + field)
    repo = event.get("repo")
    if not isinstance(repo, dict) or not repo.get("name"):
        errors.append("missing repo.name")
    actor = event.get("actor")
    if not isinstance(actor, dict) or not actor.get("login"):
        errors.append("missing actor.login")
    return errors


def validate_events(events):
    """Validate a list of events and return a friendly error list."""
    if not isinstance(events, list):
        return ["the JSON root must be a list of events"]
    errors = []
    for index, event in enumerate(events, start=1):
        event_errors = validate_event(event)
        if event_errors:
            errors.append("event " + str(index) + ": " + ", ".join(event_errors))
    return errors


def save_events(events):
    """Write a validated JSON array into data/input with unique ids."""
    INPUT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    unique = str(uuid.uuid4())[:8]
    path = INPUT_DIR / ("events_" + stamp + "_" + unique + ".json")
    with path.open("w", encoding="utf-8") as handle:
        json.dump(events, handle, indent=2)
    return path


def send_saved(path):
    """Copy a saved JSON file to data/input after validation."""
    source = Path(path)
    if not source.exists():
        print("Error: file not found: " + str(source))
        return False
    try:
        events = json.loads(source.read_text(encoding="utf-8"))
    except json.JSONDecodeError as error:
        print("Error: invalid JSON: " + str(error))
        return False
    errors = validate_events(events)
    if errors:
        print("Input has problems:")
        for error in errors:
            print("  - " + error)
        return False
    INPUT_DIR.mkdir(parents=True, exist_ok=True)
    destination = INPUT_DIR / (source.stem + "_" + str(uuid.uuid4())[:8] + ".json")
    shutil.copy2(source, destination)
    print("Sent " + str(len(events)) + " events to " + str(destination))
    return True


def ask_hand_made():
    """Ask the user for event details and save a valid JSON file."""
    event_type = input("Event type (for example WatchEvent): ").strip()
    repo = input("Repository (owner/name): ").strip()
    bot = input("Bot account? (yes/no): ").strip().lower()
    login = input("Actor login (used only for bot detection): ").strip()
    if bot not in ("yes", "no"):
        print("Error: bot answer must be yes or no.")
        return False
    event = {
        "id": str(uuid.uuid4()),
        "type": event_type,
        "repo": {"name": repo},
        "actor": {"login": login if login else ("demo[bot]" if bot == "yes" else "demo-user")},
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
    }
    errors = validate_events([event])
    if errors:
        print("Error: " + "; ".join(errors))
        return False
    path = save_events([event])
    print("Saved and sent 1 event to " + str(path))
    return True


def main():
    """Parse arguments or show a simple menu."""
    parser = argparse.ArgumentParser(description="Send GitHub events to NiFi")
    parser.add_argument("--file", help="Path to a saved JSON events file")
    parser.add_argument("--hand-made", action="store_true", help="Type one event by hand")
    args = parser.parse_args()
    if args.file:
        sys.exit(0 if send_saved(args.file) else 1)
    if args.hand_made:
        sys.exit(0 if ask_hand_made() else 1)
    print("Send input")
    print("1) Send a saved JSON file")
    print("2) Type one hand-made event")
    choice = input("Choose 1 or 2: ").strip()
    if choice == "1":
        path = input("Saved file path: ").strip()
        sys.exit(0 if send_saved(path) else 1)
    if choice == "2":
        sys.exit(0 if ask_hand_made() else 1)
    print("Error: choose 1 or 2.")
    sys.exit(1)


if __name__ == "__main__":
    main()
