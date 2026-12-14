# data/input - JSON events for NiFi

Put a JSON array of GitHub-style events here. A valid event has:

- `id`: unique string
- `type`: event type
- `repo.name`: repository name
- `actor.login`: actor login
- `created_at`: ISO timestamp

Example:

```json
[
  {
    "id": "demo-unique-20261214-001",
    "type": "WatchEvent",
    "repo": {"name": "demo-org/demo-repo"},
    "actor": {"login": "demo-user"},
    "created_at": "2026-12-14T14:44:44Z"
  }
]
```

Send it with `python scripts/send_input.py --file data/input/example.json`.
