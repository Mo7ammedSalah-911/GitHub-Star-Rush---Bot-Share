import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_real_flow_definition_and_deployer():
    flow = json.loads((ROOT / "nifi" / "flow-export" / "github_star_rush_flow.json").read_text())
    contents = flow["flowContents"]
    processors = contents["processors"]
    assert contents["name"] == "GitHub Star Rush"
    assert len(processors) == 17
    assert len(contents["controllerServices"]) == 2
    names = {p["name"] for p in processors}
    for required in (
        "1b. Read saved file (fallback)", "2. Split events (one per FlowFile)",
        "4. Skip duplicate events", "6. Filter events",
        "7. Build kept JSON", "8. Publish to Kafka (kept)",
        "8b. Publish to Kafka (dropped)",
    ):
        assert required in names

    types = {p["type"] for p in processors}
    assert "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6" in types
    assert "org.apache.nifi.processors.standard.DetectDuplicate" in types

    server = next(c for c in contents["controllerServices"] if c["name"] == "Cache Server")
    assert str(server["properties"]["Port"]) == "4557"
    dedupe = next(p for p in processors if p["name"] == "4. Skip duplicate events")
    assert dedupe["properties"]["Age Off Duration"] == "1 hour"
    publishers = [p for p in processors if p["type"].endswith("PublishKafka_2_6")]
    assert len(publishers) == 2
    assert all(p["properties"]["Failure Strategy"] == "Rollback" for p in publishers)
    assert all(p["properties"]["max.block.ms"] == "30 sec" for p in publishers)

    text = (ROOT / "nifi" / "deploy_flow.py").read_text(encoding="utf-8")
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert 'GROUP_NAME = "GitHub Star Rush"' in text
    assert '"github-stars"' in text or "KEPT_TOPIC" in text
    assert '"github-dropped"' in text or "DROPPED_TOPIC" in text
    processor_table = readme.split("| # | Processor | Type | Job |", 1)[1]
    processor_table = processor_table.split("**Controller services:**", 1)[0]
    processor_rows = [
        line for line in processor_table.splitlines()
        if line.startswith("| ") and not line.startswith("|:-:")
    ]
    assert len(processor_rows) == 17
