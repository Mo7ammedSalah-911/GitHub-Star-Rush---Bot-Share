from common import (
    connection_counts,
    ensure_fallback_mode,
    find_connection,
    find_processor,
    processor_status,
    provenance,
    save_evidence,
    send_fixture,
    wait_for_nifi,
    wait_for_fixture_counts,
    print_ok,
)


def test_source_processor_reads_and_splits_fixture():
    wait_for_nifi()
    ensure_fallback_mode()
    prefix, before, input_path, events = send_fixture("source")
    fixture_messages = wait_for_fixture_counts(before, prefix, 18, 5, timeout=180)

    source, _ = find_processor("1b. Read saved file (fallback)")
    split, _ = find_processor("2. Split events (one per FlowFile)")
    source_connection, _ = find_connection(
        "1b. Read saved file (fallback)",
        "2. Split events (one per FlowFile)",
    )
    source_connection_counts = connection_counts(
        "1b. Read saved file (fallback)",
        "2. Split events (one per FlowFile)",
    )
    status = processor_status(source["id"])
    split_status = processor_status(split["id"])
    provenance_events = provenance(source["id"])
    source_filenames = {
        attribute["value"]
        for event in provenance_events["results"]["provenanceEvents"]
        for attribute in event.get("attributes", [])
        if attribute.get("name") == "filename"
    }
    selected = fixture_messages["kept"] + fixture_messages["dropped"]

    save_evidence("source", "input.json", events)
    save_evidence("source", "source-status.json", status)
    save_evidence("source", "split-status.json", split_status)
    save_evidence("source", "source-connection.json", {
        "component": source_connection,
        "counts": source_connection_counts,
    })
    save_evidence("source", "provenance.json", provenance_events)

    assert f"{prefix}.json" in source_filenames
    assert status["processorStatus"]["runStatus"] == "Running"
    assert split_status["processorStatus"]["runStatus"] == "Running"
    assert len(selected) == 23
    assert {message["event_id"] for message in selected} == {
        event["id"] for event in events
    }
    assert input_path.exists() is False
    assert source_connection_counts["in"] > 0
    assert source_connection["id"]
    print_ok("fallback source emitted one file and SplitJson emitted 23 events")
    print("SCREENSHOT: NiFi queue counts from 1b to 2 and the saved provenance events")
