from common import (
    ROOT,
    connection_counts,
    ensure_fallback_mode,
    find_connection,
    find_processor,
    nifi_put,
    processor_status,
    save_evidence,
    send_fixture,
    set_processor_state,
    wait_for_nifi,
    wait_for_fixture_counts,
    wait_until,
    print_ok,
)


def test_backpressure_stops_and_drains_without_loss():
    wait_for_nifi()
    ensure_fallback_mode()
    source = "7. Build kept JSON"
    destination = "8. Publish to Kafka (kept)"
    connection, _ = find_connection(source, destination)
    original_threshold = str(connection["backPressureObjectThreshold"])
    queue_id = connection["id"]
    threshold = 5
    expected_kept = 18
    publisher_stopped = False

    try:
        set_processor_state(destination, "STOPPED")
        publisher_stopped = True
        connection["backPressureObjectThreshold"] = str(threshold)
        _, revision = find_connection(source, destination)
        nifi_put(f"/connections/{queue_id}", {"revision": revision, "component": connection})
        save_evidence("backpressure", "threshold-set.json", connection)
        save_evidence("backpressure", "publisher-stopped.json", processor_status(find_processor(destination)[0]["id"]))
        save_evidence("backpressure", "queue-stopped.json", connection_counts(source, destination))
        prefix, before, input_path, _ = send_fixture("backpressure")

        def threshold_reached():
            status = connection_counts(source, destination)
            return status if status["queued"] >= 5 else None

        stopped_queue = wait_until("back-pressure queue threshold", threshold_reached, timeout=120, interval=1)
        assert stopped_queue["queued"] >= threshold

        last_queued = None
        stable_samples = 0
        def stable_at_threshold():
            nonlocal last_queued, stable_samples
            current = connection_counts(source, destination)
            if current["queued"] < threshold:
                last_queued = None
                stable_samples = 0
                return None
            if current["queued"] == last_queued:
                stable_samples += 1
            else:
                last_queued = current["queued"]
                stable_samples = 0
            return current if stable_samples >= 2 else None

        stopped_queue = wait_until("upstream back-pressure pause", stable_at_threshold, timeout=30, interval=2)
        # NiFi applies the soft object threshold after the current processor batch commits.
        assert threshold <= stopped_queue["queued"] < expected_kept
        save_evidence("backpressure", "queue-backpressured.json", connection_counts(source, destination))
        save_evidence("backpressure", "build-status-backpressured.json", processor_status(find_processor(source)[0]["id"]))

        set_processor_state(destination, "RUNNING")
        publisher_stopped = False
        fixture_messages = wait_for_fixture_counts(
            before,
            prefix,
            expected_kept,
            5,
            timeout=180,
        )
        wait_until(
            "back-pressure queue drain",
            lambda: connection_counts(source, destination)["queued"] == 0,
            timeout=120,
            interval=2,
        )
        selected = fixture_messages["kept"]
        assert len(selected) == expected_kept
        assert input_path.exists() is False
        save_evidence("backpressure", "queue-drained.json", connection_counts(source, destination))
        save_evidence("backpressure", "kept-messages.json", selected)
        print_ok("back-pressure paused upstream, drained, and all 18 kept events arrived")
    finally:
        try:
            if not publisher_stopped:
                set_processor_state(destination, "STOPPED")
                publisher_stopped = True
            fresh_connection, revision = find_connection(source, destination)
            fresh_connection["backPressureObjectThreshold"] = original_threshold
            nifi_put(f"/connections/{queue_id}", {
                "revision": revision,
                "component": fresh_connection,
            })
            save_evidence("backpressure", "threshold-restored.json", fresh_connection)
        finally:
            if publisher_stopped:
                set_processor_state(destination, "RUNNING")
