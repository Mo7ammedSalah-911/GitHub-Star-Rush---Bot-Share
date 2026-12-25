import json
import os
import subprocess
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from pyhive import hive
from pyhive.exc import OperationalError
from thrift.transport.TTransport import TTransportException

ROOT = Path(os.getenv("REPO_ROOT", "/opt/repo"))
NIFI_URL = os.getenv("NIFI_URL", "http://nifi:8080/nifi-api").rstrip("/")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
THRIFT_HOST = os.getenv("THRIFT_HOST", "spark")
THRIFT_PORT = int(os.getenv("THRIFT_PORT", "10000"))
SUPERSET_URL = os.getenv("SUPERSET_URL", "http://superset:8088").rstrip("/")
GROUP_NAME = "GitHub Star Rush"
COURSE_INPUT_PREFIXES = (
    "source-",
    "filter-sample-",
    "filter-cases-",
    "kafka-",
    "end-to-end-",
    "restart-",
    "backpressure-",
)
_EVIDENCE_DIRS = {}


def print_ok(name):
    print("[OK] " + name, flush=True)


def print_fail(name, detail=""):
    print("[FAIL] " + name + (": " + detail if detail else ""), flush=True)


def ensure_isolated_test_stack():
    expected = {
        "COMPOSE_PROJECT_NAME": "github-star-rush-tests",
        "GSR_TEST_ISOLATED": "1",
        "GSR_TEST_CONTAINER_PREFIX": "gsr-tests-",
        "KAFKA_TOPIC": "github-stars-test",
        "KAFKA_DROPPED_TOPIC": "github-dropped-test",
    }
    invalid = [
        name for name, value in expected.items() if os.getenv(name) != value
    ]
    if invalid:
        raise RuntimeError(
            "Course integration tests require the isolated test stack; invalid "
            f"environment: {', '.join(invalid)}. Run "
            "tests/course/run_isolated.sh."
        )


def reset_course_inputs():
    input_dir = ROOT / "data" / "input"
    if not input_dir.exists():
        return
    for path in input_dir.glob("*.json"):
        if path.name.startswith(COURSE_INPUT_PREFIXES):
            path.unlink()


def evidence_dir(test_name):
    if test_name not in _EVIDENCE_DIRS:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
        path = ROOT / "docs" / "evidence" / test_name / stamp
        path.mkdir(parents=True, exist_ok=True)
        _EVIDENCE_DIRS[test_name] = path
    return _EVIDENCE_DIRS[test_name]


def save_evidence(test_name, name, value):
    path = evidence_dir(test_name) / name
    if isinstance(value, (dict, list)):
        path.write_text(json.dumps(value, indent=2), encoding="utf-8")
    else:
        path.write_text(str(value), encoding="utf-8")
    return path


def wait_until(description, check, timeout=180, interval=2):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (
            requests.RequestException,
            OSError,
            RuntimeError,
            TTransportException,
            OperationalError,
        ) as error:
            last_error = error
        time.sleep(interval)
    raise TimeoutError(f"{description} was not ready after {timeout}s; last error: {last_error}")


def _show_not_ready(service, inspect_command):
    print(f"[FAIL] {service} is not ready. Inspect with: {inspect_command}", flush=True)


def wait_for_nifi(timeout=600):
    def ready():
        response = requests.get(NIFI_URL + "/flow/about", timeout=5)
        response.raise_for_status()
        return response

    try:
        return wait_until("NiFi", ready, timeout=timeout, interval=5)
    except TimeoutError:
        _show_not_ready("NiFi", "docker logs nifi --tail 50")
        raise


def wait_for_spark(timeout=300):
    def query():
        connection = hive.connect(
            host=THRIFT_HOST,
            port=THRIFT_PORT,
            username="course-test",
            auth="NOSASL",
        )
        try:
            cursor = connection.cursor()
            cursor.execute("SELECT 1")
            return cursor.fetchone() == (1,)
        finally:
            connection.close()

    try:
        return wait_until("Spark Thrift Server SELECT 1", query, timeout=timeout, interval=3)
    except TimeoutError:
        _show_not_ready("Spark Thrift Server", "docker logs spark --tail 50")
        raise


def ensure_stack_healthy():
    wait_for_kafka()
    wait_for_nifi()
    wait_for_spark()
    print_ok("Stack is healthy: Kafka topics, NiFi, and Spark Thrift SELECT 1")


def _committed_stream_offsets(query_name):
    checkpoint = ROOT / "checkpoints" / query_name
    commits = checkpoint / "commits"
    committed_batches = [
        int(path.name) for path in commits.iterdir() if path.name.isdigit()
    ] if commits.exists() else []
    if not committed_batches:
        return None

    offset_file = checkpoint / "offsets" / str(max(committed_batches))
    try:
        lines = offset_file.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return None

    for line in reversed(lines):
        try:
            data = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(data, dict) and data:
            topic_offsets = next(iter(data.values()))
            if isinstance(topic_offsets, dict) and all(
                str(partition).isdigit() for partition in topic_offsets
            ):
                return {
                    int(partition): int(offset)
                    for partition, offset in topic_offsets.items()
                }
    return None


def wait_for_spark_caught_up(timeout=300):
    query_topics = {
        "star_rush": os.getenv("KAFKA_TOPIC", "github-stars"),
        "star_totals": os.getenv("KAFKA_TOPIC", "github-stars"),
        "repo_activity": os.getenv("KAFKA_TOPIC", "github-stars"),
        "bot_share": os.getenv("KAFKA_TOPIC", "github-stars"),
        "event_mix": os.getenv("KAFKA_TOPIC", "github-stars"),
        "dropped_events": os.getenv("KAFKA_DROPPED_TOPIC", "github-dropped"),
    }
    latest_progress = {}

    def caught_up():
        end_offsets = {
            topic: kafka_partition_offsets(topic)
            for topic in set(query_topics.values())
        }
        latest_progress.clear()
        for query_name, topic in query_topics.items():
            committed = _committed_stream_offsets(query_name)
            latest_progress[query_name] = {
                "committed": committed,
                "broker_end": end_offsets[topic],
            }
            if committed is None or any(
                committed.get(partition, -1) < offset
                for partition, offset in end_offsets[topic].items()
            ):
                return None
        return True

    try:
        return wait_until(
            "Spark streaming queries to catch up with Kafka",
            caught_up,
            timeout=timeout,
            interval=3,
        )
    except TimeoutError as error:
        _show_not_ready("Spark streaming queries", "docker logs spark --tail 50")
        raise TimeoutError(f"{error}; latest offset progress: {latest_progress}") from error


def wait_for_kafka(timeout=300):
    expected_topics = {
        os.getenv("KAFKA_TOPIC", "github-stars"),
        os.getenv("KAFKA_DROPPED_TOPIC", "github-dropped"),
    }

    def topics_ready():
        result = docker(
            "exec", "kafka", "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server", KAFKA_BOOTSTRAP, "--list",
            timeout=30,
        )
        topics = set(result.stdout.splitlines())
        return topics if expected_topics.issubset(topics) else None

    try:
        return wait_until("Kafka topics", topics_ready, timeout=timeout, interval=3)
    except TimeoutError:
        _show_not_ready("Kafka", "docker logs kafka --tail 50")
        raise


def wait_for_superset(timeout=300):
    def ready():
        response = requests.get(SUPERSET_URL + "/health", timeout=5)
        response.raise_for_status()
        return response

    try:
        return wait_until("Superset", ready, timeout=timeout, interval=3)
    except TimeoutError:
        _show_not_ready("Superset", "docker logs superset --tail 50")
        raise


def docker(*args, timeout=60, check=True):
    if args and args[0] in {"exec", "restart"} and len(args) > 1:
        ensure_isolated_test_stack()
        args = (
            args[0],
            os.getenv("GSR_TEST_CONTAINER_PREFIX") + args[1],
            *args[2:],
        )
    result = subprocess.run(
        ["docker", *args],
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if check and result.returncode:
        raise RuntimeError(
            f"docker {' '.join(args)} failed ({result.returncode}):\n{result.stdout}\n{result.stderr}"
        )
    return result


def nifi_get(path):
    response = requests.get(NIFI_URL + path, timeout=15)
    response.raise_for_status()
    return response.json()


def set_connection_threshold(name_source, name_destination, threshold, relationship=None):
    """Set a connection's back-pressure threshold and confirm NiFi applied it.

    NiFi 1.28 applies this update but can still answer 409 "Cannot update the
    relationships for Connection" for the same PUT, so the effective value is
    read back from NiFi instead of trusting the response code.
    """
    component, _ = find_connection(name_source, name_destination, relationship)
    component = dict(component)
    component["backPressureObjectThreshold"] = str(threshold)
    _, revision = find_connection(name_source, name_destination, relationship)
    try:
        nifi_put(
            f"/connections/{component['id']}",
            {"revision": revision, "component": component},
        )
    except requests.HTTPError as error:
        response = error.response
        if response is None or "Cannot update the relationships" not in response.text:
            raise
    applied, _ = find_connection(name_source, name_destination, relationship)
    if str(applied["backPressureObjectThreshold"]) != str(threshold):
        raise RuntimeError(
            "NiFi did not apply the back-pressure threshold: "
            f"{applied['backPressureObjectThreshold']} != {threshold}"
        )
    return applied


def nifi_post(path, body):
    response = requests.post(NIFI_URL + path, json=body, timeout=30)
    response.raise_for_status()
    return response.json()


def nifi_put(path, body):
    response = requests.put(NIFI_URL + path, json=body, timeout=15)
    if response.status_code >= 400:
        raise requests.HTTPError(
            f"NiFi PUT {path} -> {response.status_code}: {response.text[:800]}",
            response=response,
        )
    return response.json()


def find_group():
    root = nifi_get("/flow/process-groups/root")
    root_id = root["processGroupFlow"]["id"]
    groups = nifi_get(f"/process-groups/{root_id}/process-groups")["processGroups"]
    for group in groups:
        if group["component"]["name"] == GROUP_NAME:
            return group["component"], group["id"]
    raise RuntimeError(f"NiFi process group not found: {GROUP_NAME}")


def list_processors():
    _, group_id = find_group()
    return nifi_get(f"/process-groups/{group_id}/processors")["processors"]


def find_processor(name):
    for processor in list_processors():
        if processor["component"]["name"] == name:
            return processor["component"], processor["revision"]
    raise RuntimeError(f"NiFi processor not found: {name}")


def processor_status(processor_id):
    return nifi_get(f"/flow/processors/{processor_id}/status")


def processor_out(name):
    component, _ = find_processor(name)
    status = processor_status(component["id"])["processorStatus"]["aggregateSnapshot"]
    return int(status["flowFilesOut"])


def set_processor_state(name, state):
    component, revision = find_processor(name)
    if component.get("state", "").upper() == state.upper():
        return {"component": component, "revision": revision}
    return nifi_put(
        f"/processors/{component['id']}/run-status",
        {"revision": revision, "state": state},
    )


def ensure_fallback_mode():
    wait_for_nifi()
    try:
        set_processor_state("1. Poll GitHub events (live)", "STOPPED")
    except requests.HTTPError as error:
        if error.response is None or error.response.status_code not in (400, 409):
            raise
    set_processor_state("1b. Read saved file (fallback)", "RUNNING")


def list_connections():
    _, group_id = find_group()
    processors = list_processors()
    names = {item["id"]: item["component"]["name"] for item in processors}
    connections = nifi_get(f"/process-groups/{group_id}/connections")["connections"]
    return connections, names


def find_connection(name_source, name_destination, relationship=None):
    connections, names = list_connections()
    for connection in connections:
        component = connection["component"]
        if (
            names.get(component["source"]["id"]) == name_source
            and names.get(component["destination"]["id"]) == name_destination
            and (
                relationship is None
                or relationship in component.get("selectedRelationships", [])
            )
        ):
            return component, connection["revision"]
    raise RuntimeError(f"NiFi connection not found: {name_source} -> {name_destination}")


def connection_status(connection_id):
    return nifi_get(f"/flow/connections/{connection_id}/status")


def connection_counts(name_source, name_destination, relationship=None):
    component, _ = find_connection(name_source, name_destination, relationship)
    status = connection_status(component["id"])["connectionStatus"]["aggregateSnapshot"]
    return {
        "queued": int(str(status["flowFilesQueued"]).split()[0]),
        "in": int(status["flowFilesIn"]),
        "out": int(status["flowFilesOut"]),
    }


def provenance(processor_id, limit=100):
    response = nifi_post(
        "/provenance",
        {
            "provenance": {
                "request": {
                    "maxResults": limit,
                    "searchTerms": {
                        "ProcessorID": {"value": processor_id, "operator": "EQUALS"}
                    },
                }
            }
        },
    )
    request_id = response["provenance"]["id"]

    def request_ready():
        result = nifi_get(f"/provenance/{request_id}")["provenance"]
        return result if result["finished"] else None

    return wait_until("NiFi provenance query", request_ready, timeout=120, interval=2)


def _offset_command(topic):
    return docker(
        "exec", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", KAFKA_BOOTSTRAP, "--topic", topic,
        timeout=30,
    ).stdout


def kafka_partition_offsets(topic):
    def query_offsets():
        result = {}
        for line in _offset_command(topic).splitlines():
            fields = line.strip().split(":")
            if len(fields) >= 3:
                result[int(fields[-2])] = int(fields[-1])
        return result or None

    try:
        return wait_until(
            f"Kafka offsets for {topic}",
            query_offsets,
            timeout=60,
            interval=2,
        )
    except TimeoutError:
        _show_not_ready("Kafka", "docker logs kafka --tail 50")
        raise


def kafka_count(topic):
    return sum(kafka_partition_offsets(topic).values())


def kafka_dump(topic, start_offsets=None, end_offsets=None):
    if end_offsets is None:
        end_offsets = kafka_partition_offsets(topic)
    messages = []
    for partition, end_offset in end_offsets.items():
        start_offset = (start_offsets or {}).get(partition, 0)
        count = end_offset - start_offset
        if count <= 0:
            continue
        result = docker(
            "exec", "kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server", KAFKA_BOOTSTRAP,
            "--topic", topic,
            "--partition", str(partition),
            "--offset", str(start_offset),
            "--max-messages", str(count),
            "--timeout-ms", "30000",
            timeout=45,
            check=False,
        )
        if result.returncode and not result.stdout.strip():
            raise RuntimeError(result.stderr)
        messages.extend(line for line in result.stdout.splitlines() if line.strip())
    return messages


def prepare_events(events, prefix, unique_repos=True, latest_offset_minutes=-1):
    event_time_values = []
    for event in events:
        value = event.get("created_at")
        if value:
            event_time_values.append(datetime.fromisoformat(value.replace("Z", "+00:00")))
    minimum = min(event_time_values) if event_time_values else datetime.now(timezone.utc)
    latest = max(event_time_values) if event_time_values else minimum
    span = latest - minimum
    start = (
        datetime.now(timezone.utc)
        + timedelta(minutes=latest_offset_minutes)
        - span
    )
    ids = {}
    prepared = []
    for event in events:
        item = json.loads(json.dumps(event))
        old_id = str(item.get("id", ""))
        ids.setdefault(old_id, f"{prefix}-{old_id}")
        item["id"] = ids[old_id]
        if unique_repos and isinstance(item.get("repo"), dict) and item["repo"].get("name"):
            item["repo"]["name"] = f"{prefix}/{item['repo']['name']}"
        if item.get("created_at"):
            old_time = datetime.fromisoformat(item["created_at"].replace("Z", "+00:00"))
            created = start + (old_time - minimum)
            item["created_at"] = created.isoformat(timespec="seconds").replace("+00:00", "Z")
        prepared.append(item)
    return prepared


def write_input_events(events, prefix):
    ensure_isolated_test_stack()
    input_dir = ROOT / "data" / "input"
    input_dir.mkdir(parents=True, exist_ok=True)
    path = input_dir / f"{prefix}.json"
    path.write_text(json.dumps(events, indent=2), encoding="utf-8")
    return path


def send_events(events, prefix, unique_repos=True, latest_offset_minutes=-1):
    prepared = prepare_events(
        events,
        prefix,
        unique_repos=unique_repos,
        latest_offset_minutes=latest_offset_minutes,
    )
    path = write_input_events(prepared, prefix)
    return path, prepared


def fixture_offsets():
    """Kafka offsets and processor counters to measure a fixture run against."""
    kept_topic = os.getenv("KAFKA_TOPIC", "github-stars")
    dropped_topic = os.getenv("KAFKA_DROPPED_TOPIC", "github-dropped")
    kept_offsets = kafka_partition_offsets(kept_topic)
    dropped_offsets = kafka_partition_offsets(dropped_topic)
    return {
        "kept": sum(kept_offsets.values()),
        "dropped": sum(dropped_offsets.values()),
        "kept_offsets": kept_offsets,
        "dropped_offsets": dropped_offsets,
        "source_out": processor_out("1b. Read saved file (fallback)"),
        "split_out": processor_out("2. Split events (one per FlowFile)"),
    }


def send_fixture(
    test_name,
    filename="sample_events.json",
    unique_repos=True,
    latest_offset_minutes=-1,
):
    wait_for_kafka()
    source = ROOT / "tests" / "fixtures" / filename
    events = json.loads(source.read_text(encoding="utf-8"))
    prefix = f"{test_name}-{uuid.uuid4().hex[:8]}"
    before = fixture_offsets()
    path, prepared = send_events(
        events,
        prefix,
        unique_repos=unique_repos,
        latest_offset_minutes=latest_offset_minutes,
    )
    return prefix, before, path, prepared


def send_fixture_files(
    test_name,
    filename="sample_events.json",
    files=5,
    unique_repos=True,
    latest_offset_minutes=-1,
):
    """Feed the fixture as several input files instead of one.

    GetFile reads one file per scheduled run, so one file per batch means one
    processing session per batch. A single file with all 23 events can be
    committed to the kept connection in one session, which makes the queue jump
    from empty to the whole fixture at once and leaves back-pressure nothing to
    hold; the back-pressure test needs the events to arrive in several sessions.
    """
    wait_for_kafka()
    source = ROOT / "tests" / "fixtures" / filename
    events = json.loads(source.read_text(encoding="utf-8"))
    prefix = f"{test_name}-{uuid.uuid4().hex[:8]}"
    before = fixture_offsets()
    prepared = prepare_events(
        events,
        prefix,
        unique_repos=unique_repos,
        latest_offset_minutes=latest_offset_minutes,
    )
    ensure_isolated_test_stack()
    input_dir = ROOT / "data" / "input"
    input_dir.mkdir(parents=True, exist_ok=True)
    batch_size = max(1, -(-len(prepared) // files))
    paths = []
    for start in range(0, len(prepared), batch_size):
        chunk = prepared[start:start + batch_size]
        path = input_dir / f"{prefix}-{start // batch_size:02d}.json"
        path.write_text(json.dumps(chunk, indent=2), encoding="utf-8")
        paths.append(path)
    return prefix, before, paths, prepared


def wait_for_fixture_counts(before, prefix, kept_count, dropped_count, timeout=180):
    kept_topic = os.getenv("KAFKA_TOPIC", "github-stars")
    dropped_topic = os.getenv("KAFKA_DROPPED_TOPIC", "github-dropped")

    def ready():
        kept_offsets = kafka_partition_offsets(kept_topic)
        dropped_offsets = kafka_partition_offsets(dropped_topic)
        kept_available = sum(
            max(0, kept_offsets.get(partition, 0) - offset)
            for partition, offset in before["kept_offsets"].items()
        )
        dropped_available = sum(
            max(0, dropped_offsets.get(partition, 0) - offset)
            for partition, offset in before["dropped_offsets"].items()
        )
        if kept_available < kept_count or dropped_available < dropped_count:
            return None

        kept = [
            json.loads(line)
            for line in kafka_dump(
                kept_topic, before["kept_offsets"], end_offsets=kept_offsets
            )
        ]
        dropped = [
            json.loads(line)
            for line in kafka_dump(
                dropped_topic, before["dropped_offsets"], end_offsets=dropped_offsets
            )
        ]
        kept = [message for message in kept if message["event_id"].startswith(prefix)]
        dropped = [message for message in dropped if message["event_id"].startswith(prefix)]
        if len(kept) == kept_count and len(dropped) == dropped_count:
            return {"kept": kept, "dropped": dropped}
        return None

    return wait_until(
        f"Kafka fixture records for {prefix}",
        ready,
        timeout=timeout,
        interval=2,
    )


def read_output_messages(folder):
    output = ROOT / "data" / "nifi_out" / folder
    messages = []
    for path in output.glob("*.json"):
        messages.append(json.loads(path.read_text(encoding="utf-8")))
    return messages


def thrift_query(sql):
    connection = hive.connect(
        host=THRIFT_HOST,
        port=THRIFT_PORT,
        username="course-test",
        auth="NOSASL",
    )
    try:
        cursor = connection.cursor()
        cursor.execute(sql)
        return cursor.fetchall()
    finally:
        connection.close()


def restart_container(name):
    return docker("restart", name, timeout=180)
