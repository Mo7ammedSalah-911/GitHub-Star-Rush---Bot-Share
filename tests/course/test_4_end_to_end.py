import csv
import json
import os
import sys
from datetime import datetime, timezone

from common import (
    ROOT,
    ensure_fallback_mode,
    save_evidence,
    send_fixture,
    thrift_query,
    wait_for_nifi,
    wait_for_spark,
    wait_for_spark_caught_up,
    wait_until,
    SUPERSET_URL,
    print_ok,
    wait_for_fixture_counts,
)

sys.path.insert(0, str(ROOT / "scripts"))
from expected_counts import apply_nifi_rules


def timestamp_epoch(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return int(value.timestamp())


def event_window_start(created_at, window_minutes):
    seconds = window_minutes * 60
    return timestamp_epoch(created_at) // seconds * seconds


def read_windowed_counts():
    bot_rows = thrift_query(
        "SELECT window_start, total_events, bot_events, human_events "
        "FROM global_temp.bot_share"
    )
    mix_rows = thrift_query(
        "SELECT window_start, event_type, actor_type, events "
        "FROM global_temp.event_mix"
    )
    dropped_rows = thrift_query(
        "SELECT window_start, reason, dropped_events "
        "FROM global_temp.dropped_events"
    )
    return {
        "bot_share": {
            (timestamp_epoch(row[0]),): tuple(int(value) for value in row[1:])
            for row in bot_rows
        },
        "event_mix": {
            (timestamp_epoch(row[0]), row[1], row[2]): (int(row[3]),)
            for row in mix_rows
        },
        "dropped_events": {
            (timestamp_epoch(row[0]), row[1]): (int(row[2]),)
            for row in dropped_rows
        },
    }


def expected_window_counts(kept, dropped):
    bot_window = int(os.getenv("BOT_WINDOW_MIN", "1"))
    mix_window = int(os.getenv("MIX_WINDOW_MIN", "5"))
    expected = {
        "bot_share": {},
        "event_mix": {},
        "dropped_events": {},
    }
    for event in kept:
        bot_key = (event_window_start(event["created_at"], bot_window),)
        bot_counts = expected["bot_share"].setdefault(bot_key, [0, 0, 0])
        bot_counts[0] += 1
        bot_counts[1 if event["is_bot"] else 2] += 1

        actor_type = "Bot" if event["is_bot"] else "Human"
        mix_key = (
            event_window_start(event["created_at"], mix_window),
            event["event_type"],
            actor_type,
        )
        mix_counts = expected["event_mix"].setdefault(mix_key, [0])
        mix_counts[0] += 1

    for event in dropped:
        key = (event_window_start(event["created_at"], bot_window), event["reason"])
        counts = expected["dropped_events"].setdefault(key, [0])
        counts[0] += 1

    return {name: {key: tuple(values) for key, values in rows.items()}
            for name, rows in expected.items()}


def fixture_window_deltas(before, after, expected):
    deltas = {}
    matches = True
    for name, expected_rows in expected.items():
        deltas[name] = {}
        for key, expected_values in expected_rows.items():
            before_values = before[name].get(key, (0,) * len(expected_values))
            after_values = after[name].get(key, (0,) * len(expected_values))
            actual_values = tuple(
                after_value - before_value
                for before_value, after_value in zip(before_values, after_values)
            )
            deltas[name][key] = actual_values
            matches = matches and actual_values == expected_values
    return matches, deltas


def wait_for_stable_windowed_counts():
    previous = None
    stable_samples = 0

    def stable():
        nonlocal previous, stable_samples
        wait_for_spark_caught_up(timeout=60)
        current = read_windowed_counts()
        if current == previous:
            stable_samples += 1
        else:
            previous = current
            stable_samples = 0
        return current if stable_samples >= 2 else None

    return wait_until(
        "stable Spark Thrift windowed views",
        stable,
        timeout=120,
        interval=5,
    )


def csv_matches_views(snapshot, output):
    bot_path = output / "bot_share.csv"
    mix_path = output / "event_mix.csv"
    dropped_path = output / "dropped_events.csv"
    if not all(path.exists() for path in (bot_path, mix_path, dropped_path)):
        return False

    with bot_path.open(newline="", encoding="utf-8") as handle:
        bot_csv = {
            (timestamp_epoch(row["window_start"]),): (
                int(row["total_events"]),
                int(row["bot_events"]),
                int(row["human_events"]),
            )
            for row in csv.DictReader(handle)
        }
    if bot_csv != snapshot["bot_share"]:
        return False

    mix_totals = {}
    for (window_start, event_type, actor_type), (count,) in snapshot["event_mix"].items():
        totals = mix_totals.setdefault(event_type, {"Human": 0, "Bot": 0})
        totals[actor_type] += count
    expected_mix_csv = {
        event_type: (values["Human"], values["Bot"], values["Human"] + values["Bot"])
        for event_type, values in mix_totals.items()
    }
    with mix_path.open(newline="", encoding="utf-8") as handle:
        actual_mix_csv = {
            row["event_type"]: (
                int(row["humans"]),
                int(row["bots"]),
                int(row["total"]),
            )
            for row in csv.DictReader(handle)
        }
    if actual_mix_csv != expected_mix_csv:
        return False

    dropped_totals = {}
    for (_, reason), (count,) in snapshot["dropped_events"].items():
        dropped_totals[reason] = dropped_totals.get(reason, 0) + count
    with dropped_path.open(newline="", encoding="utf-8") as handle:
        actual_dropped_csv = {
            row["reason"]: int(row["records"])
            for row in csv.DictReader(handle)
        }
    return actual_dropped_csv == dropped_totals


def test_end_to_end_counts_agree_in_views_csv_and_console():
    wait_for_nifi()
    wait_for_spark()
    ensure_fallback_mode()

    events = json.loads((ROOT / "tests" / "fixtures" / "sample_events.json").read_text())
    expected_kept, expected_dropped = apply_nifi_rules(events)
    bots = sum(message["is_bot"] for message in expected_kept)
    stars = sum(message["is_star"] for message in expected_kept)
    before_views = wait_for_stable_windowed_counts()
    output = ROOT / "data" / "output"

    # Keep this fixture in fresh windows while staying inside Spark's watermark.
    latest_offset = max(1, int(os.getenv("WATERMARK_MIN", "10")) - 2)
    prefix, before, _, prepared = send_fixture(
        "end-to-end",
        latest_offset_minutes=latest_offset,
    )
    expected_kept, expected_dropped = apply_nifi_rules(prepared)
    expected_views = expected_window_counts(expected_kept, expected_dropped)
    wait_for_fixture_counts(before, prefix, len(expected_kept), len(expected_dropped))
    wait_for_spark_caught_up()

    latest_deltas = {}
    def views_ready():
        current = read_windowed_counts()
        matches, deltas = fixture_window_deltas(before_views, current, expected_views)
        latest_deltas.clear()
        latest_deltas.update(deltas)
        return current if matches else None

    try:
        after_views = wait_until(
            "Spark Thrift windowed views for the fixture",
            views_ready,
            timeout=180,
            interval=3,
        )
    except TimeoutError as error:
        raise TimeoutError(
            f"{error}; expected fixture deltas: {expected_views}; "
            f"observed deltas: {latest_deltas}"
        ) from error

    def csv_ready():
        return csv_matches_views(after_views, output)

    wait_until("Spark CSV snapshots matching the views", csv_ready, timeout=120, interval=3)

    top_path = output / "top_repos.csv"

    def top_repos_ready():
        if not top_path.exists():
            return False
        slide_min = int(os.getenv("STAR_SLIDE_MIN", "1"))
        expected = thrift_query(
            "SELECT repo, star_count FROM global_temp.star_rush "
            "WHERE window_end = (SELECT MAX(window_start) + "
            f"INTERVAL {slide_min} MINUTE FROM global_temp.star_rush) "
            "ORDER BY star_count DESC, repo ASC LIMIT 10"
        )
        with top_path.open(newline="", encoding="utf-8") as handle:
            actual = [(row["repo"], int(row["star_count"])) for row in csv.DictReader(handle)]
        return actual if actual == [(repo, count) for repo, count in expected] else None

    top_repos = wait_until("Spark latest-window leaderboard", top_repos_ready, timeout=120, interval=3)

    console_path = output / "spark_console.log"

    def console_ready():
        if not console_path.exists():
            return False
        text = console_path.read_text(encoding="utf-8", errors="replace")
        return all(repo in text for repo, _ in top_repos)

    wait_until("Spark console report", console_ready, timeout=120, interval=3)
    actual_deltas = fixture_window_deltas(
        before_views, after_views, expected_views
    )[1]
    assert sum(values[0] for values in actual_deltas["bot_share"].values()) == 18
    assert sum(values[1] for values in actual_deltas["bot_share"].values()) == 3
    assert sum(values[2] for values in actual_deltas["bot_share"].values()) == 15
    assert sum(values[0] for values in actual_deltas["event_mix"].values()) == 18
    assert sum(values[0] for values in actual_deltas["dropped_events"].values()) == 5
    assert sum(
        values[0]
        for key, values in actual_deltas["event_mix"].items()
        if key[1] == "WatchEvent"
    ) == 8
    assert round(100 * bots / len(expected_kept), 1) == 16.7
    save_evidence("end-to-end", "counts.json", {
        "expected": {
            "kept": 18,
            "dropped": 5,
            "stars": 8,
            "bots": 3,
            "humans": 15,
            "bot_share_pct": 16.7,
        },
        "fixture_window_deltas": {
            name: [
                {"key": list(key), "values": list(values)}
                for key, values in rows.items()
            ]
            for name, rows in actual_deltas.items()
        },
        "fixture_prefix": prefix,
        "event_count": len(prepared),
    })
    save_evidence("end-to-end", "spark-console.log", console_path.read_text(encoding="utf-8", errors="replace"))
    print_ok("fixture counts agree across Kafka, Thrift views, CSV snapshots, and Spark console")
    print(f"SCREENSHOT: {SUPERSET_URL}/superset/dashboard/github-star-rush/")
