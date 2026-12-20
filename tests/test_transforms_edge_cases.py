import json
import sys
from pathlib import Path
from datetime import datetime

import pytest
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark" / "app"))
import transforms


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("edge-tests")
               .config("spark.sql.session.timeZone","UTC")
               .config("spark.sql.shuffle.partitions","2")
               .config("spark.ui.enabled","false")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def kafka_df(spark, messages):
    return spark.createDataFrame(
        [(json.dumps(m), datetime(2026,12,3,10,0,0)) for m in messages],
        "value STRING, timestamp TIMESTAMP",
    )


def test_malformed_and_empty(spark):
    raw = spark.createDataFrame([("{bad", datetime(2026,12,3,10,0,0)),
                                 ("{}", datetime(2026,12,3,10,0,0))],
                                "value STRING, timestamp TIMESTAMP")
    assert transforms.parse_kept(raw).count() == 0
    assert transforms.parse_dropped(raw).count() == 0
    empty = spark.createDataFrame([], "value STRING, timestamp TIMESTAMP")
    assert transforms.star_counts(transforms.parse_kept(empty)).count() == 0
    assert transforms.repo_activity(transforms.parse_kept(empty)).count() == 0


def test_wrong_types_fallback_and_flags(spark):
    kept = kafka_df(spark, [
        {"event_id":"1","event_type":"WatchEvent","repo":"a/b","is_bot":True,"is_star":"yes","created_at":None},
        {"event_id":"2","event_type":"PushEvent","repo":"a/b","is_bot":False,"is_star":False,"created_at":"bad"},
        {"event_id":None,"event_type":"WatchEvent","repo":"a/b","is_bot":False,"is_star":True,"created_at":"2026-12-03T10:00:00Z"},
    ])
    df = transforms.parse_kept(kept)
    assert df.count() == 2
    row = df.where("event_id = '1'").first()
    assert row["event_time"] is not None
    assert row["event_time"] == datetime(2026,12,3,10,0,0)
    assert row["actor_type"] == "Bot"
    assert row["is_star"] is None

    unknown = kafka_df(spark, [{"event_id":"9","event_type":"MemberEvent","repo":"a/b","is_bot":False,"is_star":False,"created_at":"2026-12-03T10:00:00Z"}])
    assert transforms.parse_kept(unknown).count() == 1


def test_duplicate_ids_and_remaining_aggregations(spark):
    duplicate_rows = kafka_df(spark, [
        {"event_id":"same","event_type":"WatchEvent","repo":"a/b","is_bot":False,"is_star":True,"created_at":"2026-12-03T10:00:00Z"},
        {"event_id":"same","event_type":"WatchEvent","repo":"a/b","is_bot":True,"is_star":True,"created_at":"2026-12-03T10:00:10Z"},
    ])
    events = transforms.parse_kept(duplicate_rows)
    assert events.count() == 2
    assert transforms.star_totals(events).first()["star_count"] == 2
    activity = transforms.repo_activity(events).first()
    assert activity["events"] == 2
    assert activity["bot_events"] == 1
    assert activity["human_events"] == 1


def test_duplicate_dropped_and_unknown_reason(spark):
    dropped = kafka_df(spark, [
        {"event_id":"1","event_type":"WatchEvent","reason":"duplicate","created_at":"2026-12-03T10:00:00Z"},
        {"event_id":"2","event_type":"MemberEvent","reason":"not_relevant","created_at":None},
    ])
    df = transforms.parse_dropped(dropped)
    assert df.count() == 2
    assert transforms.dropped_counts(df).count() >= 1
