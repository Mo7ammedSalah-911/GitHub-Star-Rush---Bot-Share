import json
import sys
from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark" / "app"))
import transforms


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("window-tests")
               .config("spark.sql.session.timeZone","UTC")
               .config("spark.sql.shuffle.partitions","2")
               .config("spark.ui.enabled","false")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def kept_df(spark, rows):
    raw = spark.createDataFrame(
        [(json.dumps(r), datetime(2026,12,3,10,30,0)) for r in rows],
        "value STRING, timestamp TIMESTAMP",
    )
    return transforms.parse_kept(raw)


def test_sliding_and_tumbling_windows(spark):
    df = kept_df(spark, [
        {"event_id":"1","event_type":"WatchEvent","repo":"a/b","is_bot":True,"is_star":True,"created_at":"2026-12-03T10:00:00Z"},
        {"event_id":"2","event_type":"PushEvent","repo":"a/b","is_bot":False,"is_star":False,"created_at":"2026-12-03T10:00:30Z"},
    ])
    sliding = transforms.star_counts(df).collect()
    assert len(sliding) == 60
    assert {row["star_count"] for row in sliding} == {1}
    starts = {row["window_start"] for row in sliding}
    assert len(starts) == 60
    assert min(starts) == datetime(2026, 12, 3, 9, 1)
    assert max(starts) == datetime(2026, 12, 3, 10, 0)
    bot = transforms.bot_share(df).collect()
    assert bot[0]["total_events"] == 2
    assert bot[0]["bot_events"] == 1
    assert bot[0]["human_events"] == 1
    assert bot[0]["window_start"] == datetime(2026, 12, 3, 10, 0)
    assert bot[0]["window_end"] == datetime(2026, 12, 3, 10, 1)
    mix = transforms.event_mix(df).collect()
    assert sum(r["events"] for r in mix) == 2
    assert {row["window_start"] for row in mix} == {datetime(2026, 12, 3, 10, 0)}
    dropped_raw = spark.createDataFrame(
        [
            (json.dumps({"event_id":"d1","event_type":"X","reason":"duplicate","created_at":"2026-12-03T10:00:05Z"}), datetime(2026,12,3,10,30)),
            (json.dumps({"event_id":"d2","event_type":"X","reason":"not_relevant","created_at":"2026-12-03T10:00:20Z"}), datetime(2026,12,3,10,30)),
        ],
        "value STRING, timestamp TIMESTAMP",
    )
    dropped = transforms.dropped_counts(transforms.parse_dropped(dropped_raw)).collect()
    assert sum(row["dropped_events"] for row in dropped) == 2


def test_watermark_setting(spark):
    rate = spark.readStream.format("rate").option("rowsPerSecond", 1).load()
    raw = rate.select(
        F.lit(json.dumps({
            "event_id": "watermark",
            "event_type": "PushEvent",
            "repo": "a/b",
            "is_bot": False,
            "is_star": False,
            "created_at": "2026-12-03T10:00:00Z",
        })).alias("value"),
        F.col("timestamp"),
    )
    parsed = transforms.parse_kept(raw)
    assert __import__("config").WATERMARK_MIN == 10
    plan = parsed._jdf.queryExecution().analyzed().toString()
    assert "EventTimeWatermark" in plan
    assert "10 minutes" in plan
