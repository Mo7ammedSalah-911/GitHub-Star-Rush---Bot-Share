"""Fixture-driven checks for the Spark transformation functions."""

import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark" / "app"))
sys.path.insert(0, str(ROOT / "scripts"))

import transforms
from expected_counts import apply_nifi_rules


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("transform-fixture-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def fixture_messages(spark, messages):
    rows = [(json.dumps(message), None) for message in messages]
    return spark.createDataFrame(rows, "value STRING, timestamp TIMESTAMP")


def fixture_transform_results(spark):
    events = json.loads((ROOT / "tests" / "fixtures" / "sample_events.json").read_text())
    kept, dropped = apply_nifi_rules(events)
    kept_df = transforms.parse_kept(fixture_messages(spark, kept))
    dropped_df = transforms.parse_dropped(fixture_messages(spark, dropped))

    bot = transforms.bot_share(kept_df)
    stars = transforms.star_counts(kept_df)
    mix = transforms.event_mix(kept_df)
    dropped_counts = transforms.dropped_counts(dropped_df)
    totals = {
        "kept": bot.agg(F.sum("total_events")).first()[0],
        "bots": bot.agg(F.sum("bot_events")).first()[0],
        "stars": mix.where("event_type = 'WatchEvent'").agg(F.sum("events")).first()[0],
        "dropped": dropped_counts.agg(F.sum("dropped_events")).first()[0],
    }
    best_repo = (
        stars.groupBy("repo")
        .agg(F.max("star_count").alias("star_count"))
        .orderBy(F.desc("star_count"))
        .first()
    )
    return totals, best_repo["repo"]


def test_sample_fixture_transform_counts(spark):
    totals, best_repo = fixture_transform_results(spark)
    assert totals == {"kept": 18, "bots": 3, "stars": 8, "dropped": 5}
    assert best_repo == "demo-org/rocket-ui"
    print("[OK] Spark fixture transforms: kept=18 bots=3 stars=8 dropped=5 top=demo-org/rocket-ui")


def main():
    spark_session = (
        SparkSession.builder.master("local[2]")
        .appName("transform-fixture-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark_session.sparkContext.setLogLevel("ERROR")
    try:
        totals, best_repo = fixture_transform_results(spark_session)
        passed = totals == {"kept": 18, "bots": 3, "stars": 8, "dropped": 5} and best_repo == "demo-org/rocket-ui"
        print(f"[{'OK' if passed else 'FAIL'}] Spark fixture transforms: {totals}, top={best_repo}")
        if not passed:
            raise SystemExit(1)
    finally:
        spark_session.stop()


if __name__ == "__main__":
    main()
