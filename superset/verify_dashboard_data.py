"""Query every dashboard dataset and detect known synthetic fixture repositories."""

import os
from datetime import datetime, timezone

from pyhive import hive

from create_dashboard import DATASETS


SYNTHETIC_PREFIXES = (
    "source-",
    "filter-sample-",
    "filter-cases-",
    "kafka-",
    "end-to-end-",
    "restart-",
    "backpressure-",
)
REPO_VIEWS = {
    "star_rush": "SELECT repo FROM global_temp.star_rush",
    "top_repos": "SELECT repo FROM global_temp.top_repos",
    "top_repos_all": "SELECT repo FROM global_temp.top_repos_all",
    "hot_repos": "SELECT repo FROM global_temp.hot_repos",
}


def synthetic_value(value):
    normalized = value.lower()
    return "demo-org/" in normalized or normalized.startswith(SYNTHETIC_PREFIXES)


def main():
    connection = hive.connect(
        host=os.getenv("SPARK_HOST", "spark"),
        port=int(os.getenv("SPARK_THRIFT_PORT", "10000")),
        username="superset",
        auth="NOSASL",
    )
    failures = 0
    try:
        cursor = connection.cursor()
        for name, sql in DATASETS.items():
            cursor.execute(sql)
            rows = cursor.fetchall()
            suspicious = sum(
                any(synthetic_value(value) for value in row if isinstance(value, str))
                for row in rows
            )
            print(
                f"{'FAIL' if suspicious else 'OK'} dataset={name} "
                f"rows={len(rows)} synthetic_marker_rows={suspicious}",
                flush=True,
            )
            failures += bool(suspicious)

        for name, sql in REPO_VIEWS.items():
            cursor.execute(sql)
            rows = cursor.fetchall()
            suspicious = sum(synthetic_value(row[0]) for row in rows)
            print(
                f"{'FAIL' if suspicious else 'OK'} source_view={name} "
                f"rows={len(rows)} synthetic_marker_rows={suspicious}",
                flush=True,
            )
            failures += bool(suspicious)

        cursor.execute("SELECT MAX(window_start) FROM global_temp.event_mix")
        newest_event_window = cursor.fetchone()[0]
        if newest_event_window is None:
            age_minutes = None
        else:
            newest_event_window = newest_event_window.replace(tzinfo=timezone.utc)
            age_minutes = round(
                (datetime.now(timezone.utc) - newest_event_window).total_seconds() / 60,
                1,
            )
        print(
            f"newest_event_window_utc={newest_event_window} "
            f"age_minutes={age_minutes}",
            flush=True,
        )
    finally:
        connection.close()

    if failures:
        raise SystemExit(
            f"Found synthetic marker rows in {failures} dashboard/source queries."
        )


if __name__ == "__main__":
    main()
