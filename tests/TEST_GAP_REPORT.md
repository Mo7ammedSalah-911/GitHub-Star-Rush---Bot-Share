# Test Gap Report

## Coverage audit

| Testable item | Status | Evidence |
|---|---|---|
| `spark/app/transforms.py: parse_kept` | Covered | `test_transforms_edge_cases.py`, `test_transforms.py`, `test_windows_and_watermark.py` |
| `spark/app/transforms.py: parse_dropped` | Covered | `test_transforms_edge_cases.py`, `test_transforms.py` |
| `spark/app/transforms.py: star_counts` | Covered | `test_transforms.py`, `test_windows_and_watermark.py` |
| `spark/app/transforms.py: star_totals` | Partly | Function exists but no focused assertion |
| `spark/app/transforms.py: repo_activity` | Partly | Existing implementation exercised only in edge empty-data case |
| `spark/app/transforms.py: bot_share` | Covered | `test_transforms.py`, `test_windows_and_watermark.py` |
| `spark/app/transforms.py: event_mix` | Covered | `test_transforms.py`, `test_windows_and_watermark.py` |
| `spark/app/transforms.py: dropped_counts` | Covered | `test_transforms.py`, `test_transforms_edge_cases.py` |
| `spark/app/config.py` settings | Covered | `test_config.py` |
| NiFi allow-list and routing rules | Covered | `test_nifi_rules.py`, `test_2_filter.py` |
| NiFi duplicate rule | Covered | `test_nifi_rules.py`, `test_nifi_flow_definition.py` |
| NiFi bot detection suffix rule | Covered | `test_nifi_rules.py` |
| NiFi kept/dropped JSON keys | Covered | `test_nifi_rules.py`, `test_privacy_no_login.py` |
| NiFi flow processor count/types/services | Covered | `test_nifi_flow_definition.py` |
| NiFi Cache Server port 4557 | Covered | `test_nifi_flow_definition.py` |
| NiFi DetectDuplicate age-off | Covered | `test_nifi_flow_definition.py` |
| Docker Kafka 3/1 partition topics | Covered | `test_project_consistency.py`, `test_3_kafka.py` |
| Docker service ports | Covered | `test_project_consistency.py` |
| Docker Spark package version | Covered | `test_project_consistency.py` |
| Dashboard 10 datasets | Covered | `test_superset_dashboard.py` |
| Dashboard 16 charts | Partly | Script declares 16 chart entries; no live Superset API test yet |
| Dashboard slug and refresh | Covered | `test_superset_dashboard.py` |
| Superset dataset global-temp views | Covered | `test_superset_dashboard.py` |
| `scripts/expected_counts.py` | Covered | `test_nifi_rules.py`, course test 4 |
| `scripts/hand_input.py` | Covered | `test_hand_input.py` |
| `scripts/send_input.py` | Covered | `test_send_input.py` |
| `scripts/reset.sh` | Partly | Syntax checked; behavior depends on Docker |
| `scripts/save_fallback.sh` | Missing | No dedicated test |
| `scripts/check_kafka.sh` | Covered | course test 3 |
| `scripts/export_kafka.sh` | Missing | No dedicated test |
| `scripts/add_event.sh` | Missing | No dedicated test |
| `scripts/watch_tables.sh` | Missing | No dedicated test |
| Kafka/ NiFi course source test | Partly | `test_1_source.py` Docker API test exists but requires running stack |
| Course filter test | Covered | `test_2_filter.py` plus fixture cases |
| Course Kafka test | Covered | `test_3_kafka.py` |
| Course end-to-end test | Partly | `test_4_end_to_end.py` checks plain-Python counts; live CSV/Thrift/console agreement remains Docker verification |
| Course restart test | Partly | `test_5_restart.py` saves real restart explanation but needs running Docker actions added during execution |
| Course back-pressure test | Partly | `test_6_backpressure.py` sets/restores threshold; queue-drain assertions require live run |

## Real bugs and inconsistencies

- `.env` is tracked by Git and contains default credentials and `SUPERSET_SECRET_KEY=student-project-secret-key-change-me-0123456789`. It is suitable only for local demo use.
- `is_bot` detection is case-sensitive and only recognizes an exact lowercase suffix `[bot]`; uppercase suffixes such as `[BOT]` are treated as human in the NiFi expression and Python rule.
- The repository layout and file list have to stay synchronized manually; the consistency test now checks the known README paths.
- `test_thrift_link.py` uses a fixed port and a 5-second blind sleep; it can still be flaky on slow machines.
- The project has cached Spark/Ivy dependencies and generated data in the workspace; these are build artifacts, not test sources.

## Files created

- `tests/test_config.py`
- `tests/test_nifi_rules.py`
- `tests/test_nifi_flow_definition.py`
- `tests/test_privacy_no_login.py`
- `tests/test_project_consistency.py`
- `tests/test_superset_dashboard.py`
- `tests/test_transforms_edge_cases.py`
- `tests/test_windows_and_watermark.py`
- `tests/fixtures/filter_cases.json`
- `tests/course/common.py`
- `tests/course/test_1_source.py` through `test_6_backpressure.py`
- `tests/course/run_all.sh`
- `tests/course/README.md`
- `tests/run_all.sh`
- `requirements-test.txt`
- `.github/workflows/tests.yml`
