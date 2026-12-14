# data/ folder

| Folder | Used by | Content |
|--------|---------|---------|
| `input/` | NiFi `GetFile` | Put GitHub events JSON files here to feed the pipeline **without internet**. NiFi reads each file once and **removes it**. |
| `recorded/` | you | Real GitHub responses saved with `sh scripts/save_fallback.sh`. Copy them to `input/` to replay. |
| `output/` | Spark | `spark_console.log` (all console tables), `top_repos.csv`, `bot_share.csv` (updated every micro-batch). |
| `nifi_out/kept/` | NiFi `PutFile` | Final kept JSON messages before Kafka. |
| `nifi_out/dropped/` | NiFi `PutFile` | Final dropped JSON messages before Kafka. |
| `kafka_out/` | `scripts/export_kafka.sh` | Complete JSONL exports of both Kafka topics. |

Replay a saved response: `cp data/recorded/*.json data/input/`
Test with the known sample: `cp tests/fixtures/sample_events.json data/input/` (see `docs/TESTING.md`).
