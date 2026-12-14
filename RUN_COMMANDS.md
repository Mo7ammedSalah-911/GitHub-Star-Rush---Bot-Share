# GitHub Star Rush - Run Commands

Run commands from the repository root, the directory containing `docker-compose.yml`.

## 1. Requirements

- Docker Desktop or Docker Engine must be running, with `docker compose`.
- About 8 GB of free RAM is recommended.
- Internet access is needed to pull images and, with `LIVE_SOURCE=on`, to read GitHub.
- On Windows, use Git Bash configured for Docker Desktop, or WSL with Docker Desktop WSL integration
  enabled, for the Bash scripts. Check that `docker info` in Bash and PowerShell reports the same
  Docker server; otherwise the shells control separate Docker engines. The Docker commands also work
  directly in PowerShell.

## 2. Prepare folders

### Linux / macOS / WSL / Git Bash

```bash
mkdir -p data/input data/recorded data/nifi_out/kept data/nifi_out/dropped data/kafka_out data/output checkpoints nifi/flow-export
chmod -R 777 data checkpoints nifi/flow-export
```

### Windows PowerShell

```powershell
@(
  "data/input", "data/recorded", "data/nifi_out/kept", "data/nifi_out/dropped",
  "data/kafka_out", "data/output", "checkpoints", "nifi/flow-export"
) | ForEach-Object { New-Item -ItemType Directory -Force $_ | Out-Null }
@(".\data", ".\checkpoints", ".\nifi\flow-export") |
  ForEach-Object { icacls $_ /grant "$($env:USERNAME):(OI)(CI)F" /T }
```

`icacls` grants the current Windows user full access to the host folders mounted by Docker.

## 3. Run each tool alone

Start tools in this order: **Kafka and topics → Kafka UI (optional) → NiFi → Spark → Superset**.
`kafka-init` waits for healthy Kafka and creates the topics. `nifi-deployer` waits for healthy NiFi
and successful `kafka-init`. Spark waits for `kafka-init`. Superset's setup task waits for healthy
Superset and also needs Spark's Thrift Server at `spark:10000`.

### Kafka and topics (`kafka`, `kafka-init`)

No prior project service is required. Kafka must be healthy before its topic initializer completes.
The host broker address is `localhost:9092`; Kafka has no web page or login.

| Action | Linux / macOS / WSL / Git Bash | Windows PowerShell |
|---|---|---|
| Start | `docker compose up -d kafka kafka-init` | `docker compose up -d kafka kafka-init` |
| Check | `docker compose ps --all kafka kafka-init`<br>`docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list` | `docker compose ps --all kafka kafka-init`<br>`docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list` |
| Logs | `docker compose logs -f kafka kafka-init` | `docker compose logs -f kafka kafka-init` |
| Stop | `docker compose stop kafka kafka-init` | `docker compose stop kafka kafka-init` |
| Restart | `docker compose restart kafka`<br>`docker compose up -d kafka-init` | `docker compose restart kafka`<br>`docker compose up -d kafka-init` |

Expected topics are `github-stars` and `github-dropped`. `kafka-init` exits successfully after creating them.

### Kafka UI (`kafka-ui`)

Kafka must be healthy first. UI link: <http://localhost:8081> (no login).

| Action | Linux / macOS / WSL / Git Bash | Windows PowerShell |
|---|---|---|
| Start | `docker compose up -d kafka kafka-ui` | `docker compose up -d kafka kafka-ui` |
| Check | `docker compose ps kafka kafka-ui`<br>`curl -I http://localhost:8081` | `docker compose ps kafka kafka-ui`<br>`curl.exe -I http://localhost:8081` |
| Logs | `docker compose logs -f kafka-ui` | `docker compose logs -f kafka-ui` |
| Stop | `docker compose stop kafka-ui` | `docker compose stop kafka-ui` |
| Restart | `docker compose restart kafka-ui` | `docker compose restart kafka-ui` |

### NiFi (`nifi`, `nifi-deployer`)

Kafka and successful `kafka-init` must be available before `nifi-deployer` can build the flow.
NiFi link: <http://localhost:8080/nifi> (no login). NiFi can take several minutes to become healthy.

| Action | Linux / macOS / WSL / Git Bash | Windows PowerShell |
|---|---|---|
| Start | `docker compose up -d kafka kafka-init nifi nifi-deployer` | `docker compose up -d kafka kafka-init nifi nifi-deployer` |
| Check | `docker compose ps --all kafka kafka-init nifi nifi-deployer`<br>`curl -I http://localhost:8080/nifi` | `docker compose ps --all kafka kafka-init nifi nifi-deployer`<br>`curl.exe -I http://localhost:8080/nifi` |
| Logs | `docker compose logs -f nifi nifi-deployer` | `docker compose logs -f nifi nifi-deployer` |
| Stop | `docker compose stop nifi nifi-deployer` | `docker compose stop nifi nifi-deployer` |
| Restart | `docker compose restart nifi`<br>`docker compose run --rm nifi-deployer` | `docker compose restart nifi`<br>`docker compose run --rm nifi-deployer` |

`nifi-deployer` is a one-shot task and normally exits with code 0 after building the 17-processor
flow. It is safe to run again; an existing flow is left unchanged.

### Spark (streaming job and Thrift Server, `spark`)

Kafka and successful `kafka-init` must be available first. Spark UI: <http://localhost:4040>.
Thrift Server address: `localhost:10000` (SQL protocol; no login).

| Action | Linux / macOS / WSL / Git Bash | Windows PowerShell |
|---|---|---|
| Start | `docker compose up -d kafka kafka-init spark` | `docker compose up -d kafka kafka-init spark` |
| Check | `docker compose ps spark`<br>`curl -I http://localhost:4040` | `docker compose ps spark`<br>`curl.exe -I http://localhost:4040` |
| Logs | `docker compose logs -f --tail=0 spark` | `docker compose logs -f --tail=0 spark` |
| Stop | `docker compose stop spark` | `docker compose stop spark` |
| Restart | `docker compose restart spark` | `docker compose restart spark` |

Port `10000` is a Thrift endpoint, not HTTP; use a Thrift SQL client to check it rather than `curl`.

### Superset (`superset`, `superset-setup`)

Start Spark and its Thrift Server first. Superset dashboard:
<http://localhost:8088/superset/dashboard/github-star-rush/> (login: `admin`, password: `admin`).

| Action | Linux / macOS / WSL / Git Bash | Windows PowerShell |
|---|---|---|
| Start | `docker compose up -d superset superset-setup` | `docker compose up -d superset superset-setup` |
| Check | `docker compose ps --all superset superset-setup`<br>`curl -I http://localhost:8088/superset/dashboard/github-star-rush/` | `docker compose ps --all superset superset-setup`<br>`curl.exe -I http://localhost:8088/superset/dashboard/github-star-rush/` |
| Logs | `docker compose logs -f superset superset-setup` | `docker compose logs -f superset superset-setup` |
| Stop | `docker compose stop superset superset-setup` | `docker compose stop superset superset-setup` |
| Restart | `docker compose restart superset`<br>`docker compose run --rm superset-setup` | `docker compose restart superset`<br>`docker compose run --rm superset-setup` |

`superset-setup` is a one-shot task. Wait for `DONE` in its logs; it creates 10 datasets and 16 charts.

## 4. Run the full project from scratch

### Linux / macOS / WSL / Git Bash - recommended

```bash
bash start_all.sh
```

This performs the clean start and follows Spark logs. Press `Ctrl+C` to stop following logs; containers
continue running. Use `bash start_all.sh --no-logs` if you want the script to return to the prompt.

### Windows PowerShell - recommended

Run from PowerShell with WSL Docker Desktop integration enabled. The empty temporary Docker config
avoids a Windows credential-helper `exec format error` in WSL; these images are public.

```powershell
bash -c 'mkdir -p /tmp/gsr-docker-config; printf "{}" > /tmp/gsr-docker-config/config.json; export DOCKER_CONFIG=/tmp/gsr-docker-config; bash start_all.sh'
```

From Git Bash configured for Docker Desktop, run `bash start_all.sh`.

### Manual clean start - Linux / macOS / WSL / Git Bash

```bash
mkdir -p data/input data/recorded data/nifi_out/kept data/nifi_out/dropped data/kafka_out data/output checkpoints nifi/flow-export
chmod -R 777 data checkpoints nifi/flow-export
docker compose down -v --remove-orphans
rm -rf checkpoints/*
find data/nifi_out/kept data/nifi_out/dropped data/kafka_out data/output -mindepth 1 -not -name .gitkeep -delete
docker compose up -d --build
docker compose ps --all
```

Compose starts prerequisites according to `depends_on`: Kafka/topics first, then NiFi and Spark;
Superset's setup runs after Superset is healthy and waits for Spark.

### Manual clean start - Windows PowerShell

```powershell
@(
  "data/input", "data/recorded", "data/nifi_out/kept", "data/nifi_out/dropped",
  "data/kafka_out", "data/output", "checkpoints", "nifi/flow-export"
) | ForEach-Object { New-Item -ItemType Directory -Force $_ | Out-Null }
@(".\data", ".\checkpoints", ".\nifi\flow-export") |
  ForEach-Object { icacls $_ /grant "$($env:USERNAME):(OI)(CI)F" /T }
docker compose down -v --remove-orphans
@(".\checkpoints", ".\data\nifi_out\kept", ".\data\nifi_out\dropped", ".\data\kafka_out", ".\data\output") |
  ForEach-Object {
    Get-ChildItem $_ -Force -ErrorAction SilentlyContinue |
      Where-Object { $_.Name -ne ".gitkeep" } |
      Remove-Item -Recurse -Force
  }
docker compose up -d --build
docker compose ps --all
```

## 5. Second terminal for live tables

Keep the project running in the first terminal. In a second terminal, from the project root:

### Linux / macOS / WSL / Git Bash

```bash
docker compose logs -f --tail=0 spark
```

### Windows PowerShell

```powershell
docker compose logs -f --tail=0 spark
```

Press `Ctrl+C` to end the log view only; this does not stop the containers.

## 6. Send input data and use offline mode

NiFi `GetFile` reads JSON files from `data/input/` and removes each file after reading.
The saved fixture is `tests/fixtures/sample_events.json`.

### Linux / macOS / WSL / Git Bash

```bash
cp data/recorded/*.json data/input/
cp tests/fixtures/sample_events.json data/input/
python3 scripts/send_input.py --file tests/fixtures/sample_events.json
```

### Windows PowerShell

```powershell
Copy-Item data/recorded/*.json data/input/
Copy-Item tests/fixtures/sample_events.json data/input/
python scripts/send_input.py --file tests/fixtures/sample_events.json
```

### Enter one event directly in Kafka

Linux / macOS / WSL / Git Bash:

```bash
bash scripts/add_event.sh
```

Windows PowerShell:

```powershell
.\scripts\add_event.ps1
```

The interactive tool asks for one field at a time, previews the exact Kafka JSON, then sends it
with `event_id` as the Kafka key. It checks that `gsr-kafka` and both topics are ready first.
The live NiFi GitHub flow keeps running in parallel. Direct events **skip NiFi**, so they do not
go through its duplicate check or allow-list filter; choose unique event IDs yourself. The tool
never asks for or sends an actor login.
For `created_at`, enter only the UTC date (`yyyy-MM-dd`); the current UTC time is added automatically.

Non-interactive one-event test:

```bash
python3 scripts/hand_input.py --quick
```

```powershell
python scripts/hand_input.py --quick
```

Use `python3 scripts/hand_input.py --help` (PowerShell: `python scripts/hand_input.py --help`)
for the colorized command help.

For the menu, run `python3 scripts/send_input.py` (Linux etc.) or `python scripts/send_input.py`
(PowerShell). For one typed event use `--hand-made`.

To switch to offline fixture mode, change `LIVE_SOURCE=on` to `LIVE_SOURCE=off` in `.env`, clean-start
the project so the flow is built with the live processor disabled, then copy the fixture into input.
Change it back to `LIVE_SOURCE=on` and clean-start again to restore live polling. The NiFi flow is built
once and keeps its settings in a Docker volume, so changing `.env` alone does not change an existing flow.

Linux / macOS / WSL / Git Bash:

```bash
sed -i.bak 's/^LIVE_SOURCE=.*/LIVE_SOURCE=off/' .env
rm .env.bak
bash start_all.sh
cp tests/fixtures/sample_events.json data/input/
```

Windows PowerShell:

```powershell
(Get-Content .env -Raw) -replace '(?m)^LIVE_SOURCE=.*$', 'LIVE_SOURCE=off' | Set-Content .env -NoNewline
bash start_all.sh
Copy-Item tests/fixtures/sample_events.json data/input/
```

## 7. Check Kafka messages

Kafka must be running and topics initialized. The scripts show messages and topic offsets.

### Linux / macOS / WSL / Git Bash

```bash
sh scripts/check_kafka.sh github-stars 10
sh scripts/check_kafka.sh github-dropped 10
```

### Windows PowerShell

```powershell
bash scripts/check_kafka.sh github-stars 10
bash scripts/check_kafka.sh github-dropped 10
```

## 8. Run the tests

Run the direct-input unit tests:

```bash
python3 tests/test_hand_input.py
```

```powershell
python tests/test_hand_input.py
```

Run the Spark transform test in the running Spark container:

### Linux / macOS / WSL / Git Bash

```bash
docker compose exec spark /opt/spark/bin/spark-submit /opt/tests/test_transforms.py
```

### Windows PowerShell

```powershell
docker compose exec spark /opt/spark/bin/spark-submit /opt/tests/test_transforms.py
```

The Thrift link test runs on the host and requires Java 17 or 21 plus `pyspark==4.1.3`,
`pyhive==0.7.0`, and `thrift==0.16.0`.

Linux / macOS / WSL / Git Bash:

```bash
python3 -m pip install pyspark==4.1.3 pyhive==0.7.0 thrift==0.16.0
python3 tests/test_thrift_link.py
```

Windows PowerShell:

```powershell
py -m pip install pyspark==4.1.3 pyhive==0.7.0 thrift==0.16.0
py tests/test_thrift_link.py
```

## 9. Stop, restart, and full reset

Stop containers but keep volumes and data:

```bash
docker compose down
```

Restart services with their prerequisites:

```bash
docker compose up -d
```

Completely reset using the repository script (removes Compose volumes, checkpoints, input files, and
generated output files):

Linux / macOS / WSL / Git Bash:

```bash
sh scripts/reset.sh
```

Windows PowerShell (with Bash available):

```powershell
bash scripts/reset.sh
```

For WSL, Docker Desktop WSL integration must be enabled so this script resets the same engine as
PowerShell Docker commands.

After reset, start with `bash start_all.sh` or the manual clean start in section 4.
If you run only `docker compose down -v` manually, also remove old `checkpoints/` before starting
against the newly empty Kafka volume.

## 10. Localhost links and logins

| Tool | Address | Login |
|---|---|---|
| Kafka broker | `localhost:9092` (Kafka protocol, not an HTTP page) | None |
| Kafka UI | <http://localhost:8081> | None |
| NiFi | <http://localhost:8080/nifi> | None |
| Spark UI | <http://localhost:4040> | None |
| Spark Thrift Server | `localhost:10000` (Thrift SQL protocol, not an HTTP page) | None |
| Superset dashboard | <http://localhost:8088/superset/dashboard/github-star-rush/> | `admin` / `admin` |

## 11. Troubleshooting

| Problem | What to do |
|---|---|
| WSL Bash and PowerShell show different Docker containers | Enable Docker Desktop WSL integration for the distro used by Bash, then compare `docker info` in both shells. |
| Port already in use (`8080`, `8081`, `9092`, `4040`, `10000`, or `8088`) | Stop the other program using that port, then start the project again. |
| NiFi starts slowly or its page does not open | Wait 3-5 minutes and check `docker compose logs --tail=50 nifi`. |
| Dashboard is empty | Check that Kafka has messages, Spark is running, and `superset-setup` completed; inspect `docker compose logs --tail=100 spark superset-setup`. |
| Permission denied for mounted folders | Re-run the prepare-folder commands in section 2. On Linux/macOS/WSL use `chmod -R 777 data checkpoints nifi/flow-export`. |
| Spark has stale checkpoints after Kafka was reset | Remove checkpoint files before restarting. `bash start_all.sh` and `scripts/reset.sh` handle the clean reset. |
| `data/input/` is empty | Normal with `LIVE_SOURCE=on`; otherwise copy a saved JSON file or the fixture there. NiFi removes files after reading them. |
| NiFi flow changes do not appear | The flow is persistent in a Docker volume. Use a clean start (`bash start_all.sh`) to rebuild it. |
