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
chmod 777 data data/input data/recorded data/nifi_out/kept data/nifi_out/dropped data/kafka_out data/output checkpoints nifi/flow-export
```

### Windows PowerShell

```powershell
@(
  "data/input", "data/recorded", "data/nifi_out/kept", "data/nifi_out/dropped",
  "data/kafka_out", "data/output", "checkpoints", "nifi/flow-export"
) | ForEach-Object { New-Item -ItemType Directory -Force $_ | Out-Null }
@(".\data", ".\data\input", ".\data\recorded", ".\data\nifi_out\kept", ".\data\nifi_out\dropped", ".\data\kafka_out", ".\data\output", ".\checkpoints", ".\nifi\flow-export") |
  ForEach-Object { icacls $_ /grant "$($env:USERNAME):(OI)(CI)F" }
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
bash start_all.sh --keep
```

This keeps existing state, starts/reconciles the services, and follows Spark logs. Press `Ctrl+C` to
stop following logs; containers continue running. Use `bash start_all.sh --keep --no-logs` to return
to the prompt without following logs. Destruction requires `--clean` and typing `YES`.

### Windows PowerShell - recommended

Run from PowerShell with WSL Docker Desktop integration enabled. The empty temporary Docker config
avoids a Windows credential-helper `exec format error` in WSL; these images are public.

```powershell
bash -c 'mkdir -p /tmp/gsr-docker-config; printf "{}" > /tmp/gsr-docker-config/config.json; export DOCKER_CONFIG=/tmp/gsr-docker-config; bash start_all.sh --keep'
```

From Git Bash configured for Docker Desktop, run `bash start_all.sh --keep`.

### Manual safe start - Linux / macOS / WSL / Git Bash

```bash
mkdir -p data/input data/recorded data/nifi_out/kept data/nifi_out/dropped data/kafka_out data/output checkpoints nifi/flow-export
chmod 777 data data/input data/recorded data/nifi_out/kept data/nifi_out/dropped data/kafka_out data/output checkpoints nifi/flow-export
docker compose up -d --build
docker compose ps --all
```

This does not remove volumes, checkpoints, or generated data. Compose starts Kafka/topics before
NiFi and Spark; Superset setup waits for healthy Superset and Spark.

### Manual safe start - Windows PowerShell

```powershell
@(
  "data/input", "data/recorded", "data/nifi_out/kept", "data/nifi_out/dropped",
  "data/kafka_out", "data/output", "checkpoints", "nifi/flow-export"
) | ForEach-Object { New-Item -ItemType Directory -Force $_ | Out-Null }
@(".\data", ".\data\input", ".\data\recorded", ".\data\nifi_out\kept", ".\data\nifi_out\dropped", ".\data\kafka_out", ".\data\output", ".\checkpoints", ".\nifi\flow-export") |
  ForEach-Object { icacls $_ /grant "$($env:USERNAME):(OI)(CI)F" }
docker compose up -d --build
docker compose ps --all
```

For a destructive reset only, run `bash start_all.sh --clean`, review the printed volume/file list,
and type `YES` at its prompt. Do not manually run `docker compose down -v` or delete checkpoints.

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

After a Spark restart and replay, query all dashboard datasets for known synthetic fixture
markers:

```bash
docker compose exec superset-setup python /app/verify_dashboard_data.py
```

## 6. Send input data and use offline mode

NiFi `GetFile` reads JSON files from `data/input/` and removes each file after reading.
Only put real saved GitHub responses in the production `data/input/` folder. The sample fixture
is synthetic and must be run through the isolated test stack.

### Linux / macOS / WSL / Git Bash

```bash
cp data/recorded/*.json data/input/
bash tests/course/run_isolated.sh python /opt/repo/scripts/send_input.py --file /opt/repo/tests/fixtures/sample_events.json
```

### Windows PowerShell

```powershell
Copy-Item data/recorded/*.json data/input/
bash tests/course/run_isolated.sh python /opt/repo/scripts/send_input.py --file /opt/repo/tests/fixtures/sample_events.json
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
with `event_id` as the Kafka key. It checks that Kafka, the initialized topics, NiFi, and Spark
are healthy first.
The live NiFi GitHub flow keeps running in parallel. Direct events **skip NiFi**, so they do not
go through its duplicate check or allow-list filter; choose unique event IDs yourself. The tool
never asks for or sends an actor login.
For `created_at`, enter only the UTC date (`yyyy-MM-dd`); the current UTC time is added automatically.

Non-interactive one-event test (uses the Docker tools image):

```bash
bash scripts/add_event.sh --quick
```

```powershell
.\scripts\add_event.ps1 --quick
```

Use `bash scripts/add_event.sh --help` or `.\scripts\add_event.ps1 --help` for the colorized command help.

For the menu, run `bash tests/course/run_isolated.sh python /opt/repo/scripts/send_input.py`.
For one typed event use `--hand-made`.

To switch an already-deployed NiFi flow between live and offline modes, change `LIVE_SOURCE` in
`.env`, then run `bash start_all.sh --clean` only if you intend to rebuild the persistent flow.
The script lists what it will delete and requires typing `YES`. Then copy the fixture into input.
Changing `.env` alone does not change an existing flow. The course tests use their own NiFi, Kafka,
Spark checkpoints, and output folders; they do not publish fixture data into the production topics.

Linux / macOS / WSL / Git Bash:

```bash
sed -i.bak 's/^LIVE_SOURCE=.*/LIVE_SOURCE=off/' .env
rm .env.bak
bash start_all.sh --clean
cp tests/fixtures/sample_events.json data/input/
```

Windows PowerShell:

```powershell
(Get-Content .env -Raw) -replace '(?m)^LIVE_SOURCE=.*$', 'LIVE_SOURCE=off' | Set-Content .env -NoNewline
bash start_all.sh --clean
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

Run the unit/consistency suite and then all six course integration/restart tests:

```bash
bash tests/run_all.sh
```

On Windows PowerShell, use the Docker Desktop context and Git Bash (adjust the executable path if needed):

```powershell
$env:DOCKER_CONTEXT = 'desktop-linux'
docker context show
& 'D:\Git\bin\bash.exe' tests/run_all.sh
```

Both suites use the separate `github-star-rush-tests` Compose project; the course tests use
test-only topics and isolated test data/checkpoints. To run only the course suite from Git Bash, use
`bash tests/course/run_isolated.sh`; add `--only 5` to run just the restart test.

## 9. Stop, restart, and destructive reset

Stop containers but keep volumes and data:

```bash
docker compose down
```

Restart services with their prerequisites:

```bash
docker compose up -d
```

Do not run a reset during normal operation. If a destructive reset is explicitly needed, run
`bash start_all.sh --clean`, review the printed volume/file list, and type `YES` at its prompt.
This workflow preserves the protected archive folders. Do not run `scripts/reset.sh` or manually
run `docker compose down -v`.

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
| Permission denied for mounted folders | Re-run the prepare-folder commands in section 2; avoid recursive permission changes to stored data. |
| Spark has stale checkpoints after Kafka was reset | Stop before changing state. Archive the matching checkpoints and ask before recreating Kafka volumes. |
| `data/input/` is empty | Normal with `LIVE_SOURCE=on`; otherwise copy a saved JSON file or the fixture there. NiFi removes files after reading them. |
| NiFi flow changes do not appear | The flow is persistent in a Docker volume. A clean rebuild is destructive; use `bash start_all.sh --clean` only after reviewing its prompt and backing up required state. |
