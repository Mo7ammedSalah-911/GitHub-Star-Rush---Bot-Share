#!/usr/bin/env bash
# =============================================================================
# start_all.sh - starts the whole GitHub Star Rush project while preserving data.
#
#   NiFi -> Kafka -> Spark Streaming -> Spark Thrift Server -> Superset
#
# Usage (from the project root, the folder that has docker-compose.yml):
#   bash start_all.sh            # start/reconcile services and KEEP existing data
#   bash start_all.sh --keep     # same safe behavior, stated explicitly
#   bash start_all.sh --clean    # destructive reset; requires typing YES
#   bash start_all.sh --no-logs  # do not follow the Spark console at the end
# =============================================================================
set -u
export MSYS_NO_PATHCONV=1

CLEAN=0
FOLLOW_LOGS=1
for arg in "$@"; do
  case "$arg" in
    --keep)    CLEAN=0 ;;
    --clean)   CLEAN=1 ;;
    --no-logs) FOLLOW_LOGS=0 ;;
    -h|--help) sed -n '2,12p' "$0"; exit 0 ;;
    *) echo "Unknown option: $arg"; exit 2 ;;
  esac
done

# ---------- colours ----------
if [ -t 1 ]; then
  G="\033[1;32m"; R="\033[1;31m"; Y="\033[1;33m"; B="\033[1;34m"; N="\033[0m"
else
  G=""; R=""; Y=""; B=""; N=""
fi
step() { echo -e "\n${B}==> $1${N}"; }
ok()   { echo -e "${G}  ✔ $1${N}"; }
warn() { echo -e "${Y}  ! $1${N}"; }
fail() { echo -e "${R}  ✘ $1${N}"; exit 1; }

# Always work from the folder where this script lives
cd "$(dirname "$0")" || exit 1

if [ "$CLEAN" -eq 1 ]; then
  cat <<'NOTICE'
WARNING: --clean will delete project state:
  Docker volumes: github-star-rush_kafka-data, github-star-rush_nifi-conf,
    github-star-rush_nifi-state, github-star-rush_nifi-flowfile,
    github-star-rush_nifi-content, github-star-rush_nifi-provenance,
    github-star-rush_nifi-database, github-star-rush_superset-home
    and anonymous volumes attached to project containers.
  Host-generated contents of checkpoints/ (except .gitkeep and
    archive-kafka-recreated-20261220/), data/nifi_out/kept/,
    data/nifi_out/dropped/, data/kafka_out/, and data/output/
    (except .gitkeep and archive-kafka-recreated-20261220/).
  Project containers will be stopped and removed.
data/recorded/, docs/evidence/, and both protected archive folders are kept.
NOTICE
  read -r -p 'Type YES to continue with this destructive reset: ' confirmation
  if [ "$confirmation" != "YES" ]; then
    echo "Clean cancelled; no project state was changed."
    exit 2
  fi
fi

# ---------- 1. checks ----------
step "1/7  Checking requirements"
if [ ! -f .env ]; then
  [ -f .env.example ] || fail ".env.example not found."
  cp .env.example .env || fail "Could not create .env from .env.example."
  ok "Created .env from .env.example"
fi
command -v docker >/dev/null 2>&1 || fail "Docker is not installed."
docker info >/dev/null 2>&1       || fail "Docker is not running. Start Docker Desktop first."
if docker compose version >/dev/null 2>&1; then
  DC="docker compose"
elif command -v docker-compose >/dev/null 2>&1; then
  DC="docker-compose"
else
  fail "docker compose is not available."
fi
[ -f docker-compose.yml ] || fail "docker-compose.yml not found. Run this script from the project root."
ok "Docker is ready ($DC)"

if [ -f .env ]; then
  ok ".env found"
else
  warn ".env not found - default values will be used"
fi
if [ -f .env ] && ! grep -q '^STAR_WINDOW_MIN=' .env; then
  warn "STAR_WINDOW_MIN is not in .env (default 60 is used)"
fi
if ! grep -q 'data/recorded' docker-compose.yml; then
  warn "docker-compose.yml has no './data/recorded:/data/recorded' volume in the nifi service."
  warn "NiFi cannot save the raw GitHub files until you add it."
fi

# ---------- 2. folders ----------
step "2/7  Preparing folders without touching stored files"
mkdir -p data/input data/recorded data/nifi_out/kept data/nifi_out/dropped data/kafka_out data/output checkpoints nifi/flow-export
chmod 777 data data/input data/recorded data/nifi_out/kept data/nifi_out/dropped data/kafka_out data/output checkpoints nifi/flow-export 2>/dev/null || warn "Could not update folder permissions; check Docker bind-mount access."
ok "data/input  data/recorded  data/nifi_out  data/kafka_out  data/output  checkpoints  nifi/flow-export"

# ---------- 3. optional clean ----------
step "3/7  Preserving existing containers and data by default"
if [ "$CLEAN" -eq 1 ]; then
  $DC down -v --remove-orphans
  find checkpoints -mindepth 1 -maxdepth 1 ! -name .gitkeep ! -name archive-kafka-recreated-20261220 -exec rm -rf -- {} +
  find data/nifi_out/kept data/nifi_out/dropped data/kafka_out -mindepth 1 -maxdepth 1 ! -name .gitkeep -exec rm -rf -- {} +
  find data/output -mindepth 1 -maxdepth 1 ! -name .gitkeep ! -name archive-kafka-recreated-20261220 -exec rm -rf -- {} +
  ok "Confirmed clean reset completed; protected archives were kept"
else
  ok "No containers, volumes, checkpoints, or generated data will be removed"
fi

# ---------- 4. build and start ----------
step "4/7  Building and starting all services (first time can take several minutes)"
$DC up -d --build || fail "docker compose up failed. Run: $DC logs --tail=50"
ok "Services started"

# ---------- helpers ----------
wait_for_log() {   # wait_for_log <service> <text> <max_seconds>
  local service="$1" text="$2" max="$3" waited=0
  while [ "$waited" -lt "$max" ]; do
    if $DC logs --no-color --tail=200 "$service" 2>/dev/null | grep -Eq "$text"; then
      return 0
    fi
    sleep 5; waited=$((waited + 5))
    printf "."
  done
  echo
  return 1
}

# ---------- 5. NiFi flow ----------
step "5/7  Waiting for NiFi to build the flow (3-5 minutes)"
if wait_for_log nifi-deployer "Done. Open NiFi|Nothing to do" 600; then
  echo; ok "NiFi flow is ready"
else
  warn "NiFi flow is not ready yet. Check:  $DC logs nifi-deployer | tail -30"
fi

# ---------- 6. Spark + Superset ----------
step "6/7  Waiting for Spark"
if wait_for_log spark "streaming queries running" 300; then
  echo; ok "Spark streaming queries are running"
else
  warn "Spark is not ready yet. Check:  $DC logs --tail=50 spark"
fi

step "     Waiting for the Superset dashboard"
if wait_for_log superset-setup "DONE" 600; then
  echo; ok "Superset dashboard created"
else
  warn "Dashboard not ready yet. Check:  $DC logs superset-setup | tail -30"
fi

# ---------- 7. summary ----------
step "7/7  Status"
$DC ps
echo
echo -e "${G}=====================  READY  =====================${N}"
echo "  NiFi      : http://localhost:8080/nifi"
echo "  Superset  : http://localhost:8088/superset/dashboard/github-star-rush/   (credentials in .env)"
echo "  Spark UI  : http://localhost:4040"
echo
echo
echo "  Docker ports (host -> container):"
$DC ps --format '    {{.Service}}: {{.Ports}}' 2>/dev/null | grep -E 'kafka|nifi|spark|superset' | grep -v 'deployer\|setup\|init'
echo
echo "  Raw GitHub files : data/recorded/"
echo "  CSV snapshots    : data/output/"
echo "  Spark console    : $DC logs -f --tail=0 spark"
echo "  Stop everything  : $DC down"
echo -e "${G}===================================================${N}"

if [ "$FOLLOW_LOGS" -eq 1 ]; then
  echo
  echo "Following the Spark console now (Ctrl+C only stops the view, the project keeps running)..."
  $DC logs -f --tail=0 spark
fi