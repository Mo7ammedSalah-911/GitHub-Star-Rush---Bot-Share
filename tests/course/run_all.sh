#!/usr/bin/env bash
set -u

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
ONLY=""
NO_RESET=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --only)
      ONLY="$2"
      shift 2
      ;;
    --no-reset)
      NO_RESET=1
      shift
      ;;
    *)
      echo "Unknown argument: $1"
      exit 2
      ;;
  esac
done

tests=(test_1_source.py test_2_filter.py test_3_kafka.py test_4_end_to_end.py test_5_restart.py test_6_backpressure.py)
start=$(date +%s)
results=()

run_test() {
  local file="$1"
  local name="$2"
  if [[ "$NO_RESET" -eq 0 ]]; then
    if ! PYTHONPATH="$ROOT/tests/course${PYTHONPATH:+:$PYTHONPATH}" \
      python -c "from common import reset_course_inputs; reset_course_inputs()"; then
      results+=("$name|FAIL")
      return
    fi
  fi
  if python -m pytest -q "$ROOT/tests/course/$file"; then
    results+=("$name|OK")
  else
    results+=("$name|FAIL")
  fi
  # The course conftest waits for Kafka, NiFi, and Spark Thrift before pytest exits.
}

if [[ -n "$ONLY" ]]; then
  if [[ "$ONLY" =~ ^[1-6]$ ]]; then
    run_test "${tests[$((ONLY-1))]}" "Course $ONLY"
  else
    echo "Invalid --only value: $ONLY"
    exit 2
  fi
else
  for i in {1..6}; do
    run_test "${tests[$((i-1))]}" "Course $i"
  done
fi

echo
printf "%-12s %s\n" "TEST" "RESULT"
for row in "${results[@]}"; do
  printf "%-12s [%s]\n" "${row%%|*}" "${row##*|}"
done
elapsed=$(( $(date +%s) - start ))
echo "Total time: ${elapsed}s"

for row in "${results[@]}"; do
  [[ "${row##*|}" == "OK" ]] || exit 1
done
