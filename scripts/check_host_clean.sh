#!/usr/bin/env bash
set -u

echo "Host Docker test cleanup audit (read-only)"
echo "Repo: $(cd "$(dirname "$0")/.." && pwd)"
echo

found=0
check_path() {
  if [ -e "$1" ]; then
    echo "FOUND $1"
    found=1
  fi
}

for path in \
  "$HOME/.cache/pip" \
  /tmp/spark-* \
  /tmp/blockmgr-* \
  /tmp/pytest-of-* \
  /tmp/cleanup_quarantine_*; do
  # Glob the known cache/temp prefixes without recursively deleting anything.
  for match in $path; do
    [ "$match" = "$path" ] || check_path "$match"
  done
done

check_path "$(cd "$(dirname "$0")/.." && pwd)/.pytest_cache"

for package in pyspark pytest pyhive thrift thrift-sasl sasl requests py4j; do
  if command -v python >/dev/null 2>&1; then
    python -c "import importlib.util,sys; sys.exit(0 if importlib.util.find_spec('$package') else 1)" >/dev/null 2>&1
    if [ $? -eq 0 ]; then
      echo "HOST_PACKAGE $package"
      found=1
    fi
  fi
done

if [ "$found" -eq 0 ]; then
  echo "No known test leftovers reported."
else
  echo "Review each item above. This script never deletes."
fi
