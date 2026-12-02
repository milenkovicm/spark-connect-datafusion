#!/usr/bin/env bash
# Build the server, run the PySpark compatibility suite and the function probe, and write
# pytests/reports/GAPS.md.
#
#   scripts/run_compat.sh                 # everything
#   scripts/run_compat.sh -k functions    # extra args are passed to pytest
#   SPARK_REMOTE=sc://host:15002 scripts/run_compat.sh   # use a running server instead
#   PROFILE=release scripts/run_compat.sh
set -uo pipefail

cd "$(dirname "$0")/.."
CRATE_DIR=$(pwd)
PY="$CRATE_DIR/.venv/bin/python"
PROFILE=${PROFILE:-debug}
REPORTS="$CRATE_DIR/pytests/reports"
mkdir -p "$REPORTS"

export SPARK_HOME=${SPARK_HOME:-/nonexistent-spark-home}  # pyspark-client 4.3 workaround

if [[ ! -x "$PY" ]]; then
  echo "missing $PY - create it with: uv venv .venv && uv pip install --python .venv/bin/python -r pytests/requirements-test.txt" >&2
  exit 2
fi

if [[ -z "${SPARK_REMOTE:-}" ]]; then
  if [[ "$PROFILE" == "release" ]]; then cargo build --release || exit 2; else cargo build || exit 2; fi
  export SCDF_BIN="$CRATE_DIR/target/$PROFILE/spark-connect-datafusion"
fi

# 1. pytest suite (starts its own server unless SPARK_REMOTE is set)
"$PY" -m pytest pytests "$@"
status=$?

# 2. function probe against a dedicated server
if [[ -z "${SPARK_REMOTE:-}" ]]; then
  port=$("$PY" -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
  "$SCDF_BIN" --port "$port" --spark-version "$("$PY" -c 'import pyspark; print(pyspark.__version__)')" \
    >"$REPORTS/probe-server.log" 2>&1 &
  server_pid=$!
  trap 'kill $server_pid 2>/dev/null' EXIT
  for _ in $(seq 1 100); do nc -z 127.0.0.1 "$port" 2>/dev/null && break; sleep 0.2; done
  remote="sc://127.0.0.1:$port"
else
  remote="$SPARK_REMOTE"
fi
"$PY" scripts/probe_functions.py --remote "$remote" --out "$REPORTS/functions.json"

# 3. report
"$PY" scripts/gap_report.py
echo "report: $REPORTS/GAPS.md"
exit $status
