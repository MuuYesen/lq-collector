#!/usr/bin/env bash
# WinPC full-stack offline gate: new collector image + relay pytest harness + optional customer accept.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
export PYTHONPATH="${ROOT}/bridge:${ROOT}/deploy/ctrader/release:${PYTHONPATH:-}"
: "${COLLECTOR_IMAGE:?set COLLECTOR_IMAGE e.g. leafquant/collector:main-REV}"
PY="${PY:-python3}"
if ! "$PY" -m pytest --version >/dev/null 2>&1; then
  PY="/tmp/lq-pytest-venv/bin/python"
fi

echo "=== 1. host regression (history-mode wire + outbox quarantine + cutover hooks) ==="
"$PY" -m pytest \
  "$ROOT/tests/test_mt5_history_path.py" \
  "$ROOT/deploy/ctrader/release/tests/test_outbox_quarantine.py" \
  "$ROOT/deploy/ctrader/release/tests/test_nautilus_cutover_quarantine.py" \
  -q

echo "=== 2. WinPC image relay scenarios (late-ready, disconnect, account recovery) ==="
export PY
"$ROOT/deploy/ctrader/offline/run_winpc_e2e.sh"

if [[ -n "${ACCEPT_ROOT:-}" && -f "$ACCEPT_ROOT/customer/accept.py" ]]; then
  echo "=== 3. customer accept stack ==="
  python3 "$ACCEPT_ROOT/customer/accept.py"
else
  echo "=== 3. skip customer accept (set ACCEPT_ROOT=/tmp/vantage-accept when relay stack is up) ==="
fi

echo "=== winpc full-stack offline gate passed ==="