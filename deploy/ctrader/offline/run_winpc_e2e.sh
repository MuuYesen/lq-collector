#!/usr/bin/env bash
# WinPC offline acceptance: relay late-ready and disconnect-recovery (pytest + optional accept.py).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
IMAGE="${COLLECTOR_IMAGE:?set COLLECTOR_IMAGE e.g. leafquant/collector:main-REV}"
export PYTHONPATH=/app
echo "=== image: $IMAGE ==="
CID=$(docker --context lq-winpc run -d --entrypoint sleep "$IMAGE" 600)
trap 'docker --context lq-winpc rm -f "$CID" >/dev/null' EXIT
docker --context lq-winpc cp "$ROOT/tests/test_nautilus_session.py" "$CID:/tmp/test_nautilus_session.py"
docker --context lq-winpc exec "$CID" bash -c \
  'pip install -q pytest && PYTHONPATH=/app python -m pytest /tmp/test_nautilus_session.py -q'
echo "=== collector image pytest green ==="
PYTHONPATH="$ROOT/bridge" python3 -m pytest "$ROOT/tests/test_mt5_history_path.py" -q
RELEASE="$ROOT/deploy/ctrader/release"
PYTHONPATH="$RELEASE" python3 -m pytest "$RELEASE/tests/test_outbox_quarantine.py" "$RELEASE/tests/test_nautilus_cutover_quarantine.py" -q
echo "=== release + wire pytest green ==="
if [[ -n "${ACCEPT_ROOT:-}" && -f "$ACCEPT_ROOT/customer/accept.py" ]]; then
  echo "=== customer accept (configure ACCEPT_ROOT + runtime env on WinPC) ==="
  python3 "$ACCEPT_ROOT/customer/accept.py"
fi