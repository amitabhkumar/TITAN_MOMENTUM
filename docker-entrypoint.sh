#!/bin/sh
set -eu

Xvfb :99 -screen 0 1366x768x24 -nolisten tcp >/tmp/xvfb.log 2>&1 &
XVFB_PID=$!
sleep 2

if ! kill -0 "$XVFB_PID" 2>/dev/null; then
  echo "FATAL: Xvfb failed to start:" >&2
  cat /tmp/xvfb.log >&2 || true
  exit 1
fi

export DISPLAY=:99
export PLAYWRIGHT_HEADLESS=false

set +e
python -m titan.cli "$@"
RC=$?
set -e

kill "$XVFB_PID" 2>/dev/null || true
exit "$RC"
