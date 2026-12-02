#!/usr/bin/env bash
# Stop and remove the ai-digest daily runner launchd agent (installed by install.sh).
#
#   backend/scripts/mac/uninstall.sh [--label com.zivalx.ai-digest.daily-runner]
#
# Leaves the run logs, the database and the token file alone.
set -euo pipefail

LABEL="com.zivalx.ai-digest.daily-runner"
while [ $# -gt 0 ]; do
  case "$1" in
    --label) LABEL="${2:?}"; shift 2 ;;
    -h|--help) sed -n '2,6p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "uninstall.sh: unknown option: $1" >&2; exit 2 ;;
  esac
done

PLIST="${HOME}/Library/LaunchAgents/${LABEL}.plist"
launchctl bootout "gui/$(id -u)/${LABEL}" 2>/dev/null || true
if [ -f "$PLIST" ]; then
  rm -f "$PLIST"
  echo "Removed ${LABEL} (${PLIST})"
else
  echo "${LABEL} was not installed (no ${PLIST})"
fi
