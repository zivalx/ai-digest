#!/usr/bin/env bash
# Install (or re-install) the ai-digest daily runner as a launchd user agent on this Mac.
#
#   backend/scripts/mac/install.sh \
#     --python /path/to/ai-digest/.venv/bin/python \
#     --database-url postgresql+asyncpg://user@localhost:5432/ai_digest \
#     --trender-base-url https://trender.example \
#     --token-file ~/.config/ai-digest/trender-ingest-token \
#     --telegram-session /path/to/telegram \
#     --hour 6 --minute 0 [--sources "*"] [--log-dir ~/Library/Logs/ai-digest] [--print]
#     [--collectors-src /path/to/collectors/collectors/src]
#
# --collectors-src is a local override (sets PYTHONPATH to a collectors checkout). Without it the
# runner uses the connectors version pinned in requirements.txt, installed in the --python venv.
#
# --print renders the plist to stdout and changes nothing (no file written, no launchctl).
# Without it the plist goes to ~/Library/LaunchAgents/<label>.plist (mode 600) and is loaded
# with launchctl. The token file is only referenced by path, never read here; the runner
# reads its first line. Undo with uninstall.sh.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEMPLATE="${SCRIPT_DIR}/ai-digest-daily-runner.plist.template"

LABEL="com.zivalx.ai-digest.daily-runner"
BACKEND_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
PYTHON=""
COLLECTORS_SRC=""
DATABASE_URL_ARG=""
TRENDER_BASE_URL_ARG=""
TOKEN_FILE=""
TELEGRAM_SESSION=""
LOG_DIR_ARG="${HOME}/Library/Logs/ai-digest"
SOURCES="*"
HOUR="6"
MINUTE="0"
PRINT_ONLY=0

usage() { sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//'; }
die() { echo "install.sh: $*" >&2; exit 2; }

while [ $# -gt 0 ]; do
  case "$1" in
    --python) PYTHON="${2:?}"; shift 2 ;;
    --collectors-src) COLLECTORS_SRC="${2:?}"; shift 2 ;;
    --database-url) DATABASE_URL_ARG="${2:?}"; shift 2 ;;
    --trender-base-url) TRENDER_BASE_URL_ARG="${2:?}"; shift 2 ;;
    --token-file) TOKEN_FILE="${2:?}"; shift 2 ;;
    --telegram-session) TELEGRAM_SESSION="${2:?}"; shift 2 ;;
    --log-dir) LOG_DIR_ARG="${2:?}"; shift 2 ;;
    --sources) SOURCES="${2:?}"; shift 2 ;;
    --hour) HOUR="${2:?}"; shift 2 ;;
    --minute) MINUTE="${2:?}"; shift 2 ;;
    --backend-dir) BACKEND_DIR="${2:?}"; shift 2 ;;
    --label) LABEL="${2:?}"; shift 2 ;;
    --print|--dry-run) PRINT_ONLY=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown option: $1 (see --help)" ;;
  esac
done

[ -n "$PYTHON" ] || die "--python is required (the ai-digest virtualenv's python)"
[ -x "$PYTHON" ] || die "--python $PYTHON is not executable"
[ -n "$DATABASE_URL_ARG" ] || die "--database-url is required"
[ -n "$TRENDER_BASE_URL_ARG" ] || die "--trender-base-url is required"
[ -n "$TOKEN_FILE" ] || die "--token-file is required (a file whose first line is TRENDER_INGEST_TOKEN)"
[[ "$HOUR" =~ ^[0-9]+$ ]] && [ "$HOUR" -le 23 ] || die "--hour must be 0-23"
[[ "$MINUTE" =~ ^[0-9]+$ ]] && [ "$MINUTE" -le 59 ] || die "--minute must be 0-59"
[ -f "${BACKEND_DIR}/src/daily_runner.py" ] || die "${BACKEND_DIR} is not ai-digest's backend directory"
if [ ! -f "$TOKEN_FILE" ]; then
  echo "install.sh: warning: token file $TOKEN_FILE does not exist yet" >&2
elif [ -n "$(find "$TOKEN_FILE" -perm +077 2>/dev/null)" ]; then
  echo "install.sh: warning: $TOKEN_FILE is readable by others; chmod 600 it" >&2
fi

# launchd starts jobs with a bare PATH: add the directories of the Claude Code CLI (extraction
# with LLM_PROVIDERS=claude_code) and of Homebrew tools the collectors call (yt-dlp, ffmpeg).
PATH_VALUE="/usr/bin:/bin:/usr/sbin:/sbin"
for dir in /usr/local/bin /opt/homebrew/bin; do
  [ -d "$dir" ] && PATH_VALUE="${dir}:${PATH_VALUE}"
done
if CLAUDE_BIN="$(command -v claude 2>/dev/null)"; then
  PATH_VALUE="$(dirname "$CLAUDE_BIN"):${PATH_VALUE}"
else
  echo "install.sh: warning: the claude CLI is not on PATH; extraction (claude_code) will fail" >&2
fi

render() {
  LABEL="$LABEL" PYTHON="$PYTHON" BACKEND_DIR="$BACKEND_DIR" HOUR="$((10#$HOUR))" \
  MINUTE="$((10#$MINUTE))" PATH_VALUE="$PATH_VALUE" PYTHONPATH_VALUE="$COLLECTORS_SRC" \
  DATABASE_URL="$DATABASE_URL_ARG" TRENDER_BASE_URL="$TRENDER_BASE_URL_ARG" \
  TOKEN_FILE="$TOKEN_FILE" TELEGRAM_SESSION_PATH="$TELEGRAM_SESSION" SOURCES="$SOURCES" \
  LOG_DIR="$LOG_DIR_ARG" "$PYTHON" -I -c '
import os, string, sys
from xml.sax.saxutils import escape
keys = ["LABEL", "PYTHON", "BACKEND_DIR", "HOUR", "MINUTE", "PATH_VALUE", "PYTHONPATH_VALUE",
        "DATABASE_URL", "TRENDER_BASE_URL", "TOKEN_FILE", "TELEGRAM_SESSION_PATH", "SOURCES",
        "LOG_DIR"]
template = string.Template(open(sys.argv[1], encoding="utf-8").read())
sys.stdout.write(template.substitute({k: escape(os.environ[k]) for k in keys}))
' "$TEMPLATE"
}

if [ "$PRINT_ONLY" -eq 1 ]; then
  render
  exit 0
fi

AGENTS_DIR="${HOME}/Library/LaunchAgents"
PLIST="${AGENTS_DIR}/${LABEL}.plist"
mkdir -p "$AGENTS_DIR" "$LOG_DIR_ARG"
umask 077
render > "${PLIST}.tmp"
plutil -lint "${PLIST}.tmp" >/dev/null
mv "${PLIST}.tmp" "$PLIST"
chmod 600 "$PLIST"

DOMAIN="gui/$(id -u)"
launchctl bootout "${DOMAIN}/${LABEL}" 2>/dev/null || true
launchctl bootstrap "$DOMAIN" "$PLIST"
echo "Installed ${LABEL}: daily at $(printf '%02d:%02d' "$((10#$HOUR))" "$((10#$MINUTE))"), plist ${PLIST}"
echo "Run it once now:  launchctl kickstart ${DOMAIN}/${LABEL}"
echo "Logs:             ${LOG_DIR_ARG}"
