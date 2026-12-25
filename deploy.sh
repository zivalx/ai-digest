#!/usr/bin/env bash
# Run ON the server, from /opt/ai-digest:  /opt/ai-digest/deploy.sh
# TLS, basic auth and backups live in the ops repo (/opt/zivalx-ops); this only updates the app.
#
# The collectors library (the "connectors" package) comes from the tag pinned in
# backend/requirements.txt; the image build downloads it. No collectors checkout is needed.
#
# Environment (all optional):
#   DEPLOY_NO_PULL=1     do not git pull
#   CORP_CA              local-only, behind a TLS-inspecting proxy: path of a corporate root CA,
#                        passed to the image build as the BuildKit secret `corp_ca` (never copied
#                        into an image). Unset on the server = the plain build.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_DIR="${SCRIPT_DIR}"
COMPOSE="docker compose -f docker-compose.prod.yml"
ZBACKUP="/opt/zivalx-ops/backup/zbackup"
DUMP_DIR="/var/backups/ai-digest"

cd "${APP_DIR}"

if [ "${DEPLOY_NO_PULL:-0}" != "1" ] && [ -d "${APP_DIR}/.git" ]; then
    echo "==> Pulling latest code"
    git pull --ff-only
fi

echo "==> Checking the edge network"
if ! docker network inspect edge >/dev/null 2>&1; then
    echo "ERROR: docker network 'edge' does not exist." >&2
    echo "       Bring up the ops edge first: docker compose -f /opt/zivalx-ops/edge/compose.yml up -d" >&2
    exit 1
fi

if [ ! -f "${APP_DIR}/.env" ]; then
    echo "ERROR: ${APP_DIR}/.env is missing: copy .env.example and fill it in (mode 0600)." >&2
    exit 1
fi

echo "==> Pre-deploy database dump"
if [ "$(docker inspect -f '{{.State.Running}}' ai-digest-db 2>/dev/null || true)" != "true" ]; then
    echo "    ai-digest-db is not running yet (first deploy?) - skipping the dump"
elif [ -x "${ZBACKUP}" ]; then
    "${ZBACKUP}" dump ai-digest
else
    mkdir -p "${DUMP_DIR}"
    dump_file="${DUMP_DIR}/predeploy-$(date +%F-%H%M).dump"
    if ! docker exec ai-digest-db sh -c 'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc' > "${dump_file}"; then
        rm -f "${dump_file}"
        echo "ERROR: pre-deploy dump failed; not deploying" >&2
        exit 1
    fi
    echo "    wrote ${dump_file}"
fi

echo "==> Building and starting services (the first build downloads Node and Python packages)"
if [ -n "${CORP_CA:-}" ]; then
    # RUN --mount (the corp_ca secret) requires BuildKit.
    export DOCKER_BUILDKIT=1
    docker build --secret id=corp_ca,src="${CORP_CA}" -f backend/Dockerfile -t ai-digest-digest .
    ${COMPOSE} up -d # the image just built carries the name compose expects: no second build
else
    ${COMPOSE} up -d --build
fi

echo "==> Waiting for deep health..."
for _ in $(seq 1 90); do
    if docker exec ai-digest-app python -c "import urllib.request; urllib.request.urlopen('http://localhost:8001/health/deep')" >/dev/null 2>&1; then
        echo "==> Healthy"
        exit 0
    fi
    sleep 2
done

echo "==> WARNING: deep health not passing after 180s - check logs:" >&2
echo "    cd ${APP_DIR} && ${COMPOSE} logs --tail=50 digest" >&2
exit 1
