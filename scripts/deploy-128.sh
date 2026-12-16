#!/usr/bin/env bash
set -euo pipefail

# 一键部署/更新 ashare-crawler 生产环境到 Unraid (192.168.0.128)
# 用法:
#   ./scripts/deploy-128.sh              # 仅同步代码并重建启动容器
#   ./scripts/deploy-128.sh --seed-data  # 首次部署：同时迁移本地 data/docker-test/

HOST="${DEPLOY_HOST:-root@192.168.0.128}"
SSH_KEY="${DEPLOY_SSH_KEY:-$HOME/.ssh/id_unraid}"
REMOTE_BASE="/mnt/user/appdata/ashare-crawler"
REMOTE_APP="${REMOTE_BASE}/app"
REMOTE_DATA="${REMOTE_BASE}/data"
PROD_PORT="${ASHARE_PROD_PORT:-8093}"
SEED_DATA=false

if [[ "${1:-}" == "--seed-data" ]]; then
  SEED_DATA=true
fi

SSH_OPTS=(-i "$SSH_KEY" -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new)

shell_quote() {
  local value=${1//\'/\'\\\'\'}
  printf "'%s'" "$value"
}

echo "==> [1/4] Preparing remote directories on ${HOST}..."
ssh "${SSH_OPTS[@]}" "$HOST" "mkdir -p '${REMOTE_APP}' '${REMOTE_DATA}'"

echo "==> [2/4] Syncing source code to ${REMOTE_APP}..."
rsync -az --delete \
  -e "ssh ${SSH_OPTS[*]}" \
  --exclude '.git/' \
  --exclude '.venv/' \
  --exclude 'data/' \
  --exclude '__pycache__/' \
  --exclude '.pytest_cache/' \
  --exclude '.mypy_cache/' \
  --exclude '.ruff_cache/' \
  --exclude '.coverage' \
  --exclude '.env' \
  ./ "${HOST}:${REMOTE_APP}/"

if [[ "$SEED_DATA" == "true" ]]; then
  echo "==> [2.5/4] Seeding initial data from data/docker-test/ ..."
  if [[ -d "data/docker-test" ]]; then
    # Stop local test container briefly so DuckDB flushes WAL cleanly
    LOCAL_STOPPED=false
    if docker compose stop ashare-crawler >/dev/null 2>&1; then
      LOCAL_STOPPED=true
    fi
    restart_local() {
      if [[ "$LOCAL_STOPPED" == "true" ]]; then
        echo "==> Restarting local test container..."
        docker compose start ashare-crawler || true
        LOCAL_STOPPED=false
      fi
    }
    trap restart_local EXIT
    rsync -az \
      -e "ssh ${SSH_OPTS[*]}" \
      data/docker-test/ "${HOST}:${REMOTE_DATA}/"
    restart_local
    trap - EXIT
  else
    echo "WARN: data/docker-test/ not found, skipping data seed."
  fi
fi

echo "==> [3/4] Building linux/amd64 image locally and loading onto ${HOST}..."
docker buildx build --platform linux/amd64 -t ashare-crawler:prod --load .
docker save ashare-crawler:prod | gzip | ssh "${SSH_OPTS[@]}" "$HOST" "gunzip | docker load"

echo "==> [3.5/4] Starting production container on ${HOST}..."
REMOTE_ENV="ASHARE_PROD_PORT=$(shell_quote "$PROD_PORT") ASHARE_XUEQIU_COOKIE=$(shell_quote "${ASHARE_XUEQIU_COOKIE:-}") ASHARE_THS_COOKIE=$(shell_quote "${ASHARE_THS_COOKIE:-}") ASHARE_PROXY_URL=$(shell_quote "${ASHARE_PROXY_URL:-}")"
ssh "${SSH_OPTS[@]}" "$HOST" "cd $(shell_quote "$REMOTE_APP") && ${REMOTE_ENV} docker compose -f docker-compose.prod.yml up -d --force-recreate"

HEALTH_HOST="${HOST#*@}"
echo "==> [4/4] Waiting for production health check (http://${HEALTH_HOST}:${PROD_PORT}/api/health)..."
for i in $(seq 1 30); do
  if curl -fsS "http://${HEALTH_HOST}:${PROD_PORT}/api/health" >/dev/null 2>&1; then
    echo "Production is UP and HEALTHY!"
    curl -sS "http://${HEALTH_HOST}:${PROD_PORT}/api/health" && echo ""
    exit 0
  fi
  sleep 2
done

echo "ERROR: Health check timed out."
exit 1
