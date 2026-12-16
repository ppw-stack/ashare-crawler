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

SSH_OPTS=(-i "$SSH_KEY" -o IdentitiesOnly=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null)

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
    docker compose stop ashare-crawler >/dev/null 2>&1 || true
    rsync -az \
      -e "ssh ${SSH_OPTS[*]}" \
      data/docker-test/ "${HOST}:${REMOTE_DATA}/"
  else
    echo "WARN: data/docker-test/ not found, skipping data seed."
  fi
fi

echo "==> [3/4] Building linux/amd64 image locally and loading onto ${HOST}..."
docker buildx build --platform linux/amd64 -t ashare-crawler:prod --load .
docker save ashare-crawler:prod | gzip | ssh "${SSH_OPTS[@]}" "$HOST" "gunzip | docker load"

echo "==> [3.5/4] Starting production container on ${HOST}..."
ssh "${SSH_OPTS[@]}" "$HOST" "cd '${REMOTE_APP}' && ASHARE_PROD_PORT='${PROD_PORT}' docker compose -f docker-compose.prod.yml up -d --force-recreate"

echo "==> [4/4] Waiting for production health check (http://192.168.0.128:${PROD_PORT}/api/health)..."
for i in $(seq 1 30); do
  if curl -fsS "http://192.168.0.128:${PROD_PORT}/api/health" >/dev/null 2>&1; then
    echo "Production is UP and HEALTHY!"
    curl -sS "http://192.168.0.128:${PROD_PORT}/api/health" && echo ""
    exit 0
  fi
  sleep 2
done

echo "ERROR: Health check timed out."
exit 1
