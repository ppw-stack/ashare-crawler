#!/usr/bin/env bash
set -euo pipefail

# 一键部署/更新 ashare-crawler 生产环境到 Unraid (192.168.0.128)
# 用法:
#   ./scripts/deploy-128.sh              # 仅同步代码并重建启动容器
#   ./scripts/deploy-128.sh --seed-data  # 首次部署：停止生产 -> 备份数据 -> 迁移本地 data/docker-test/ -> 重建容器
#   （失败或中断时 EXIT trap 会自动拉起被停止的本地/生产容器；备份位于
#    ${REMOTE_BACKUP}/data-<timestamp>，可用 cp -a 回滚）

HOST="${DEPLOY_HOST:-root@192.168.0.128}"
SSH_KEY="${DEPLOY_SSH_KEY:-$HOME/.ssh/id_unraid}"
REMOTE_BASE="/mnt/user/appdata/ashare-crawler"
REMOTE_APP="${REMOTE_BASE}/app"
REMOTE_DATA="${REMOTE_BASE}/data"
REMOTE_BACKUP="${REMOTE_BASE}/backups"
PROD_PORT="${ASHARE_PROD_PORT:-8093}"
SEED_DATA=false

if [[ "${1:-}" == "--seed-data" ]]; then
  SEED_DATA=true
fi

SSH_OPTS=(-i "$SSH_KEY" -o IdentitiesOnly=yes -o StrictHostKeyChecking=accept-new)

# Required credentials: fail fast instead of silently starting prod with empty cookies.
: "${ASHARE_XUEQIU_COOKIE:?ASHARE_XUEQIU_COOKIE is required}"
: "${ASHARE_THS_COOKIE:?ASHARE_THS_COOKIE is required}"

shell_quote() {
  local value=${1//\'/\'\\\'\'}
  printf "'%s'" "$value"
}

echo "==> [1/4] Preparing remote directories on ${HOST}..."
ssh "${SSH_OPTS[@]}" "$HOST" "mkdir -p $(shell_quote "$REMOTE_APP") $(shell_quote "$REMOTE_DATA") $(shell_quote "$REMOTE_BACKUP")"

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

LOCAL_STOPPED=false
PROD_STOPPED=false
restart_containers() {
  if [[ "$LOCAL_STOPPED" == "true" ]]; then
    echo "==> Restarting local test container..."
    docker compose start ashare-crawler || true
    LOCAL_STOPPED=false
  fi
  if [[ "$PROD_STOPPED" == "true" ]]; then
    echo "==> Restarting production container on ${HOST}..."
    ssh "${SSH_OPTS[@]}" "$HOST" "cd $(shell_quote "$REMOTE_APP") && docker compose -f docker-compose.prod.yml start" || true
    PROD_STOPPED=false
  fi
}
trap restart_containers EXIT

if [[ "$SEED_DATA" == "true" && -d "data/docker-test" ]]; then
  # Stop local test container briefly so DuckDB flushes WAL cleanly before copying.
  if docker compose stop ashare-crawler >/dev/null 2>&1; then
    LOCAL_STOPPED=true
  fi
fi

echo "==> [3/4] Building linux/amd64 image locally and loading onto ${HOST}..."
docker buildx build --platform linux/amd64 -t ashare-crawler:prod --load .
docker save ashare-crawler:prod | gzip | ssh "${SSH_OPTS[@]}" "$HOST" "gunzip | docker load"

if [[ "$SEED_DATA" == "true" ]]; then
  echo "==> [3.5/4] Seeding initial data from data/docker-test/ ..."
  if [[ -d "data/docker-test" ]]; then
    # Stop the remote production container only now, right before its data
    # directory is replaced, so build/transfer time is not downtime.
    ssh "${SSH_OPTS[@]}" "$HOST" "cd $(shell_quote "$REMOTE_APP") && docker compose -f docker-compose.prod.yml stop"
    PROD_STOPPED=true

    # Prune old backups BEFORE creating the new one so peak disk usage stays at
    # 3 copies (2 retained old + 1 new), and the fresh backup can never be
    # pruned itself. The trap restarts prod on any failure.
    echo "==> Pruning old backups under ${REMOTE_BACKUP} to leave room for the new one..."
    if ! ssh "${SSH_OPTS[@]}" "$HOST" "cd $(shell_quote "$REMOTE_BACKUP") && ls -1d data-* 2>/dev/null | sort | head -n -2 | xargs -r rm -rf --"; then
      echo "WARN: Failed to prune old backups under ${REMOTE_BACKUP}; continuing."
    fi

    # Back up the production data directory (including DuckDB) so a partial or
    # rejected sync can be rolled back. UTC timestamp avoids local TZ/DST skew.
    # A failed backup aborts before rsync, and the trap restarts prod.
    ts="$(date -u +%Y%m%d-%H%M%S)"
    backup_dir="${REMOTE_BACKUP}/data-${ts}"
    echo "==> Backing up ${REMOTE_DATA} to ${backup_dir} ..."
    ssh "${SSH_OPTS[@]}" "$HOST" "mkdir -p $(shell_quote "$backup_dir") && cp -a $(shell_quote "$REMOTE_DATA")/. $(shell_quote "$backup_dir")/"

    rsync -az \
      -e "ssh ${SSH_OPTS[*]}" \
      data/docker-test/ "${HOST}:${REMOTE_DATA}/"
    echo "==> Data seeded. Rollback: ssh ${HOST} 'cd $(shell_quote "$REMOTE_APP") && docker compose -f docker-compose.prod.yml stop && cp -a $(shell_quote "$backup_dir")/. $(shell_quote "$REMOTE_DATA")/ && docker compose -f docker-compose.prod.yml start'"
  else
    echo "WARN: data/docker-test/ not found, skipping data seed."
  fi
fi

echo "==> [3.75/4] Starting production container on ${HOST}..."
# Pass secrets via ssh stdin rather than argv so they do not appear in `ps`.
{
  printf 'cd %s && ASHARE_PROD_PORT=%s ASHARE_XUEQIU_COOKIE=%s ASHARE_THS_COOKIE=%s ASHARE_PROXY_URL=%s docker compose -f docker-compose.prod.yml up -d --force-recreate\n' \
    "$(shell_quote "$REMOTE_APP")" \
    "$(shell_quote "$PROD_PORT")" \
    "$(shell_quote "${ASHARE_XUEQIU_COOKIE:?ASHARE_XUEQIU_COOKIE is required}")" \
    "$(shell_quote "${ASHARE_THS_COOKIE:?ASHARE_THS_COOKIE is required}")" \
    "$(shell_quote "${ASHARE_PROXY_URL:-}")"
} | ssh "${SSH_OPTS[@]}" "$HOST" "bash -s"
PROD_STOPPED=false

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
