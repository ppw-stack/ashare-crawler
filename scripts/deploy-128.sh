#!/usr/bin/env bash
set -euo pipefail

# 一键部署/更新 ashare-crawler 生产环境到 Unraid (192.168.0.128)
# 用法:
#   ./scripts/deploy-128.sh              # 仅同步代码并重建启动容器
#   ./scripts/deploy-128.sh --seed-data  # 首次部署：停止生产 -> 备份数据 -> 迁移本地 data/docker-test/ -> 重建容器
#   （失败或中断时 EXIT trap 会自动拉起被停止的本地/生产容器；备份位于
#    ${REMOTE_BACKUP}/data-<timestamp>，可用 cp -a 回滚）
#   生产密钥可持久化在远端 app/.env（建议 chmod 600）；本机未设置同名
#   变量时沿用该文件，rsync 不会覆盖或删除它。

HOST="${DEPLOY_HOST:-root@192.168.0.128}"
SSH_KEY="${DEPLOY_SSH_KEY:-$HOME/.ssh/id_unraid}"
REMOTE_BASE="/mnt/user/appdata/ashare-crawler"
REMOTE_APP="${REMOTE_BASE}/app"
REMOTE_DATA="${REMOTE_BASE}/data"
REMOTE_MIHOMO="${REMOTE_BASE}/mihomo"
REMOTE_BACKUP="${REMOTE_BASE}/backups"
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

# Local overrides are passed as leading KEY=VALUE assignments on the remote
# command line rather than argv so they do not appear in `ps`. A variable that
# is unset locally is omitted so Compose uses the remote app's .env; a variable
# set to an empty string is still passed so it overrides (clears) the value
# persisted there.
build_remote_command() {
  local key
  local override_keys=(
    ASHARE_XUEQIU_COOKIE
    ASHARE_THS_COOKIE
    ASHARE_PROXY_URL
    ASHARE_PROXY_URLS
    ASHARE_PROXY_PROVIDERS
    ASHARE_PROXY_FALLBACK_DIRECT
    ASHARE_CLASH_SUB_URL
    ASHARE_CLASH_SECRET
    ASHARE_CLASH_SLOT_COUNT
    ASHARE_CLASH_MAX_SLOTS
    ASHARE_CLASH_NODE_FILTER
    ASHARE_CLASH_NODE_EXCLUDE_FILTER
  )
  printf 'cd %s &&' "$(shell_quote "$REMOTE_APP")"
  printf ' ASHARE_PROD_PORT=%s' "$(shell_quote "$PROD_PORT")"
  for key in "${override_keys[@]}"; do
    if [[ -n "${!key+x}" ]]; then
      printf ' %s=%s' "$key" "$(shell_quote "${!key}")"
    fi
  done
  printf ' docker compose -f docker-compose.prod.yml up -d --force-recreate\n'
}

# Being sourced (e.g. by tests) only defines the helpers above; it never deploys.
if [[ "${BASH_SOURCE[0]}" != "$0" ]]; then
  return 0
fi

# Optional cookies for supplementary sources (Xueqiu / THS). When local
# overrides are unset, values persisted in the remote app's .env are used.
if [[ -z "${ASHARE_XUEQIU_COOKIE+x}" ]]; then
  echo "INFO: Local ASHARE_XUEQIU_COOKIE is not set; using the remote .env value if configured."
fi
if [[ -z "${ASHARE_THS_COOKIE+x}" ]]; then
  echo "INFO: Local ASHARE_THS_COOKIE is not set; using the remote .env value if configured."
fi

echo "==> [1/4] Preparing remote directories on ${HOST}..."
ssh "${SSH_OPTS[@]}" "$HOST" "mkdir -p $(shell_quote "$REMOTE_APP") $(shell_quote "$REMOTE_DATA") $(shell_quote "$REMOTE_MIHOMO") $(shell_quote "$REMOTE_BACKUP")"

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
PARTIAL_BACKUP_DIR=""
restart_containers() {
  if [[ -n "$PARTIAL_BACKUP_DIR" ]]; then
    echo "==> Removing incomplete backup ${PARTIAL_BACKUP_DIR} on ${HOST}..."
    ssh "${SSH_OPTS[@]}" "$HOST" "rm -rf -- $(shell_quote "$PARTIAL_BACKUP_DIR")" || true
    PARTIAL_BACKUP_DIR=""
  fi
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

    # Prune stale .partial remnants and old backups BEFORE creating the new one
    # so peak disk usage stays at 3 copies (2 retained old + 1 new). Sort by
    # actual directory mtime rather than lexical name so mixed local/UTC names
    # from earlier runs cannot invert retention order.
    echo "==> Pruning old backups under ${REMOTE_BACKUP} to leave room for the new one..."
    if ! ssh "${SSH_OPTS[@]}" "$HOST" "cd $(shell_quote "$REMOTE_BACKUP") && find . -maxdepth 1 -mindepth 1 -type d -name 'data-*.partial' -exec rm -rf -- {} + && find . -maxdepth 1 -mindepth 1 -type d -name 'data-*' ! -name '*.partial' -printf '%T@ %f\n' | sort -n | head -n -2 | cut -d' ' -f2- | xargs -r rm -rf --"; then
      echo "WARN: Failed to prune old backups under ${REMOTE_BACKUP}; continuing."
    fi

    # Back up the production data directory (including DuckDB) into a .partial
    # staging dir first, update its mtime, and atomically rename on completion
    # so an interrupted copy can never be mistaken for a complete rollback point.
    # UTC timestamp avoids local TZ/DST skew; EXIT trap cleans up .partial and
    # restarts prod on any failure.
    ts="$(date -u +%Y%m%d-%H%M%S)"
    backup_dir="${REMOTE_BACKUP}/data-${ts}"
    partial_backup_dir="${backup_dir}.partial"
    PARTIAL_BACKUP_DIR="$partial_backup_dir"
    echo "==> Backing up ${REMOTE_DATA} to ${backup_dir} ..."
    ssh "${SSH_OPTS[@]}" "$HOST" "mkdir -p $(shell_quote "$partial_backup_dir") && cp -a $(shell_quote "$REMOTE_DATA")/. $(shell_quote "$partial_backup_dir")/ && touch $(shell_quote "$partial_backup_dir") && mv -T $(shell_quote "$partial_backup_dir") $(shell_quote "$backup_dir")"
    PARTIAL_BACKUP_DIR=""

    rsync -az \
      -e "ssh ${SSH_OPTS[*]}" \
      data/docker-test/ "${HOST}:${REMOTE_DATA}/"
    echo "==> Data seeded. Rollback: ssh ${HOST} 'cd $(shell_quote "$REMOTE_APP") && docker compose -f docker-compose.prod.yml stop && cp -a $(shell_quote "$backup_dir")/. $(shell_quote "$REMOTE_DATA")/ && docker compose -f docker-compose.prod.yml start'"
  else
    echo "WARN: data/docker-test/ not found, skipping data seed."
  fi
fi

echo "==> [3.75/4] Starting production container on ${HOST}..."
# See build_remote_command above for how local overrides are passed.
build_remote_command | ssh "${SSH_OPTS[@]}" "$HOST" "bash -s"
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
