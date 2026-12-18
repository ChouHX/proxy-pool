#!/usr/bin/env bash
# 单容器启动：抓取/测活/Web(server.py) + 地区中转网关(gateway.py)
# 全部用环境变量配置，默认：面板 8787，地区网关 10808
set -euo pipefail

BIND="${BIND:-0.0.0.0}"
PORT="${PORT:-8787}"
GATEWAY_PORT="${GATEWAY_PORT:-10808}"
POOL_DB="${POOL_DB:-/app/data/pool.db}"

srv_args=(--bind "$BIND" --port "$PORT")
[ -n "${TOKEN:-}" ] && srv_args+=(--token "$TOKEN")
[ "${API_PUBLIC:-0}" = "1" ] && srv_args+=(--api-public)
[ "${RUN_NOW:-0}" = "1" ] && srv_args+=(--run-now)
[ "${NO_SCHEDULER:-0}" = "1" ] && srv_args+=(--no-scheduler)

gw_args=(--bind "$BIND" --port "$GATEWAY_PORT" --db "$POOL_DB")
# 网关密钥默认从 DB 的 settings.gateway_key 热读取；GATEWAY_KEY 仅在 DB 未配置时兜底
[ -n "${GATEWAY_KEY:-}" ] && gw_args+=(--key "$GATEWAY_KEY")

mkdir -p "$(dirname "$POOL_DB")"

echo "[entrypoint] server.py  -> ${BIND}:${PORT}  (db=${POOL_DB})"
python3 server.py "${srv_args[@]}" &
SRV=$!

# 等数据库就绪（server.py 会建表/补齐设置项），再起网关
for _ in $(seq 1 50); do
  [ -f "$POOL_DB" ] && break
  sleep 0.2
done

echo "[entrypoint] gateway.py -> ${BIND}:${GATEWAY_PORT}"
python3 gateway.py "${gw_args[@]}" &
GW=$!

stop_all() {
  kill -TERM "$SRV" "$GW" 2>/dev/null || true
  wait 2>/dev/null || true
  exit 0
}
trap stop_all SIGTERM SIGINT

# 任一进程退出就整体退出（交给容器 restart 策略重启）
set +e
wait -n "$SRV" "$GW"
rc=$?
echo "[entrypoint] 有进程退出（rc=$rc），停止容器内其余进程"
stop_all
