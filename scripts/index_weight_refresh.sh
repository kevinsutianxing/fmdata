#!/bin/bash
# index_weight_000{300,905,852}_full.csv 月度增量刷新
# cron: 每月 6 日 07:07 Asia/Shanghai (2026-11-06 P1 遗留收口; cons7 月度重导 7 日 07:17 依赖本产物)
# 幂等: 刚结束月已在三文件 → no-op 退出 0。失败 → 飞书告警, 不静默。
set -u
export TZ=Asia/Shanghai
PY="$HOME/fmdata/store/scripts/refresh_index_weight_full.py"
LOG="$HOME/.openclaw/logs/index_weight_refresh.log"
mkdir -p "$(dirname "$LOG")"
TOKEN=$(grep -m1 '^TUSHARE_TOKEN=' "$HOME/fmdata/.env" | cut -d= -f2-)
echo "=== $(date '+%F %T %Z') start ===" >> "$LOG"
if [ -n "$TOKEN" ] && TUSHARE_TOKEN="$TOKEN" python3 "$PY" "$@" >> "$LOG" 2>&1; then
  echo "=== $(date '+%F %T %Z') ok ===" >> "$LOG"
else
  rc=$?
  [ -z "$TOKEN" ] && rc=2 && echo "[FAIL] TUSHARE_TOKEN 未在 ~/fmdata/.env 找到" >> "$LOG"
  echo "=== $(date '+%F %T %Z') FAIL rc=$rc ===" >> "$LOG"
  "$HOME/.openclaw/scripts/send_feishu_alert.sh" "index_weight 月度刷新失败" "$(tail -8 "$LOG")"
  exit "$rc"
fi
