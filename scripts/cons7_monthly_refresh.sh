#!/bin/bash
# cons7 月度增量重导（cron: 每月 7 日 07:17 Asia/Shanghai；2026-11-06 P1 立线）
# 幂等：目标月已存在 → no-op 退出 0。失败 → 飞书告警。
set -u
export TZ=Asia/Shanghai
SCRIPT="/data/fmdata/scripts/cons7_monthly_refresh.py"
LOG="/data/fmdata/logs/cons7_monthly_refresh.log"
mkdir -p "$(dirname "$LOG")"
echo "=== $(date '+%F %T %Z') start ===" >> "$LOG"
if python3 "$SCRIPT" "$@" >> "$LOG" 2>&1; then
  echo "=== $(date '+%F %T %Z') ok ===" >> "$LOG"
else
  rc=$?
  echo "=== $(date '+%F %T %Z') FAIL rc=$rc ===" >> "$LOG"
  "$HOME/.openclaw/scripts/send_feishu_alert.sh" "cons7 月度重导失败" "$(tail -8 "$LOG")" warning
  exit "$rc"
fi
