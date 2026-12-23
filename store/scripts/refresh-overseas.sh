#!/usr/bin/env bash
# 每日刷新所有 overseas recipe 数据集（VIX/原油/美债/美元指数/标普/腾讯港股/RSS）
# 起因：fmdata 无内部 recipe 调度器，update_freq:daily 只是元数据；
#       历史上只靠手动 fetch + 09:00 mtime-watchdog 告警，没人拉就 stale 3 天。
# cron: 每日 06:00 CST（盘前，09:00 watchdog 检查前先刷一遍）
set -u
KEY="fmd_admin_7e3a9c1b5d48f0a2e8c4d6f1b3a7e9c0"
FMDATA="${FMDATA_URL:-http://127.0.0.1:1934}"
RECIPES="${RECIPES_DIR:-${HOME}/fmdata/store/recipes}"
LOG="${REFRESH_OVERSEAS_LOG:-/tmp/fmdata-refresh-overseas.log}"
ts() { date '+%Y-%m-%d %H:%M:%S'; }

# 收集所有 overseas recipe（排除 _ak/_bak/_alt 备份）
mapfile -t DATASETS < <(grep -lE '^category:\s*overseas' "${RECIPES}"/*.yaml 2>/dev/null \
  | xargs -I{} basename {} .yaml 2>/dev/null \
  | grep -vE '_(ak|bak|alt)$' | sort -u   | grep -vE '^us_stock_spot$' \
  | grep -vE '^cboe_iv_surface$' \
  | grep -vE '^us_equity_kline_em$' \
  | grep -vE '^moomoo_iv_history$' \
  | grep -vE '^cboe_historical$' \
  | grep -vE '^dxy_index$')  # 20260929 摘出 us_stock_spot(东财指纹敏感改独立时段单跑); 20261107 摘出 cboe_iv_surface(weekly 已有周六06:07专用cron, 日批重复全量下载且周六与其并发读写竞争); 20261112 摘出 us_equity_kline_em(GVRM美股主源, 增量+尾窗自校验/除权日单标的重锚, 平常日~4-5min,失败面隔离, 专用cron 06:15/15:25 直跑脚本); 20261115 摘出 moomoo_iv_history(生产链在HK43+scp同步, SZ81 /fetch allowlist 拒绝, 治理跳过名单6735386已收而此处漏同步→每日假告警)；20261127 摘出 cboe_historical(专用cron 06:09/22:33直跑脚本, 经/fetch被AGENT_SCRIPT_ALLOWLIST拒绝→自11-22起每日假失败, SZ3-034)；20261127 摘出 dxy_index(广发数仓美元指数物化, 专用cron 23:30直跑脚本, 同样不经/fetch)

# No arguments retain the existing single cron. When splitting the run,
# install both the early batch and the 06:20 risk batch together.
batch=${1:-all}
case "$batch" in
  all) ;;
  early)
    rest=()
    for ds in "${DATASETS[@]}"; do
      if [ "$ds" != fred_risk_series ]; then rest+=("$ds"); fi
    done
    DATASETS=("${rest[@]}") ;;
  risk)
    [[ " ${DATASETS[*]} " == *" fred_risk_series "* ]] || exit 2
    DATASETS=(fred_risk_series) ;;
  *) exit 2 ;;
esac
[ "${#DATASETS[@]}" -gt 0 ] || { echo 'empty overseas refresh list'; exit 2; }

# 2026-11-30 (SZ3-061): fmdata 自 11-29 起对「命令退出 0 但输出文件没变」回 status=unchanged。两条港股日线的抓取脚本
# 按交易日历判「文件已到最近一个已收盘的港股交易日」时不调上游、不写盘, 天天 unchanged, 只认 ok 就天天假告警。
# 这两条改按数据日期判: 文件最新日期已到最近收盘交易日算成功(记 FRESH), 没到才算失败; 日历读不到也算失败。
hk_fresh() {  # $1=数据集名; 文件里的最新 trade_date >= 港股最近一个已收盘交易日 → 返回 0
  python3 - "$1" "${FMDATA_STORE:-/home/ubuntu/fmdata/store}" <<'PY'
import csv, datetime, sys
sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")
import trade_calendar as cal
with open(f"{sys.argv[2]}/overseas/{sys.argv[1]}.csv", newline="") as f:
    last = max(r["trade_date"] for r in csv.DictReader(f))
exp = cal.last_closed_session("HK", datetime.datetime.now(datetime.timezone.utc))
sys.exit(0 if exp and last >= exp.replace("-", "") else 1)
PY
}
accepted() {  # $1=数据集名 $2=fmdata 回的 status
  [ "$2" = "ok" ] && return 0
  [ "$2" = "unchanged" ] || return 1
  case "$1" in tencent_hk_daily|tencent_hk_daily_09988) hk_fresh "$1" ;; *) return 1 ;; esac
}

echo "[$(ts)] === overseas refresh START (${#DATASETS[@]} datasets) ===" >> "$LOG"
ok=0; fail=0; failed=""
for ds in "${DATASETS[@]}"; do
  resp=$(curl -s -X POST -H "X-API-Key: $KEY" --max-time 90 "${FMDATA}/fetch/${ds}" 2>&1)
  status=$(echo "$resp" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('status','?'))" 2>/dev/null || echo "parse_fail")
  msg=$(echo "$resp" | python3 -c "import sys,json; d=json.load(sys.stdin); print(str(d.get('message') or d.get('error') or '').replace(chr(10),' ')[:160])" 2>/dev/null)
  if accepted "$ds" "$status"; then
    ok=$((ok+1))
    [ "$status" = "unchanged" ] && echo "[$(ts)] FRESH $ds: unchanged, 文件已到最近收盘交易日" >> "$LOG"
  else
    fail=$((fail+1))
    failed="${failed} ${ds}"
    echo "[$(ts)] FAIL $ds: $status $msg" >> "$LOG"
  fi
done
# 2026-11-13: 单源失败多为 QG 代理/FRED 瞬态(近12天5次单源挂、无一连续,次日自愈)
# → 失败项歇 20s 单次重试再定生死,避免单源瞬态触发整批"refresh-overseas 失败"告警
if [ "$fail" -gt 0 ]; then
  # 2026-11-15: 06:00 批 ~70s 内密集打满 QG 代理池, 瞬态抖动加剧(index_global_monitor_em 连3日 06 挂)
  # 单次 20s 重试不够(实测 06:15:33 失败→06:16:19 成功, 仅隔 46s) → 两轮 20s+45s
  for wait_s in ${RETRY_WAITS:-20 45}; do
    [ "$fail" -eq 0 ] && break
    echo "[$(ts)] retry pass (wait ${wait_s}s):${failed}" >> "$LOG"
    still=""
    for ds in $failed; do
      sleep "$wait_s"
    resp=$(curl -s -X POST -H "X-API-Key: $KEY" --max-time 90 "${FMDATA}/fetch/${ds}" 2>&1)
    status=$(echo "$resp" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('status','?'))" 2>/dev/null || echo "parse_fail")
    msg=$(echo "$resp" | python3 -c "import sys,json; d=json.load(sys.stdin); print(str(d.get('message') or d.get('error') or '').replace(chr(10),' ')[:160])" 2>/dev/null)
    if accepted "$ds" "$status"; then
      ok=$((ok+1)); fail=$((fail-1))
      echo "[$(ts)] RETRY-OK $ds" >> "$LOG"
    else
      still="${still} ${ds}"
      echo "[$(ts)] RETRY-FAIL $ds: $status $msg" >> "$LOG"
    fi
    done
    failed="$still"
  done
fi
echo "[$(ts)] === overseas refresh DONE: ok=$ok fail=$fail ===" >> "$LOG"
# 2026-11-27 (SZ3-034): 告警正文原先恒为空——脚本所有输出都进 $LOG, cron 重定向的那份日志 0 字节,
# crontab 里 "$(tail … cron日志)" 取不到东西。失败时往 stdout 写一段能看懂的话。
total=${#DATASETS[@]}
if [ "$fail" -gt 0 ]; then
  echo "[$(ts)] failed:${failed}" >> "$LOG"
  printf 'fmdata 海外数据晨批：%s/%s 个数据集重试两轮后仍失败，其余 %s 个正常。\n' "$fail" "$total" "$((total - fail))"
  for ds in $failed; do
    reason=$(grep -E "\] RETRY-FAIL ${ds}: " "$LOG" | tail -1 | sed -E "s/^.*\] RETRY-FAIL ${ds}: //")
    printf -- '- %s（%s）\n' "$ds" "${reason:-原因未记录}"
  done
  printf '影响：失败的数据集今天停在上一期的值，依赖它们的应用拿到的是旧数据。\n'
  printf '排查：grep -E "%s" %s\n' "$(echo $failed | tr ' ' '|')" "$LOG"
  exit 1
fi
receipt="$(dirname -- "$0")/../../scripts/refresh_receipt.py"
if [ -f "$receipt" ] && [ -z "${RECIPES_DIR:-}" ]; then
  python3 "$receipt" "$batch" "${DATASETS[@]}" || exit 2
fi
exit 0
