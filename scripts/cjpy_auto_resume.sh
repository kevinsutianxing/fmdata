#!/usr/bin/env bash
set -euo pipefail

export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
BASE="/data/fmdata"
CJPY_DIR="/data/fmdata/store/csi1800_data/cjpy70"
SENTINEL="${CJPY_DIR}/.all_a_complete.done"
LOG_FILE="/data/fmdata/logs/cjpy_auto_resume.log"
ALERT="/home/ubuntu/.openclaw/scripts/send_feishu_alert.sh"
LOCK="/tmp/cjpy-all-a-resume.lock"

exec 9>"$LOCK"
flock -n 9 || exit 0

ts() { date '+%Y-%m-%d %H:%M:%S'; }
log() { echo "[$(ts)] $*" | tee -a "$LOG_FILE"; }

if [ -f "$SENTINEL" ]; then
  systemctl --user disable --now cjpy-all-a-resume.timer >/dev/null 2>&1 || true
  exit 0
fi

# 1. Single lightweight Tinysoft quota probe
probe_out="$(python3 - <<'PY'
import cjpy, sys
try:
    res = cjpy.get_trading_days("20260101", "20260110")
    print("OK", len(res))
except Exception as exc:
    msg = str(exc)
    if "HTTP 401" in msg or "Session access count limit" in msg:
        print("QUOTA_401", msg)
        sys.exit(42)
    print("ERR", msg)
    sys.exit(1)
PY
)" || rc=$?
rc="${rc:-0}"

if [ "$rc" -eq 42 ]; then
  log "[SKIP] Tinysoft 配额仍受限 (HTTP 401)，等待下次窗口自动探测。"
  exit 0
elif [ "$rc" -ne 0 ]; then
  log "[ERROR] Tinysoft 探测异常 (rc=$rc): $probe_out"
  exit "$rc"
fi

log "[START] Tinysoft 配额已恢复 ($probe_out)，启动 cjpy_backfill_all_a.py 续传..."
python3 -u "${BASE}/scripts/cjpy_backfill_all_a.py" 2>&1 | tee -a "$LOG_FILE"

status_line="$(python3 - <<'PY'
import json
from pathlib import Path
man = json.loads(Path("/data/fmdata/store/csi1800_data/cjpy70/manifest.json").read_text())
src = man.get("source", "")
print("COMPLETE" if "全A含退市月度网格 201801..202610" in src else "PARTIAL", src)
PY
)"

if [[ "$status_line" == COMPLETE* ]]; then
  log "[COMPLETE] cjpy 61 因子 106/106 月全 A 补拉完成，开始更新 factor_catalog 与治理验收..."
  CAT_SCRIPT="/data/fmdata/store/scripts/build_factor_catalog.py"
  cp -a "$CAT_SCRIPT" "${CAT_SCRIPT}.bak.$(date +%Y%m%d-%H%M%S)"
  python3 - "$CAT_SCRIPT" <<'PY'
import sys
from pathlib import Path
p = Path(sys.argv[1])
txt = p.read_text(encoding="utf-8")
old = '"universe": "2018-01..2022-11全A(3477~5005只/月)+2022-12..2026-10 CSI1800(1800只/月)"'
new = '"universe": "全A在市含退市(3477~5581只/月;2018-01..2026-10)"'
assert old in txt, "Expected universe string not found in build_factor_catalog.py"
p.write_text(txt.replace(old, new, 1), encoding="utf-8")
PY
  python3 "$CAT_SCRIPT" 2>&1 | tee -a "$LOG_FILE"
  gov_issues="$(python3 - <<'PY'
import importlib.util
spec = importlib.util.spec_from_file_location("gov", "/data/fmdata/scripts/fmdata-governance.py")
gov = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gov)
issues = gov.audit_factor_library(send_alert=False)
print(issues)
assert issues == [], f"Governance issues: {issues}"
PY
)"
  log "[VERIFIED] factor_catalog 重建与治理验收通过: $gov_issues"
  date -Is > "$SENTINEL"
  systemctl --user disable --now cjpy-all-a-resume.timer >/dev/null 2>&1 || true
  [ -x "$ALERT" ] && "$ALERT" "cjpy 全A补全完成" "cjpy 61 因子后 47 个月全 A 增量已自动续传完毕（106/106 月全 A），factor_catalog.csv 已重建且治理日检 0 问题。可在 HK43 执行 rclone 同步 cjpy70 与 factor_catalog.csv 到 Google Drive。" info >/dev/null 2>&1 || true
else
  log "[PARTIAL] 本轮已合并部分月份，仍待后续窗口继续: $status_line"
  [ -x "$ALERT" ] && "$ALERT" "cjpy 全A阶段续传" "天软窗口恢复后本轮已推进并合并入库（断点已保存），将在下次定时自动继续：$status_line" info >/dev/null 2>&1 || true
fi
