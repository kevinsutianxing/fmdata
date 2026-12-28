#!/usr/bin/env python3
"""四大外部因子源（Tushare / 申万 MCP / 财金派 CJPY / 华泰智研 MCP）上游目录增减监测。

用途：
  - 每周自动查询四大外部源的官方因子列表接口，对比本地基线（upstream_catalog_baseline.json），
    一旦上游新增/下线因子，或华泰待观察因子（LLM-FADT）恢复更新，即发飞书通知；无变动静默。
  - 同时支持 --report 查看「上游最新目录 vs 本地 factor_catalog.csv」的未接入差集。

用法：
  python3 /data/fmdata/scripts/watch_upstream_factor_catalogs.py --init
  python3 /data/fmdata/scripts/watch_upstream_factor_catalogs.py --check --notify --auto-update-baseline
  python3 /data/fmdata/scripts/watch_upstream_factor_catalogs.py --report
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ENV_PATH = Path("/data/fmdata/.env")
STORE_DIR = Path("/data/fmdata/store")
DEFAULT_BASELINE = STORE_DIR / "factors" / "upstream_catalog_baseline.json"
DEFAULT_CATALOG = STORE_DIR / "factors" / "factor_catalog.csv"
ALERT_SCRIPT = Path.home() / ".openclaw/scripts/send_feishu_alert.sh"
CST = timezone(timedelta(hours=8))

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def now_cst_str() -> str:
    return datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S")


def load_env(path: Path = ENV_PATH) -> dict[str, str]:
    env: dict[str, str] = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            s = line.strip()
            if "=" in s and not s.startswith("#"):
                k, v = s.split("=", 1)
                env[k] = v.strip().strip('"').strip("'")
    os.environ.update(env)
    return env


def parse_htsc_all_factors(md_text: str) -> dict[str, str]:
    """解析 HTSC get_quant_factor({}) 返回的 markdown，提取 {因子中文名: 最新日期}。"""
    out: dict[str, str] = {}
    cur_factor: str | None = None
    for raw_line in md_text.splitlines():
        line = raw_line.strip()
        m_h = re.match(r"^##\s+(.+?)\s*$", line)
        if m_h:
            cur_factor = m_h.group(1).strip()
            out.setdefault(cur_factor, "")
            continue
        if cur_factor:
            m_d = re.match(r"^\*\*数据日期\*\*[:：]\s*(20\d\d-\d\d-\d\d)", line)
            if m_d:
                out[cur_factor] = m_d.group(1)
    return out


def fetch_ts(env: dict[str, str]) -> dict[str, Any]:
    import tushare as ts

    token = env.get("TUSHARE_TOKEN") or os.environ.get("TUSHARE_TOKEN", "")
    if not token:
        raise RuntimeError("TUSHARE_TOKEN 缺失")
    pro = ts.pro_api(token)
    from fmdata.vendor_usage import count
    count("ts","factor_list")
    df = pro.factor_list(asset_type="STK")
    if df is None or df.empty:
        raise RuntimeError("pro.factor_list 返回空表")
    names = sorted(df["factor_name"].astype(str).unique().tolist())
    types = dict(zip(df["factor_name"].astype(str), df["factor_type"].astype(str)))
    return {"items": names, "meta": {"types": types}}


def fetch_cjpy(_env: dict[str, str]) -> dict[str, Any]:
    import cjpy

    from fmdata.vendor_usage import count
    count("cjpy","list_factors")
    df = cjpy.list_factors()
    if df is None or len(df) == 0:
        raise RuntimeError("cjpy.list_factors 返回空表")
    col = "因子名称" if "因子名称" in df.columns else df.columns[0]
    names = sorted(df[col].astype(str).unique().tolist())
    return {"items": names}


def fetch_sw2(_env: dict[str, str]) -> dict[str, Any]:
    from fmdata.recipe_fetcher import _SwMcpClient, SW_MCP_CODE, SW_MCP_URL

    cli = _SwMcpClient(SW_MCP_URL, SW_MCP_CODE)
    fl = cli.call("factorlib_list_factors", {})
    avail = cli.call("list_available_factors", {})
    cols: set[str] = set()
    tables: list[str] = []
    for entry in (fl or {}).get("factors", []):
        tname = str(entry.get("name", ""))
        if tname:
            tables.append(tname)
        for c in entry.get("columns", []) or []:
            cols.add(str(c))
    avail_keys = sorted(
        str(r.get("key", "")) for r in (avail or {}).get("records", []) if r.get("key")
    )
    if not cols and not avail_keys:
        raise RuntimeError("SW MCP 返回因子列表为空")
    return {
        "items": sorted(cols),
        "meta": {"tables": sorted(set(tables)), "available_keys": avail_keys},
    }


def fetch_htsc(env: dict[str, str]) -> dict[str, Any]:
    url = env.get("HTSC_MCP_URL", "https://inst.htsc.com/mcp/v1/ris/htsc_research_mcp")
    key = env.get("HTSC_APP_KEY", "")
    if not key:
        raise RuntimeError("HTSC_APP_KEY 缺失")

    def rpc(method: str, params: dict[str, Any]) -> dict[str, Any]:
        from fmdata.vendor_usage import count
        if method=="tools/call": count("htsc","factor_catalog")
        body = json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        ).encode()
        req = urllib.request.Request(
            url,
            data=body,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
                "HTSC_APP_KEY": key,
            },
        )
        raw = urllib.request.urlopen(req, timeout=90).read().decode()
        data_lines = [l[5:] for l in raw.splitlines() if l.startswith("data:")]
        return json.loads("".join(data_lines) if data_lines else raw)

    res = rpc("tools/call", {"name": "get_quant_factor", "arguments": {}})
    txt = str(res.get("result", {}).get("content", [{}])[0].get("text", ""))
    # Unwrap JSON envelope if present
    try:
        inner = json.loads(txt)
        if isinstance(inner, dict) and isinstance(inner.get("data"), str):
            txt = inner["data"]
    except Exception:
        pass
    dates = parse_htsc_all_factors(txt)
    if not dates:
        raise RuntimeError(f"HTSC get_quant_factor 解析不到因子标题: {txt[:120]}")
    return {"items": sorted(dates.keys()), "meta": {"latest_dates": dates}}


FETCHERS = {
    "ts": fetch_ts,
    "cjpy": fetch_cjpy,
    "sw2": fetch_sw2,
    "htsc": fetch_htsc,
}
# 走 SZ81→HK 远端 MCP 的两源偶发 ReadTimeout，抓取前带退避重试（2026-12-14）
RETRY_SOURCES = {"sw2", "cjpy"}
RETRY_TIMES, RETRY_BACKOFF = 3, 2.0


def _call_with_retry(fn, retries: int = RETRY_TIMES, backoff: float = RETRY_BACKOFF, label: str = ""):
    """跑一次抓取；失败按 backoff 秒退避重试 retries 次，最后一次仍失败就原样抛
    （让 collect_snapshot 照旧记成 error）。单测里 monkeypatch time.sleep 可加速。"""
    last: Exception | None = None
    for k in range(retries):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            if type(e).__name__ in ("SWLimit","LimitReached") or re.search(
                    r"\b(401|403|429)\b|quota|session access count limit|配额|限流|无权限",str(e),re.I):
                raise
            last = e
            if k < retries - 1 and backoff > 0:
                if label:
                    print(f"[retry] {label} 第 {k + 1} 次失败（{type(e).__name__}），{backoff}s 后重试", file=sys.stderr)
                time.sleep(backoff)
    assert last is not None
    raise last


def compute_diff(baseline: dict[str, Any], current: dict[str, Any]) -> dict[str, Any]:
    """对比基线与当前上游快照，返回结构化差异（纯函数，便于单测）。"""
    base_sources = baseline.get("sources", {})
    cur_sources = current.get("sources", {})
    diffs: dict[str, Any] = {}
    for src, cur_val in cur_sources.items():
        if "error" in cur_val:
            diffs[src] = {"error": cur_val["error"]}
            continue
        base_val = base_sources.get(src, {})
        old_set = set(base_val.get("items", []))
        new_set = set(cur_val.get("items", []))
        added = sorted(new_set - old_set)
        removed = sorted(old_set - new_set)

        extra_changes: list[str] = []
        # Check sw2 available_keys delta
        if src == "sw2":
            old_ak = set(base_val.get("meta", {}).get("available_keys", []))
            new_ak = set(cur_val.get("meta", {}).get("available_keys", []))
            if new_ak - old_ak:
                extra_changes.append(f"月频主因子新增: {sorted(new_ak - old_ak)}")
            if old_ak - new_ak:
                extra_changes.append(f"月频主因子下线: {sorted(old_ak - new_ak)}")

        # Check htsc pending factor (LLM-FADT) resume / date advance
        if src == "htsc":
            old_dates = base_val.get("meta", {}).get("latest_dates", {})
            new_dates = cur_val.get("meta", {}).get("latest_dates", {})
            for fname, nd in sorted(new_dates.items()):
                if "LLM-FADT" in fname:
                    od = old_dates.get(fname, "")
                    if nd and nd != od:
                        extra_changes.append(f"待观察因子 {fname} 恢复/推进更新: {od or '无'} -> {nd}")

        if added or removed or extra_changes:
            diffs[src] = {
                "added": added,
                "removed": removed,
                "extra": extra_changes,
                "count_before": len(old_set),
                "count_after": len(new_set),
            }
    return diffs


def format_diff_message(diffs: dict[str, Any], current: dict[str, Any]) -> str:
    lines = [f"上游因子库目录变动监测（{now_cst_str()} CST）："]
    for src, d in diffs.items():
        if "error" in d:
            lines.append(f"- [{src}] 查询失败：{d['error']}")
            continue
        lines.append(f"- [{src}] {d['count_before']} -> {d['count_after']} 个：")
        if d["added"]:
            preview = ", ".join(d["added"][:15])
            tail = f" 等共 {len(d['added'])} 个" if len(d["added"]) > 15 else ""
            lines.append(f"  新增({len(d['added'])}): {preview}{tail}")
        if d["removed"]:
            preview = ", ".join(d["removed"][:15])
            tail = f" 等共 {len(d['removed'])} 个" if len(d["removed"]) > 15 else ""
            lines.append(f"  下线({len(d['removed'])}): {preview}{tail}")
        for ex in d.get("extra", []):
            lines.append(f"  补充: {ex}")
    return "\n".join(lines)


def local_gap_summary(current: dict[str, Any], catalog_path: Path = DEFAULT_CATALOG) -> list[str]:
    import pandas as pd

    lines: list[str] = []
    if not catalog_path.exists():
        return lines
    cat = pd.read_csv(catalog_path)
    # TS vs local catalog
    if "ts" in current["sources"] and "items" in current["sources"]["ts"]:
        live_ts = set(current["sources"]["ts"]["items"])
        local_ts = set(cat[cat["source"] == "ts"]["factor_name"].astype(str))
        gap_ts = sorted(live_ts - local_ts)
        lines.append(f"  ts: 上游 {len(live_ts)} vs 本地已物化 {len(local_ts)}，未接入 {len(gap_ts)} 个")
    if "cjpy" in current["sources"] and "items" in current["sources"]["cjpy"]:
        live_cj = set(current["sources"]["cjpy"]["items"])
        local_cj = set(cat[cat["source"] == "cjpy"]["factor_name"].astype(str)) | set(
            cat[cat["source"] == "cjpy"]["factor_id"].str.replace("^cjpy\\.", "", regex=True)
        )
        gap_cj = sorted(live_cj - local_cj)
        lines.append(
            f"  cjpy: 上游 {len(live_cj)} vs 本地目录 {len(cat[cat['source']=='cjpy'])}，未接入 {len(gap_cj)} 个 ({', '.join(gap_cj[:10])})"
        )
    if "sw2" in current["sources"] and "items" in current["sources"]["sw2"]:
        sw_m = current["sources"]["sw2"]
        lines.append(
            f"  sw2: 上游 factorlib {len(sw_m['items'])} 列 / 月频主因子 {len(sw_m.get('meta',{}).get('available_keys',[]))} 个（本地已物化目录 {len(cat[cat['source']=='sw2'])} 个）"
        )
    if "htsc" in current["sources"] and "items" in current["sources"]["htsc"]:
        ht_dates = current["sources"]["htsc"].get("meta", {}).get("latest_dates", {})
        lines.append(f"  htsc: 上游 {len(ht_dates)} 个，最新日期={ht_dates}")
    return lines


def write_json_atomic(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def collect_snapshot(sources: list[str], env: dict[str, str]) -> dict[str, Any]:
    snap: dict[str, Any] = {"captured_at": now_cst_str(), "sources": {}}
    for src in sources:
        try:
            if src in RETRY_SOURCES:
                snap["sources"][src] = _call_with_retry(lambda s=src: FETCHERS[s](env), label=src)
            else:
                snap["sources"][src] = FETCHERS[src](env)
        except Exception as e:
            snap["sources"][src] = {"error": str(e)}
    return snap


def send_feishu(title: str, body: str, level: str = "info") -> bool:
    if not ALERT_SCRIPT.exists():
        print(f"[WARN] alert script not found: {ALERT_SCRIPT}", file=sys.stderr)
        return False
    r = subprocess.run([str(ALERT_SCRIPT), title, body, level], capture_output=True, text=True)
    return r.returncode == 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="四大外部因子源上游目录增减监测")
    ap.add_argument("--baseline", type=Path, default=DEFAULT_BASELINE)
    ap.add_argument("--sources", default="ts,cjpy,sw2,htsc")
    ap.add_argument("--init", action="store_true", help="抓取当前上游目录并写入基线")
    ap.add_argument("--check", action="store_true", help="与基线对比（默认模式）")
    ap.add_argument("--report", action="store_true", help="输出上游与本地目录完整对比报告")
    ap.add_argument("--notify", action="store_true", help="有变动或报错时发送飞书通知")
    ap.add_argument(
        "--auto-update-baseline",
        action="store_true",
        help="无报错且通知成功后自动推进基线，避免每周重复提醒同一批变动",
    )
    args = ap.parse_args(argv)

    env = load_env()
    sources = [s.strip() for s in args.sources.split(",") if s.strip() in FETCHERS]
    current = collect_snapshot(sources, env)
    errors = {s: v["error"] for s, v in current["sources"].items() if "error" in v}

    if args.init:
        if errors:
            print(f"[{now_cst_str()}] [FAIL] 初始化基线失败，存在源报错: {errors}", file=sys.stderr)
            return 1
        write_json_atomic(args.baseline, current)
        print(f"[{now_cst_str()}] [OK] 基线已写入 {args.baseline}")
        for line in local_gap_summary(current):
            print(line)
        return 0

    if not args.baseline.exists():
        print(f"[{now_cst_str()}] [FAIL] 基线不存在: {args.baseline}（请先执行 --init）", file=sys.stderr)
        return 2

    baseline = json.loads(args.baseline.read_text(encoding="utf-8"))
    diffs = compute_diff(baseline, current)

    if args.report:
        print(f"=== 上游因子目录对比报告（{now_cst_str()} CST）===")
        print("1) 相对基线变动：")
        print(format_diff_message(diffs, current) if diffs else "  无变动（与基线完全一致）")
        print("2) 上游 vs 本地 factor_catalog.csv：")
        for line in local_gap_summary(current):
            print(line)
        return 1 if errors else 0

    if not diffs:
        counts = {s: len(v.get("items", [])) for s, v in current["sources"].items()}
        print(f"[{now_cst_str()}] NO_CHANGE {counts}")
        return 0

    msg = format_diff_message(diffs, current)
    # 行首分级标记：monitor-group-poll.py 只认行首标记，缺了会掉进 L2 未归类；
    # 查询失败 → 【需处理】（L3 立即处置），正常新增/变动 → 【通知】（只进日报）
    msg = ("【需处理】" if errors else "【通知】") + msg
    print(msg)
    level = "warning" if errors else "info"
    sent_ok = True
    if args.notify:
        title = "上游因子库目录监测异常" if errors else "上游因子库目录变动提醒"
        sent_ok = send_feishu(title, msg, level)
    if args.auto_update_baseline and not errors and sent_ok:
        # 合并更新而非整份覆写：本次只抓了 --sources 里那几个源，别把他源基线清空
        merged_base = dict(baseline)
        merged_sources = dict(baseline.get("sources", {}))
        merged_sources.update(current.get("sources", {}))
        merged_base["captured_at"] = current["captured_at"]
        merged_base["sources"] = merged_sources
        write_json_atomic(args.baseline, merged_base)
        print(f"[{now_cst_str()}] 基线已合并更新至 {args.baseline}（保留 {len(merged_sources)} 个源）")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
