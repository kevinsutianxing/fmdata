#!/usr/bin/env python3
"""申万 / 月度刷新脚本共用小工具（2026-12-14 Batch 2A 防静默坏数）。

三个纯标准库 + pandas 函数，供 sw_* / refresh_* / monthly_* / cons7 等脚本复用：
  - sync_sw_universe        股票池并集刷新（只增不删，保留全部含退市既有代码）
  - fetch_batches_fail_closed 分批拉取 fail-closed（半批静默空返回 → None，拒绝半残数据落盘）
  - prune_old_backups       旧 .bak.* 备份按 mtime 轮换（默认留 3 份）

无网络、无生产路径依赖；写盘一律同目录隐藏 .tmp.<pid> + os.replace 原子替换。
"""
from __future__ import annotations

import os
import time
from pathlib import Path

import pandas as pd


def sync_sw_universe(universe_path: "str | Path", stock_list_path: "str | Path | None" = None) -> list[str]:
    """把 stock_list 里新上市的代码并集追加进 universe（只增不删），返回排序后的全部代码。

    - 读 universe_path（须有 ts_code 列，status 列可选；其余列原样保留）；
    - stock_list_path 给了且存在时读它的 ts_code（缺了用 code 兜底）列，
      把不在 universe 里的代码以 status="L" 追加——既有行（含退市）100% 保留；
    - 仅在真有新增时才原子写回 universe_path（同目录 .<名>.tmp.<pid> + os.replace），
      没有新增不碰文件（mtime 不变）；
    - stock_list 为 None / 不存在 / 读不了 → 静默回退，只返回现有 universe 的代码列表。
    """
    universe_path = Path(universe_path)
    uni = pd.read_csv(universe_path, dtype=str)
    keep = uni.copy()
    existing = set(keep["ts_code"].astype(str))
    new_codes: list[str] = []
    live = universe_path.resolve().parent == Path("/data/fmdata/store/factors").resolve()
    if live and (stock_list_path is None or not Path(stock_list_path).is_file()):
        raise ValueError("SW stock reference missing")
    if stock_list_path is not None and Path(stock_list_path).exists():
        try:
            sl = pd.read_csv(stock_list_path, dtype=str)
            col = "ts_code" if "ts_code" in sl.columns else ("code" if "code" in sl.columns else None)
            if live and (col is None or sl[col].nunique()<3000):
                raise ValueError("incomplete stock reference")
            if col is not None:
                for c in sl[col].dropna().astype(str):
                    if c and c not in existing:
                        existing.add(c)
                        new_codes.append(c)
        except Exception:
            if live: raise
            new_codes = []  # stock_list 读不了按「没有新代码」处理，不影响主流程
    if not new_codes:
        return sorted(set(keep["ts_code"].astype(str)))

    new_rows = [{"ts_code": c} for c in new_codes]
    if "status" in keep.columns:
        for r in new_rows:
            r["status"] = "L"
    new_df = pd.DataFrame(new_rows)
    for col in keep.columns:
        if col not in new_df.columns:
            new_df[col] = None
    merged = pd.concat([keep, new_df[keep.columns.tolist()]], ignore_index=True)
    merged = merged.sort_values("ts_code", kind="mergesort").reset_index(drop=True)
    tmp = universe_path.with_name(f".{universe_path.name}.tmp.{os.getpid()}")
    merged.to_csv(tmp, index=False)
    os.replace(tmp, universe_path)
    return merged["ts_code"].astype(str).tolist()


def fetch_batches_fail_closed(
    fetch_fn,
    batches,
    reset_fn=None,
    retries: int = 1,
    sleep_sec: float = 1.0,
    label: str = "",
) -> "list[dict] | None":
    """逐批调 fetch_fn(batch) 合并结果；任何「半批」失败形态都返回 None（fail-closed）。

    2026-12-14 复审定稿（省流量版）：
    1. 第 1 遍把所有批各跑一次（任一批 None → 立即返回 None），记下各批行数；
    2. 全部批都空（max(counts)==0，服务端该日尚未发布）→ 直接返回 []，零多余重试；
    3. 全部批非空（min(counts)>0）→ 直接合并返回；
    4. 仅当半批异常（len(batches)>=2 且既有空批又有非空批）且 retries >= 1：
       reset_fn()（重握手）+ sleep(sleep_sec) 后**只对空批逐个重拉 1 次**（None → 立即返回 None）；
       重拉后仍是半批空 → 打印含 label 与 counts 的告警并返回 None（调用方整期拒绝落盘），
       否则合并返回。
    """
    batch_rows: list[list] = []
    for batch in batches:
        rows = fetch_fn(batch)
        if rows is None:
            return None
        batch_rows.append(rows)
    counts = [len(r) for r in batch_rows]
    n = len(batches)
    half_empty = n >= 2 and bool(counts) and min(counts) == 0 and max(counts) > 0
    if not half_empty:
        all_rows: list = []
        for rows in batch_rows:
            all_rows.extend(rows)
        return all_rows
    if retries >= 1:
        if reset_fn is not None:
            reset_fn()
        if sleep_sec and sleep_sec > 0:
            time.sleep(sleep_sec)
        for i, batch in enumerate(batches):
            if counts[i] > 0:
                continue   # 只对空批逐个重拉 1 次（非空批不再打, 省流量）
            rows = fetch_fn(batch)
            if rows is None:
                return None
            batch_rows[i] = rows
        counts = [len(r) for r in batch_rows]
        if not (min(counts) == 0 and max(counts) > 0):
            all_rows = []
            for rows in batch_rows:
                all_rows.extend(rows)
            return all_rows
    print(f"[fail-closed]{(' ' + label) if label else ''}: 半批空返回 counts={counts} "
          f"→ 拒绝合并（半批静默空返回, 宁可整期不写）", flush=True)
    return None


def prune_old_backups(base_path: "str | Path", keep: int = 3) -> list[Path]:
    """同目录 {文件名}.bak.* 备份按修改时间降序保留最新 keep 份，删除更早的，返回已删路径列表。

    同 mtime 按文件名降序决胜（确定性）；单个备份删除失败不抛（下次轮换再试）。
    """
    base_path = Path(base_path)
    baks = sorted(
        base_path.parent.glob(f"{base_path.name}.bak.*"),
        key=lambda p: (p.stat().st_mtime, p.name),
        reverse=True,
    )
    removed: list[Path] = []
    for p in baks[max(keep, 0):]:
        try:
            p.unlink()
            removed.append(p)
        except OSError:
            continue
    return removed
