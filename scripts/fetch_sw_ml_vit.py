#!/usr/bin/env python3
"""申万宏源金工 V1.62+ CN_ASHARE_ML_VIT（Vision Transformer 量价因子）双周(ME+M15)物化与增量刷新。

源表: CN_ASHARE_ML/CN_ASHARE_ML_VIT（日频，全A含退市，2017-01-03 起）
产出目录（默认 /data/fmdata/store/factors/sw_ml_vit）:
  - CN_ASHARE_ML_VIT.parquet: 标准双周长表 (trade_date:int32, ym:int32, period_type:string, ts_code:string, value:float64)
  - coverage.csv: 每期覆盖与分位统计
  - manifest.json: 元数据、窗口、期数、总行数、sha256

行为:
  - 默认增量：只补本地 parquet 缺失的已走完 M15/ME 锚点，绝不重写已有历史锚点（冻结语义）。
  - universe 按 sw_universe.csv 对半切 2 批拉取，绕开 factorlib_query_factor 5,000 行硬上限。
  - 内置超时重握手退避重试 + 0.15s 礼貌限速；某锚点非空行数 < MIN_VALID_ROWS 判为服务端未发齐（WAIT），不写入脏数据。
  - 原子写（tmp + os.replace）；补齐新锚点后默认触发 build_factor_catalog.py（--no-catalog 可关闭）。
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, "/home/ubuntu/fmdata")
sys.path.insert(0, "/home/ubuntu/fmdata/store/scripts")

CST = ZoneInfo("Asia/Shanghai")
SOURCE_TABLE = "CN_ASHARE_ML/CN_ASHARE_ML_VIT"
SOURCE_COL = "CN_ASHARE_ML_VIT"
DEFAULT_OUT_DIR = Path("/data/fmdata/store/factors/sw_ml_vit")
DEFAULT_UNIVERSE = Path("/home/ubuntu/fmdata/store/factors/sw_universe.csv")
DEFAULT_CATALOG_SCRIPT = Path("/home/ubuntu/fmdata/store/scripts/build_factor_catalog.py")
DEFAULT_START_YM = "2017-01"
MIN_VALID_ROWS = 2000
SLEEP_SEC = 0.15

PARQUET_SCHEMA = pa.schema([
    ("trade_date", pa.int32()),
    ("ym", pa.int32()),
    ("period_type", pa.string()),
    ("ts_code", pa.string()),
    ("value", pa.float64()),
])


def log(msg: str) -> None:
    now = dt.datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now}] {msg}", flush=True)


def completed_anchors(
    start_ym: str = DEFAULT_START_YM,
    end_ym: str | None = None,
    asof: dt.date | None = None,
    trading_days_list: list[str] | None = None,
) -> list[tuple[int, int, str]]:
    """计算从 start_ym 到 asof(或 end_ym) 全部已走完的 (trade_date_int, ym_int, period_type) 锚点。

    规则（与 fmdata_daily_lag.due_anchors 同源口径）：
      - M15: 当月日期 <= 15 的最后一个 A 股交易日；要求当前日期 asof >= 当月 16 日（或已跨月）。
      - ME:  当月最后一个 A 股交易日；要求当月已完整结束（asof > 当月最后一个自然日）。
      - 若显式给 end_ym='YYYY-MM'，则只保留 ym <= end_ym 的锚点。
    """
    today = asof or dt.datetime.now(CST).date()
    if trading_days_list is None:
        import trade_calendar as tcal

        end_bound = today.isoformat()
        days = tcal.trading_days("A_SHARE", f"{start_ym}-01", end_bound)
        if not days:
            raise RuntimeError("统一交易日历不可用或返回空交易日列表")
    else:
        days = sorted(d for d in trading_days_list if d >= f"{start_ym}-01" and d <= today.isoformat())

    by_ym: dict[str, list[str]] = {}
    for d in days:
        by_ym.setdefault(d[:7], []).append(d)

    anchors: list[tuple[int, int, str]] = []
    for ym_str in sorted(by_ym):
        if ym_str < start_ym:
            continue
        if end_ym and ym_str > end_ym:
            continue
        in_month = sorted(by_ym[ym_str])
        y, m = int(ym_str[:4]), int(ym_str[5:7])
        ym_int = y * 100 + m

        # M15: <= 15 日的最后交易日，要求 today 已过 15 日（跨月或当月 >= 16 日）
        m15_cands = [d for d in in_month if int(d[8:10]) <= 15]
        m15_done = (today.year, today.month) > (y, m) or (
            (today.year, today.month) == (y, m) and today.day >= 16
        )
        if m15_cands and m15_done:
            td = int(m15_cands[-1].replace("-", ""))
            anchors.append((td, ym_int, "M15"))

        # ME: 当月最后交易日，要求当月已结束（today 已进入下月）
        me_done = (today.year, today.month) > (y, m)
        if in_month and me_done:
            td = int(in_month[-1].replace("-", ""))
            anchors.append((td, ym_int, "ME"))

    anchors.sort(key=lambda x: (x[0], x[2]))
    return anchors


def call_with_retry(
    cli: Any,
    tool: str,
    args: dict[str, Any],
    timeout: int = 30,
    retries: int = 5,
    backoff_base: float = 2.0,
) -> dict[str, Any]:
    """带重握手与指数退避重试的 SW MCP 调用（对抗 159.138.132.129 间歇 ReadTimeout）。"""
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            return cli.call(tool, args, timeout)
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            if hasattr(cli, "_session"):
                cli._session = None
            if attempt < retries:
                wait = backoff_base * attempt
                log(f"RETRY {attempt}/{retries} {tool} {args.get('start')}: {type(exc).__name__} (sleep {wait:.1f}s)")
                time.sleep(wait)
    raise RuntimeError(f"SW MCP 调用失败({retries}次): {type(last_err).__name__}: {last_err}")


def _safe_float(val: Any) -> float:
    """上游脏值兜底(2026-12-14):None / 空串 → NaN，非数字字符串 float() 失败也落 NaN，
    不因单个脏字符串把整期截面炸掉(值列后续统一 pd.to_numeric(errors="coerce"))。"""
    if val is None or val == "":
        return np.nan
    try:
        return float(val)
    except (TypeError, ValueError):
        return np.nan


def fetch_anchor_cross_section(
    cli: Any,
    trade_date_int: int,
    universe_codes: list[str],
    sleep_sec: float = SLEEP_SEC,
    timeout: int = 30,
    retries: int = 5,
) -> pd.DataFrame:
    """对半切 universe 拉取单交易日截面，绕开 5,000 行上限，返回 DataFrame(ts_code, value)。

    半批静默空护栏（2026-12-14 真实全量在 20220729 抓到的根因）：SW MCP 对某一批
    （多见第二批 half2）偶发 HTTP 200 + data=[]，不抛异常；若只按非空行数守卫，
    另一批的几千行会绕过 MIN_VALID_ROWS 写出半残截面。因此：
      - 某批拿到空且另一批已有数据（或首批且共 2 批）→ 重握手后该批再试 1 次；
      - 全部批跑完后若存在「一批非空、另一批为 0」→ RuntimeError fail-closed，
        绝不返回半截面（两批全空不算，交给 run() 的 WAIT 守卫按上游未发布处理）。
    """
    d_str = str(trade_date_int)
    half = (len(universe_codes) + 1) // 2
    batches = [universe_codes[:half], universe_codes[half:]] if len(universe_codes) > 1 else [universe_codes]

    records: list[dict[str, Any]] = []
    batch_counts: list[int] = []
    for idx, batch in enumerate(batches):
        if not batch:
            continue
        args = {"name": SOURCE_TABLE, "start": d_str, "end": d_str, "codes": batch}
        resp = call_with_retry(cli, "factorlib_query_factor", args, timeout=timeout, retries=retries)
        rows = (resp or {}).get("data") or []
        if not rows:
            other_nonempty = any(c > 0 for c in batch_counts)
            if other_nonempty or (idx == 0 and len(batches) >= 2):
                # 疑似半批静默空返回：重握手后整批再试 1 次
                if retries > 1:
                    if hasattr(cli, "_session"):
                        cli._session = None
                    if sleep_sec > 0:
                        time.sleep(1.0)
                    resp = call_with_retry(cli, "factorlib_query_factor", args, timeout=timeout, retries=retries)
                    rows = (resp or {}).get("data") or []
        batch_counts.append(len(rows))
        for row in rows:
            code = row.get("CODE")
            if not code:
                continue
            val = row.get(SOURCE_COL)
            records.append({"ts_code": str(code), "value": _safe_float(val)})
        if sleep_sec > 0 and idx == 0:
            time.sleep(sleep_sec)

    if len(batches) >= 2 and batch_counts and min(batch_counts) == 0 and max(batch_counts) > 0:
        raise RuntimeError(f"SW MCP 半批静默返回空({d_str}, batch_counts={batch_counts})，拒绝写入残缺截面")

    if not records:
        return pd.DataFrame(columns=["ts_code", "value"])
    df = pd.DataFrame(records)
    df["value"] = pd.to_numeric(df["value"], errors="coerce").astype("float64")
    df = df.drop_duplicates(subset=["ts_code"], keep="last").sort_values("ts_code").reset_index(drop=True)
    return df


def build_coverage_df(df: pd.DataFrame) -> pd.DataFrame:
    """按 (trade_date, ym, period_type) 汇总每期覆盖与分布统计。"""
    if df.empty:
        return pd.DataFrame(
            columns=["trade_date", "ym", "period_type", "rows", "non_null", "non_null_ratio", "min", "p50", "max", "std"]
        )
    out = []
    for (td, ym, pt), grp in df.groupby(["trade_date", "ym", "period_type"], sort=True):
        s = grp["value"].dropna()
        n = len(grp)
        nn = len(s)
        out.append({
            "trade_date": int(td),
            "ym": int(ym),
            "period_type": str(pt),
            "rows": int(n),
            "non_null": int(nn),
            "non_null_ratio": round(nn / n, 6) if n else 0.0,
            "min": float(s.min()) if nn else np.nan,
            "p50": float(s.median()) if nn else np.nan,
            "max": float(s.max()) if nn else np.nan,
            "std": float(s.std()) if nn > 1 else np.nan,
        })
    return pd.DataFrame(out)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def write_artifacts_atomic(out_dir: Path, df: pd.DataFrame) -> dict[str, Any]:
    """原子写出 CN_ASHARE_ML_VIT.parquet、coverage.csv 与 manifest.json。"""
    out_dir.mkdir(parents=True, exist_ok=True)
    clean = df.copy()
    clean["trade_date"] = clean["trade_date"].astype("int32")
    clean["ym"] = clean["ym"].astype("int32")
    clean["period_type"] = clean["period_type"].astype(str)
    clean["ts_code"] = clean["ts_code"].astype(str)
    clean["value"] = pd.to_numeric(clean["value"], errors="coerce").astype("float64")
    clean = (
        clean.drop_duplicates(subset=["trade_date", "period_type", "ts_code"], keep="first")
        .sort_values(["trade_date", "period_type", "ts_code"], kind="mergesort")
        .reset_index(drop=True)
    )

    pq_path = out_dir / f"{SOURCE_COL}.parquet"
    pq_tmp = out_dir / f".{SOURCE_COL}.parquet.tmp.{os.getpid()}"
    tbl = pa.Table.from_pandas(clean, schema=PARQUET_SCHEMA, preserve_index=False)
    pq.write_table(
        tbl,
        pq_tmp,
        compression="zstd",
        compression_level=3,
        use_dictionary=["period_type", "ts_code"],
        write_statistics=True,
        row_group_size=65_536,
    )
    os.replace(pq_tmp, pq_path)

    cov = build_coverage_df(clean)
    cov_path = out_dir / "coverage.csv"
    cov_tmp = out_dir / f".coverage.csv.tmp.{os.getpid()}"
    cov.to_csv(cov_tmp, index=False)
    os.replace(cov_tmp, cov_path)

    me_n = int((cov["period_type"] == "ME").sum()) if not cov.empty else 0
    m15_n = int((cov["period_type"] == "M15").sum()) if not cov.empty else 0
    manifest = {
        "factor": SOURCE_COL,
        "source": "sw2",
        "source_table": SOURCE_TABLE,
        "schema": ["trade_date", "ym", "period_type", "ts_code", "value"],
        "frequency": "biweekly(ME+M15)",
        "window": {
            "start_trade_date": int(cov["trade_date"].min()) if not cov.empty else None,
            "end_trade_date": int(cov["trade_date"].max()) if not cov.empty else None,
            "start_ym": int(cov["ym"].min()) if not cov.empty else None,
            "end_ym": int(cov["ym"].max()) if not cov.empty else None,
        },
        "periods_total": int(len(cov)),
        "periods_me": me_n,
        "periods_m15": m15_n,
        "total_rows": int(len(clean)),
        "parquet_file": pq_path.name,
        "parquet_sha256": sha256_file(pq_path),
        "updated_at": dt.datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S CST"),
    }
    man_path = out_dir / "manifest.json"
    man_tmp = out_dir / f".manifest.json.tmp.{os.getpid()}"
    man_tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(man_tmp, man_path)
    return manifest


def run(
    out_dir: Path = DEFAULT_OUT_DIR,
    universe_path: Path = DEFAULT_UNIVERSE,
    start_ym: str = DEFAULT_START_YM,
    end_ym: str | None = None,
    full: bool = False,
    min_valid_rows: int = MIN_VALID_ROWS,
    sleep_sec: float = SLEEP_SEC,
    rebuild_catalog: bool = True,
    catalog_script: Path = DEFAULT_CATALOG_SCRIPT,
    cli: Any | None = None,
    asof: dt.date | None = None,
    trading_days_list: list[str] | None = None,
) -> int:
    """执行增量或全量拉取。返回 0(成功/已齐/等上游WAIT) 或 1(异常)。"""
    pq_path = out_dir / f"{SOURCE_COL}.parquet"
    if pq_path.exists() and not full:
        existing = pd.read_parquet(pq_path)
        have_keys = set(zip(existing["trade_date"].astype(int), existing["period_type"].astype(str)))
    else:
        existing = pd.DataFrame(columns=["trade_date", "ym", "period_type", "ts_code", "value"])
        have_keys = set()

    anchors = completed_anchors(start_ym=start_ym, end_ym=end_ym, asof=asof, trading_days_list=trading_days_list)
    missing = [a for a in anchors if (a[0], a[2]) not in have_keys]
    if not missing:
        latest = int(existing["trade_date"].max()) if not existing.empty else None
        log(f"ALREADY_UP_TO_DATE（已有 {len(have_keys)} 期，最新 {latest}）")
        return 0

    # 每期行数台账(相对覆盖护栏用):同 period_type 最近一期优先,退而取全表最近一期。
    # 半发布形态:服务端把 2,400 行的期分两批各回 1,200 行,合计绕过 2,000 底线——
    # 用「相对最近一期 <85%」把这类期判成 WAIT,等下一班补齐(2026-12-14 立)。
    period_rows: dict[tuple[int, str], int] = {}
    if not existing.empty:
        for (td_, pt_), n_ in existing.groupby(["trade_date", "period_type"]).size().items():
            period_rows[(int(td_), str(pt_))] = int(n_)

    def _prev_rows(td: int, pt: str) -> int:
        prior_dates = [t for (t, _p) in period_rows if t < td]
        if not prior_dates:
            return 0
        t_last = max(prior_dates)
        same_pt = [n for (t, p), n in period_rows.items() if t == t_last and p == pt]
        if same_pt:
            return same_pt[0]
        return sum(n for (t, _p), n in period_rows.items() if t == t_last)

    if not universe_path.exists():
        log(f"[FAIL] universe 文件不存在: {universe_path}")
        return 1
    universe_codes = pd.read_csv(universe_path)["ts_code"].dropna().astype(str).tolist()
    if not universe_codes:
        log("[FAIL] universe 为空")
        return 1

    if cli is None:
        from fmdata.recipe_fetcher import _SwMcpClient, SW_MCP_CODE, SW_MCP_URL

        cli = _SwMcpClient(SW_MCP_URL, SW_MCP_CODE)

    log(f"待补 {len(missing)}/{len(anchors)} 期（universe={len(universe_codes)}，full={full}）")
    new_frames: list[pd.DataFrame] = []
    waited: list[str] = []
    failed = 0

    for idx, (td, ym_int, pt) in enumerate(missing, 1):
        try:
            cs = fetch_anchor_cross_section(cli, td, universe_codes, sleep_sec=sleep_sec)
        except Exception as exc:  # noqa: BLE001
            log(f"[FAIL] {td}({pt}) 拉取异常: {exc}")
            failed += 1
            continue
        non_null = int(cs["value"].notna().sum()) if not cs.empty else 0
        if non_null < min_valid_rows:
            log(f"[WAIT] {td}({pt}) 非空仅 {non_null} < {min_valid_rows}，判为服务端未发齐，跳过不写")
            waited.append(f"{td}({pt})")
            continue
        prev_rows = _prev_rows(td, pt)
        if prev_rows >= 2000 and len(cs) < int(prev_rows * 0.85):
            log(
                f"[WAIT] {td}({pt}) 行数 {len(cs)} < 最近一期 {prev_rows} 的 85% "
                f"({int(prev_rows * 0.85)})，判为半发布，等待下一班"
            )
            waited.append(f"{td}({pt})")
            continue
        cs = cs.copy()
        cs["trade_date"] = np.int32(td)
        cs["ym"] = np.int32(ym_int)
        cs["period_type"] = pt
        new_frames.append(cs[["trade_date", "ym", "period_type", "ts_code", "value"]])
        period_rows[(td, pt)] = len(cs)
        if idx % 20 == 0 or idx == len(missing):
            log(f"进度 {idx}/{len(missing)}: {td}({pt}) +{len(cs)} 行 (non_null={non_null})")
        if sleep_sec > 0:
            time.sleep(sleep_sec)

    if full and failed > 0 and pq_path.exists():
        # --full fail-closed:全量重拉里部分锚点失败时,写盘会拿「只有新锚点的部分结果」
        # 覆盖掉已有生产 parquet(历史期全部丢失),宁可整班放弃等修好再全量(2026-12-14)。
        log(f"[FAIL] --full 模式存在 {failed} 个失败锚点，拒绝覆盖已有生产文件")
        return 1

    if new_frames:
        parts = [existing, *new_frames] if not existing.empty else new_frames
        combined = pd.concat(parts, ignore_index=True)
        manifest = write_artifacts_atomic(out_dir, combined)
        log(
            f"MERGED 补到 {manifest['window']['end_trade_date']} "
            f"(+{len(new_frames)} 期, 总 {manifest['periods_total']} 期 / {manifest['total_rows']} 行)"
        )
        if rebuild_catalog and catalog_script.exists():
            r = subprocess.run([sys.executable, str(catalog_script)], capture_output=True, text=True)
            if r.returncode != 0:
                log(f"[WARN] build_factor_catalog.py 退出 {r.returncode}: {r.stderr[:200]}")
            else:
                log("factor_catalog.csv 已重建")
    elif waited and failed == 0:
        log(f"WAIT: 本轮无新期落盘（{len(waited)} 期等待上游发布: {', '.join(waited[:5])}）")

    return 1 if failed > 0 else 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="申万 CN_ASHARE_ML_VIT 双周(ME+M15)因子拉取")
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    ap.add_argument("--universe", type=Path, default=DEFAULT_UNIVERSE)
    ap.add_argument("--start-ym", default=DEFAULT_START_YM)
    ap.add_argument("--end-ym", default=None)
    ap.add_argument("--full", action="store_true", help="全量重拉并覆盖输出")
    ap.add_argument("--min-valid-rows", type=int, default=MIN_VALID_ROWS)
    ap.add_argument("--no-catalog", action="store_true", help="不自动重建 factor_catalog.csv")
    args = ap.parse_args(argv)
    return run(
        out_dir=args.out_dir,
        universe_path=args.universe,
        start_ym=args.start_ym,
        end_ym=args.end_ym,
        full=args.full,
        min_valid_rows=args.min_valid_rows,
        rebuild_catalog=not args.no_catalog,
    )


if __name__ == "__main__":
    sys.exit(main())
