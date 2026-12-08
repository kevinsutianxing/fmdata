#!/usr/bin/env python3
"""Build daily close history for all convertible-bond underlyings via fmdata.

2026-12-08 起默认增量（原来每班把 2022 年以来每个交易日的全市场日线重拉一遍，约 1,200 次调用）：
  - 只取表里最后一日之后的交易日；窗口里新出现的正股（新发转债）按个股补全历史。
  - 没新数也重写文件：治理 Phase 4b 按修改时间判这班跑没跑。
  - 整表重建（build()，和原来一样）：周日那班、--force-full、表不能用、表尾 120 天里有整天缺行或
    行数不到常态的一半、落后超过 30 个交易日。
  增量结果和整表重建逐行相同（新正股的历史按代码取，其余按交易日取全市场再筛，和原来用的是同一张表）。
"""
from __future__ import annotations

import argparse
import datetime as dt
import importlib.util
import sys
import zoneinfo
from pathlib import Path

import pandas as pd

FMDATA_ROOT = Path("/home/ubuntu/fmdata")
sys.path.insert(0, str(FMDATA_ROOT))
sys.path.insert(0, str(FMDATA_ROOT / "store" / "scripts"))
import trade_calendar  # noqa: E402
from fmdata.config import STORE_DIR  # noqa: E402
from fmdata.fetcher import TushareFetcher  # noqa: E402
from fmdata.registry import register_dataset, scan_csv  # noqa: E402

DATASET = "stock_daily_for_cb"
COLUMNS = ["stock_code", "date", "stock_close", "stock_pct_chg"]
WINDOW_START = "2022-01-01"   # 和原来的 --start 默认值一致；新正股补历史也从这里起
GAP_CHECK_DAYS = 120          # 表尾往前这么多自然日里查缺行
MAX_LAG_DAYS = 30             # 表落后超过这么多交易日：直接整表重建
MIN_DAY_RATIO = 0.5           # 某天的行数不到近期常态的一半：当上游没出全，不并入
TUSHARE_ROW_CAP = 6000        # tushare 单次调用行数上限；触到上限说明全市场一天可能截断，必须报错
CN_TZ = zoneinfo.ZoneInfo("Asia/Shanghai")


def log(message: str) -> None:
    print(f"[cb-stock-daily] {message}", flush=True)


def _builder():
    path = FMDATA_ROOT / "scripts" / "build_cb_panel.py"
    spec = importlib.util.spec_from_file_location("cb_builder", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot import {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _ymd(value) -> str:
    return pd.Timestamp(value).strftime("%Y%m%d")


def _rows(df: pd.DataFrame) -> pd.DataFrame:
    """tushare daily 的原始行 → 本表的四列（和 build_cb_panel.fetch_stock_panel 的整理逐列一致）。"""
    df["stock_code"] = df["ts_code"].str[:6]
    df["date"] = pd.to_datetime(df["trade_date"].astype(str), format="%Y%m%d")
    return df[["stock_code", "date", "close", "pct_chg"]].rename(
        columns={"close": "stock_close", "pct_chg": "stock_pct_chg"})


def _finish(data: pd.DataFrame) -> pd.DataFrame:
    data = data[COLUMNS].copy()
    data["source"] = "tushare_daily"
    data["source_is_pit"] = True
    return data.sort_values(["stock_code", "date"]).drop_duplicates(["stock_code", "date"])


def build(start: str, end: str) -> pd.DataFrame:
    """整表重建：窗口内每个交易日的全市场日线各取一次（2026-12-08 以前每班都这样跑）。"""
    builder = _builder()
    fetcher = TushareFetcher()
    api_start = pd.Timestamp(start).strftime("%Y%m%d")
    api_end = pd.Timestamp(end).strftime("%Y%m%d")
    basic = builder.fetch_cb_basic(fetcher)
    bonds = builder.window_bonds(basic, api_start, api_end)
    codes = set(bonds["stock_code"].dropna().astype(str).str.zfill(6))
    days = builder._trade_days(fetcher, api_start, api_end)
    data = builder.fetch_stock_panel(fetcher, codes, days)
    if data.empty:
        raise RuntimeError("no underlying-stock daily data returned")
    return _finish(data)


def read_base(path: Path) -> pd.DataFrame | None:
    """现有的表。缺文件、缺列、没行、有坏日期、起点晚于窗口头 → None（= 表不能用）。

    小数按 round_trip 读：没新数的那一班原样写回去，文件要和上一班逐字节相同。"""
    try:
        base = pd.read_csv(path, dtype={"stock_code": str}, float_precision="round_trip")
    except (OSError, ValueError):
        return None
    if base.empty or not set(COLUMNS) <= set(base.columns):
        return None
    dates = pd.to_datetime(base["date"], errors="coerce")
    if dates.isna().any():
        return None
    base["date"] = dates
    if base["date"].min() > pd.Timestamp(WINDOW_START) + pd.Timedelta(days=9):
        return None
    return base


def day_counts(frame: pd.DataFrame) -> pd.Series:
    """每个交易日多少行，按日期升序。"""
    return frame.groupby(frame["date"].dt.strftime("%Y-%m-%d")).size()


def decide(base: pd.DataFrame | None, end: str, now: dt.datetime | None = None) -> tuple[list[str] | None, str | None]:
    """定这一班怎么跑。返回 (要补的交易日, 要整表重建的原因)，两个里只会有一个不是 None。"""
    if base is None:
        return None, "表不能用（不存在、没行或格式不对）"
    local = (now or dt.datetime.now(dt.timezone.utc)).astimezone(CN_TZ)
    if local.weekday() == 6:
        return None, "周日整表重建"
    last = base["date"].max()
    if last > pd.Timestamp(end):
        return None, "表尾日期晚于截止日"
    last_iso = last.strftime("%Y-%m-%d")
    cal_from = (last - pd.Timedelta(days=GAP_CHECK_DAYS)).strftime("%Y-%m-%d")
    days = trade_calendar.trading_days("A_SHARE", cal_from, end)
    if days is None:
        return None, "交易日历不可用"
    lag = [day for day in days if day > last_iso]
    if len(lag) > MAX_LAG_DAYS:
        return None, f"落后 {len(lag)} 个交易日，超过 {MAX_LAG_DAYS}"
    counts = day_counts(base)
    typical = float(counts.tail(20).median())
    for day in days:
        if day > last_iso:
            break
        got = int(counts.get(day, 0))
        if got < MIN_DAY_RATIO * typical:
            return None, f"表尾 {GAP_CHECK_DAYS} 天里 {day} 只有 {got} 行（近期每天约 {typical:.0f} 行）"
    return lag, None


def fetch_days(fetcher, codes: set[str], days: list[str]) -> pd.DataFrame:
    """这些交易日各取一次全市场日线，只留指定正股。哪一天调用出错就往上抛（这一班不写盘）；取回空的不算错。"""
    wanted = {str(c).zfill(6) for c in codes if c}
    rows = []
    for day in days:
        df = fetcher._call("daily", None, trade_date=_ymd(day))
        if df is None or df.empty:
            continue
        if len(df) >= TUSHARE_ROW_CAP:
            raise RuntimeError(f"daily {day} 返回 {len(df)} 行，触到 tushare 单次上限 {TUSHARE_ROW_CAP}，可能截断")
        df = df[df["ts_code"].str[:6].isin(wanted)].copy()
        if not df.empty:
            rows.append(_rows(df))
    if not rows:
        return pd.DataFrame(columns=COLUMNS)
    return pd.concat(rows, ignore_index=True)


def fetch_codes(fetcher, bonds: pd.DataFrame, codes: list[str], start: str, end: str) -> pd.DataFrame:
    """新出现的正股：每只按代码取一次窗口内全部日线。哪一只出错就往上抛。"""
    stk_code = bonds.drop_duplicates("stock_code").set_index("stock_code")["stk_code"].astype(str)
    rows = []
    for code in codes:
        df = fetcher._call("daily", None, ts_code=stk_code[code], start_date=_ymd(start), end_date=_ymd(end))
        if df is None or df.empty:
            continue                    # 上游没有这只的日线（真数据里有 2 只）：照旧不进表，汇总行里说
        rows.append(_rows(df.copy()))
    if not rows:
        return pd.DataFrame(columns=COLUMNS)
    return pd.concat(rows, ignore_index=True)


def build_incremental(start: str, end: str, base: pd.DataFrame, lag: list[str]) -> pd.DataFrame:
    """增量：表里已有的行不动，只补 lag 里的交易日和新出现的正股。"""
    builder = _builder()
    fetcher = TushareFetcher()
    basic = builder.fetch_cb_basic(fetcher)
    bonds = builder.window_bonds(basic, _ymd(start), _ymd(end))
    codes = set(bonds["stock_code"].dropna().astype(str).str.zfill(6))
    # cb_basic 里有几只转债的正股代码是空的（window_bonds 把它变成 "000nan"），不是代码，跳过
    new_codes = sorted(code for code in codes - set(base["stock_code"].astype(str)) if code.isdigit())
    parts = [base]
    calls = 1
    typical = float(day_counts(base).tail(20).median())
    if lag:
        calls += len(lag)
        fresh = fetch_days(fetcher, codes, lag)
        got = {}
        by_day = fresh.groupby(fresh["date"].dt.strftime("%Y-%m-%d")) if not fresh.empty else {}
        for day, part in by_day:
            if len(part) < MIN_DAY_RATIO * typical:
                log(f"{day} 只取到 {len(part)} 行（近期每天约 {typical:.0f} 行），当上游没出全，这一班不并入")
                continue
            got[day] = int(len(part))
            parts.append(part)
        missing = [day for day in lag if day not in got]
        log(f"要补的交易日 {len(lag)} 个，上游已出 {len(got)} 个：{got or '无'}"
            + (f"；上游还没出：{', '.join(missing)}" if missing else ""))
    if new_codes:
        calls += len(new_codes)
        backfill = fetch_codes(fetcher, bonds, new_codes, start, end)
        if not backfill.empty:
            parts.append(backfill)                # 空表（各列都是 object）不并进去，免得把列的类型带偏
        got = sorted(set(backfill["stock_code"].astype(str))) if not backfill.empty else []
        log(f"表里没有的正股 {len(new_codes)} 只：补到历史的 {len(got)} 只"
            + (f"（{', '.join(got)}）" if got else "")
            + (f"；上游没有日线、照旧不进表的 {len(new_codes) - len(got)} 只" if len(got) < len(new_codes) else ""))
    log(f"这一班调用上游 {calls} 次")
    return _finish(pd.concat(parts, ignore_index=True))


def main() -> int:
    parser = argparse.ArgumentParser(description="Build daily history for CB underlyings.")
    parser.add_argument("--start", default=WINDOW_START)
    parser.add_argument("--end", default=None, help="截止日（YYYY-MM-DD 或 YYYYMMDD），默认今天（北京时间）")
    parser.add_argument("--force-full", action="store_true", help="整表从头重建，和 2026-12-08 以前一样")
    parser.add_argument("--out", default=None, help="只给核对用：写到这个文件，不动 store、不登记数据集")
    parser.add_argument("--now", default=None, help="只给测试用：当成现在的时间（ISO 8601）")
    args = parser.parse_args()
    now = dt.datetime.fromisoformat(args.now) if args.now else dt.datetime.now(dt.timezone.utc)
    end = args.end or now.astimezone(CN_TZ).strftime("%Y-%m-%d")
    out = Path(args.out) if args.out else Path(STORE_DIR) / "market" / f"{DATASET}.csv"
    base = None if args.force_full else read_base(out)
    lag, reason = decide(base, end, now=now)
    if lag is None:
        log(f"整表重建：{reason}")
        data = build(args.start, end)
    else:
        data = build_incremental(args.start, end, base, lag)
    out.parent.mkdir(parents=True, exist_ok=True)
    temp = out.with_suffix(".csv.tmp")
    data.to_csv(temp, index=False)
    temp.replace(out)
    if not args.out:
        metadata = scan_csv(out, "date")
        metadata.update({
            "file": "market/stock_daily_for_cb.csv",
            "category": "market",
            "description": "转债正股日线（Tushare daily，覆盖历史转债正股）",
        })
        register_dataset(DATASET, metadata)
    mode = "整表重建" if lag is None else f"增量（补 {len(lag)} 个交易日）"
    print(f"rows={len(data)} stocks={data['stock_code'].nunique()} {data['date'].min().date()}..{data['date'].max().date()} "
          f"mode={mode} output={out}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
