#!/usr/bin/env python3
"""Build announcement-date PIT fundamentals for convertible-bond underlyings.

The source is Tushare ``fina_indicator`` and is accessed only from the fmdata
governance layer.  Each record is made investable no earlier than ``ann_date``.
The script retains a revision-risk flag because a current vendor pull cannot
prove that a subsequently revised historical number equals the originally
published value.  Consumers must preserve that flag in research audit.

Since 2026-12-08 governance runs are incremental by default: announcements are
pulled market-wide per announcement day with ``fina_indicator_vip`` (one call
per day instead of one call per underlying stock; values verified identical
for the same stock and day), underlyings that are new to the table are
back-filled per stock over the full window, and Sundays / ``--force-full``
still rebuild the whole table.  A ``fina_indicator_vip`` failure or a row-cap
hit falls back to a full rebuild for this run.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time
from pathlib import Path

import pandas as pd

FMDATA_ROOT = Path("/home/ubuntu/fmdata")
sys.path.insert(0, str(FMDATA_ROOT))
from fmdata.config import STORE_DIR  # noqa: E402
from fmdata.fetcher import TushareFetcher  # noqa: E402
from fmdata.registry import register_dataset, scan_csv  # noqa: E402

REFRESH_DAYS = 3          # 每班重取最近 3 个自然日的公告（晚间陆续出的也能补上）
MAX_LAG_DAYS = 45         # 表落后超过 45 个自然日 → 整表重建
VIP_ROW_CAP_GUARD = 5000  # fina_indicator_vip 单日返回 ≥ 5000 行视为触顶，报错不悄悄截断
CN_TZ = dt.timezone(dt.timedelta(hours=8))
OUT_PATH = os.environ.get("FUNDAMENTALS_PIT_OUT", str(STORE_DIR / "market" / "stock_fundamentals_pit.csv"))


def _stock_codes(fetcher: TushareFetcher) -> list[str]:
    basic = fetcher._call("cb_basic", None)
    if basic is None or basic.empty or "stk_code" not in basic:
        raise RuntimeError("cb_basic has no underlying-stock mapping")
    codes = (basic["stk_code"].dropna().astype(str).str.upper().str.strip())
    codes = codes[codes.str.match(r"^\d{6}\.(SH|SZ|BJ)$")]
    return sorted(codes.unique().tolist())


def _normalise(raw: pd.DataFrame, stock_code: str, start: str, end: str) -> pd.DataFrame:
    columns = [
        "stock_code", "report_period", "effective_date", "available_date",
        "roe_pct", "roe_dt_pct", "roic_pct", "debt_to_assets_pct",
        "gross_margin_pct", "netprofit_yoy_pct", "revenue_yoy_pct",
        "source", "source_is_pit", "revision_safe",
    ]
    if raw is None or raw.empty:
        return pd.DataFrame(columns=columns)
    frame = raw.copy()
    frame["effective_date"] = pd.to_datetime(frame.get("ann_date"), format="%Y%m%d", errors="coerce")
    frame["report_period"] = pd.to_datetime(frame.get("end_date"), format="%Y%m%d", errors="coerce")
    start_ts, end_ts = pd.Timestamp(start), pd.Timestamp(end)
    frame = frame[(frame["effective_date"] >= start_ts) & (frame["effective_date"] <= end_ts)].copy()
    frame = frame[frame["effective_date"] >= frame["report_period"]].copy()
    if frame.empty:
        return pd.DataFrame(columns=columns)
    quality_cols = [c for c in ["roe", "roe_dt", "roic", "debt_to_assets", "gross_margin", "netprofit_yoy", "tr_yoy"] if c in frame]
    frame["_quality"] = frame[quality_cols].notna().sum(axis=1) if quality_cols else 0
    frame = (frame.sort_values(["effective_date", "report_period", "_quality"])
             .drop_duplicates(["effective_date", "report_period"], keep="last"))
    def metric(name: str, low: float, high: float) -> pd.Series:
        value = pd.to_numeric(frame.get(name), errors="coerce")
        return value.where(value.between(low, high))

    out = pd.DataFrame({
        "stock_code": stock_code.split(".")[0],
        "report_period": frame["report_period"],
        "effective_date": frame["effective_date"],
        "available_date": frame["effective_date"],
        "roe_pct": metric("roe", -100.0, 100.0),
        "roe_dt_pct": metric("roe_dt", -100.0, 100.0),
        "roic_pct": metric("roic", -100.0, 100.0),
        "debt_to_assets_pct": metric("debt_to_assets", 0.0, 200.0),
        "gross_margin_pct": metric("gross_margin", -100.0, 100.0),
        "netprofit_yoy_pct": metric("netprofit_yoy", -1000.0, 1000.0),
        "revenue_yoy_pct": metric("tr_yoy", -1000.0, 1000.0),
        "source": "tushare_fina_indicator",
        "source_is_pit": True,
        "revision_safe": False,
    })
    return out[columns].dropna(subset=["effective_date", "report_period"])


def build(start: str, end: str, limit: int | None = None) -> pd.DataFrame:
    fetcher = TushareFetcher()
    api_start = pd.Timestamp(start).strftime("%Y%m%d")
    api_end = pd.Timestamp(end).strftime("%Y%m%d")
    codes = _stock_codes(fetcher)
    if limit is not None:
        codes = codes[:limit]
    frames: list[pd.DataFrame] = []
    for index, code in enumerate(codes, start=1):
        try:
            raw = fetcher._call("fina_indicator", None, ts_code=code, start_date=api_start, end_date=api_end)
            normalised = _normalise(raw, code, start, end)
            if not normalised.empty:
                frames.append(normalised)
        except Exception as exc:  # source failures are recorded, not fabricated
            print(f"[warn] {code}: {exc}")
        if index % 50 == 0:
            print(f"[progress] {index}/{len(codes)} stocks, rows={sum(len(x) for x in frames)}")
        time.sleep(0.10)
    if not frames:
        raise RuntimeError("fina_indicator returned no usable announced fundamentals")
    return (pd.concat(frames, ignore_index=True)
            .sort_values(["stock_code", "effective_date", "report_period"])
            .drop_duplicates(["stock_code", "effective_date", "report_period"], keep="last")
            .reset_index(drop=True))


# 14 列输出与 _normalise 的 columns 同源（用空输入取它自己声明的列，避免两份清单漂移）
OUT_COLUMNS = list(_normalise(pd.DataFrame(), "", "1970-01-01", "1970-01-01").columns)


class VipUnavailable(RuntimeError):
    """fina_indicator_vip 拿不到可信任的全市场公告（权限 / 接口不可用 / 触顶）。"""


def _today(now: dt.datetime | None = None) -> str:
    moment = now if now is not None else dt.datetime.now(dt.timezone.utc)
    return moment.astimezone(CN_TZ).strftime("%Y-%m-%d")


def read_base(path) -> pd.DataFrame | None:
    """读现有表；缺文件 / 空表 / 列不对 / 日期解析不出 → None（这一班按整表重建处理）。"""
    try:
        frame = pd.read_csv(path, dtype={"stock_code": str})
    except Exception:
        return None
    if frame.empty or set(OUT_COLUMNS) - set(frame.columns) or set(frame.columns) - set(OUT_COLUMNS):
        return None
    frame = frame[OUT_COLUMNS].copy()
    for column in ("effective_date", "report_period", "available_date"):
        frame[column] = pd.to_datetime(frame[column], errors="coerce", format="mixed")
    if frame[["effective_date", "report_period", "available_date"]].isna().any().any():
        return None
    return frame


def decide(base, end, codes, sunday: bool = False, force_full: bool = False) -> tuple[str, list[str], list[str]]:
    """返回 (模式, 要取公告日的日子, 新出现的正股代码)。"""
    if force_full or sunday or base is None or base.empty:
        return "rebuild", [], []
    end_ts = pd.Timestamp(end)
    last = base["effective_date"].max()
    if last > end_ts or (end_ts - last).days > MAX_LAG_DAYS:
        return "rebuild", [], []
    gap = pd.date_range(last + pd.Timedelta(days=1), end_ts, freq="D")
    tail = pd.date_range(end_ts - pd.Timedelta(days=REFRESH_DAYS - 1), end_ts, freq="D")
    days = sorted({day.strftime("%Y-%m-%d") for day in gap} | {day.strftime("%Y-%m-%d") for day in tail})
    known = set(base["stock_code"])
    new_codes = sorted(code for code in codes if str(code).split(".")[0] not in known)
    return "incremental", days, new_codes


def fetch_by_days(fetcher, days, codes, start, end) -> pd.DataFrame:
    """按公告日整市场取（fina_indicator_vip 一次一天），只留名单内的正股。"""
    wanted = {str(code).split(".")[0] for code in codes}
    frames: list[pd.DataFrame] = []
    for day in days:
        ann_date = pd.Timestamp(day).strftime("%Y%m%d")
        try:
            raw = fetcher._call("fina_indicator_vip", None, ann_date=ann_date)
        except Exception as exc:
            raise VipUnavailable(f"fina_indicator_vip ann_date={day}: {exc}") from exc
        if raw is None or len(raw) == 0:
            continue
        if len(raw) >= VIP_ROW_CAP_GUARD:
            raise VipUnavailable(f"fina_indicator_vip ann_date={day}: {len(raw)} rows >= cap {VIP_ROW_CAP_GUARD}")
        frame = raw.copy()
        if "ts_code" not in frame:
            continue
        prefix = frame["ts_code"].astype(str).str.slice(0, 6)
        frame = frame[prefix.isin(wanted)]
        for code, part in frame.groupby("ts_code", sort=True):
            frames.append(_normalise(part, str(code), start, end))
    if not frames:
        return pd.DataFrame(columns=OUT_COLUMNS)
    return pd.concat(frames, ignore_index=True)


def fetch_new_codes(fetcher, codes, start, end) -> pd.DataFrame:
    """新出现的正股按代码补 2021 年以来的历史；任何出错直接向上抛（这一班不写盘）。"""
    api_start = pd.Timestamp(start).strftime("%Y%m%d")
    api_end = pd.Timestamp(end).strftime("%Y%m%d")
    frames: list[pd.DataFrame] = []
    for code in codes:
        raw = fetcher._call("fina_indicator", None, ts_code=code, start_date=api_start, end_date=api_end)
        normalised = _normalise(raw, code, start, end)
        if not normalised.empty:
            frames.append(normalised)
        time.sleep(0.10)
    if not frames:
        return pd.DataFrame(columns=OUT_COLUMNS)
    return pd.concat(frames, ignore_index=True)


def build_incremental(base, days, new_codes, start, end) -> pd.DataFrame:
    fetcher = TushareFetcher()
    codes = sorted(set(base["stock_code"]) | set(new_codes))
    fresh = fetch_by_days(fetcher, days, codes, start, end)
    added = fetch_new_codes(fetcher, new_codes, start, end)
    parts = [frame for frame in (base, fresh, added) if not frame.empty]
    if not parts:
        return pd.DataFrame(columns=OUT_COLUMNS)
    return (pd.concat(parts, ignore_index=True)
            .sort_values(["stock_code", "effective_date", "report_period"])
            .drop_duplicates(["stock_code", "effective_date", "report_period"], keep="last")
            .reset_index(drop=True))


def main() -> int:
    parser = argparse.ArgumentParser(description="Build CB-underlying announcement-date PIT fundamentals.")
    parser.add_argument("--start", default="2021-01-01")
    parser.add_argument("--end", default=None, help="defaults to today in Beijing time")
    parser.add_argument("--limit", type=int, default=None, help="smoke-test only; do not use for production")
    parser.add_argument("--force-full", dest="force_full", action="store_true", help="rebuild the whole table this run")
    parser.add_argument("--out", default=None, help="defaults to OUT_PATH (store/market/stock_fundamentals_pit.csv)")
    parser.add_argument("--now", default=None, help="ISO 8601 instant overriding the clock; tests only")
    args = parser.parse_args()
    now = dt.datetime.fromisoformat(args.now) if args.now else None
    if now is not None and now.tzinfo is None:
        now = now.replace(tzinfo=dt.timezone.utc)
    end = args.end or _today(now)
    clock = now if now is not None else dt.datetime.now(dt.timezone.utc)
    sunday = clock.astimezone(CN_TZ).weekday() == 6
    out = Path(args.out or OUT_PATH)
    force_full = args.force_full or args.limit is not None
    codes = _stock_codes(TushareFetcher())
    if args.limit is not None:
        codes = codes[: args.limit]
    base = read_base(out)
    mode, days, new_codes = decide(base, end, codes, sunday=sunday, force_full=force_full)
    if mode == "rebuild":
        data = build(args.start, end, args.limit)
        label = "rebuild"
    else:
        try:
            data = build_incremental(base, days, new_codes, args.start, end)
            label = f"incremental days={len(days)} new_codes={len(new_codes)}"
        except VipUnavailable as exc:
            print(f"[fallback] {exc}；这一班整表重建")
            data = build(args.start, end, None)
            label = "rebuild"
    out.parent.mkdir(parents=True, exist_ok=True)
    temp = out.with_suffix(".csv.tmp")
    data.to_csv(temp, index=False)
    temp.replace(out)
    if out == Path(OUT_PATH):
        metadata = scan_csv(out, "available_date")
        metadata.update({
            "file": "market/stock_fundamentals_pit.csv",
            "category": "fundamentals",
            "description": "转债正股财务指标（Tushare fina_indicator，按公告日可见；含修订风险标记）",
        })
        register_dataset("stock_fundamentals_pit", metadata)
    print(f"rows={len(data)} stocks={data['stock_code'].nunique()} {data['available_date'].min().date()}..{data['available_date'].max().date()} output={out} mode={label}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
